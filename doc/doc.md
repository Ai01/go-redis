# go-redis/v9 架构文档

## 1. 项目概述

go-redis 是 Go 语言中最流行的 Redis 客户端库，支持单节点、集群、哨兵、Ring 分片等多种部署模式，并提供 RESP2/RESP3 协议、Pipeline、事务、Pub/Sub、Hook 中间件、OpenTelemetry 可观测性等特性。

---

## 2. 系统架构图

```mermaid
graph TB
    subgraph "用户层 User API"
        UC[UniversalClient Interface]
    end

    subgraph "客户端实现 Client Implementations"
        CLI[Client<br/>单节点客户端]
        CC[ClusterClient<br/>集群客户端]
        RING[Ring<br/>一致性哈希分片客户端]
        FC[FailoverClient<br/>哨兵故障转移客户端]
        FCC[FailoverClusterClient<br/>哨兵集群客户端]
    end

    UC --> CLI
    UC --> CC
    UC --> RING
    UC ~~~ FC

    subgraph "内部核心 Internal Core"
        BC[baseClient<br/>客户端基类]
        POOL[ConnPool<br/>连接池]
        CONN[Conn<br/>连接状态机]
        PROTO[proto.Reader/Writer<br/>RESP 协议编解码]
        HOOK[Hook 链<br/>中间件机制]
        PUSH[push.Processor<br/>Push 通知处理]
        MN[maintnotifications<br/>维护通知管理]
    end

    CLI --> BC
    CC --> BC
    RING --> BC
    BC --> POOL
    BC --> HOOK
    BC --> PUSH
    BC --> MN
    POOL --> CONN
    CONN --> PROTO

    subgraph "集群路由 Cluster Routing"
        CNS[clusterNodes<br/>节点管理器]
        CST[clusterState<br/>集群拓扑]
        CROUTER[osscluster_router<br/>命令路由]
        SLOTS[clusterSlot<br/>槽位信息]
        RP[routing.Policy<br/>路由策略]
    end

    CC --> CNS
    CC --> CST
    CC --> CROUTER
    CROUTER --> RP
    CST --> SLOTS

    subgraph "高级特性 Advanced"
        PIPE[Pipeline<br/>管道]
        TX[Tx<br/>事务/WATCH]
        PS[PubSub<br/>发布订阅]
        HASH[hashtag<br/>一致性哈希]
        SCAN[hscan<br/>结构体扫描]
    end

    CLI --> PIPE
    CLI --> TX
    CLI --> PS
    RING --> HASH

    subgraph "可观测性 Observability"
        OTEL[redisotel<br/>OpenTelemetry]
        PROM[redisprometheus<br/>Prometheus]
    end

    subgraph "认证 Authentication"
        AUTH[auth<br/>静态/凭证提供者]
        SAUTH[streaming.Manager<br/>流式凭证管理]
    end

    BC --> SAUTH
```

---

## 3. 核心类图

### 3.1 客户端层类图

```mermaid
classDiagram
    class UniversalClient {
        <<interface>>
        +Process(ctx, cmd) error
        +Do(ctx, args) *Cmd
        +Subscribe(ctx, channels) *PubSub
        +Watch(ctx, fn, keys) error
        +Close() error
        +PoolStats() *PoolStats
        +AddHook(Hook)
    }

    class Cmdable {
        <<interface>>
        +Get(ctx, key) *StringCmd
        +Set(ctx, key, value, expiration) *StatusCmd
        +Del(ctx, keys) *IntCmd
        +Ping(ctx) *StatusCmd
        +HSet(ctx, key, values) *IntCmd
        +LPush(ctx, key, values) *IntCmd
        +ZAdd(ctx, key, members) *IntCmd
        ...所有 Redis 命令方法
    }

    class Client {
        +*baseClient
        +cmdable
    }

    class ClusterClient {
        -*ClusterOptions opt
        -*clusterNodes nodes
        -*clusterStateHolder state
        -*cmdsInfoCache cmdsInfoCache
        +cmdable
        +hooksMixin
        +Process(ctx, cmd) error
        +ReloadState(ctx) error
    }

    class Ring {
        -opt *RingOptions
        -*ringSharding sharding
        +cmdable
        +hooksMixin
        +Process(ctx, cmd) error
        +SetAddrs(addrs) error
    }

    class baseClient {
        -*Options opt
        -optLock sync.RWMutex
        -connPool pool.Pooler
        -pubSubPool *PubSubPool
        -hooksMixin
        -onClose *onCloseHooks
        -pushProcessor push.NotificationProcessor
        -maintNotificationsManager *Manager
        -streamingCredentialsManager *Manager
        +getConn(ctx) (*Conn, error)
        +initConn(ctx, cn) error
        +clone() *baseClient
    }

    class hooksMixin {
        -hooksMu *sync.Mutex
        -state *atomic.Pointer~hooksState~
        +AddHook(hook Hook)
        +processHook(ctx, cmd) error
        +processPipelineHook(ctx, cmds) error
        +dialHook(ctx, network, addr) (Conn, error)
        +clone() hooksMixin
    }

    class Hook {
        <<interface>>
        +DialHook(next) DialHook
        +ProcessHook(next) ProcessHook
        +ProcessPipelineHook(next) ProcessPipelineHook
    }

    UniversalClient <|.. Client
    UniversalClient <|.. ClusterClient
    UniversalClient <|.. Ring
    Cmdable <|.. Client
    Cmdable <|.. ClusterClient
    Cmdable <|.. Ring
    Client *-- baseClient
    baseClient *-- hooksMixin
    baseClient --> Hook : uses
```

### 3.2 连接池与连接类图

```mermaid
classDiagram
    class Pooler {
        <<interface>>
        +Get(ctx) (*Conn, error)
        +Put(ctx, cn)
        +Remove(ctx, cn, err)
        +Close() error
        +Stats() *Stats
    }

    class ConnPool {
        -opt *Options
        -idleConns []*Conn
        -poolSize int
        -idleConnsLen int
        -stats Stats
        -queue []chanConnReq
        +Get(ctx) (*Conn, error)
        +Put(ctx, cn)
        +turn() (bool, error)
        +checkMinIdleConns()
        +reaper()
    }

    class StickyConnPool {
        -pool Pooler
        -sticky *Conn
        +Get(ctx) (*Conn, error)
        +Put(ctx, cn)
    }

    class Conn {
        -id uint64
        -usedAt atomic.Int64
        -netConnAtomic atomic.Value
        -rd *proto.Reader
        -wr *proto.Writer
        -stateMachine *StateMachine
        -onClose func()
        +SetNetConn(netConn)
        +WithReader(ctx, fn) error
        +WithWriter(ctx, fn) error
        +GetStateMachine() *StateMachine
        +Close() error
    }

    class StateMachine {
        -state atomic.Int32
        -initCond *sync.Cond
        +TryTransition(from, to) (State, error)
        +AwaitAndTransition(ctx, waitStates, to) (State, error)
        +Transition(to) (State, error)
        +GetState() State
    }

    class ConnState {
        <<enumeration>>
        Created
        Initializing
        Idle
        InUse
        Unusable
        Closed
    }

    Pooler <|.. ConnPool
    Pooler <|.. StickyConnPool
    StickyConnPool o-- Pooler
    ConnPool *-- Conn
    Conn *-- StateMachine
    Conn --> "proto.Reader" Reader
    Conn --> "proto.Writer" Writer
    StateMachine --> ConnState
```

### 3.3 集群子组件类图

```mermaid
classDiagram
    class clusterNodes {
        -opt *ClusterOptions
        -mu sync.RWMutex
        -addrs []string
        -nodes map~string~*clusterNode
        -activeAddrs []string
        -onNewNode []func(*Client)
        -generation atomic.Uint32
        +GetOrCreate(addr) (*clusterNode, error)
        +Random() (*clusterNode, error)
        +All() ([]*clusterNode, error)
        +GC(generation uint32)
        +Close() error
    }

    class clusterNode {
        -Client *Client
        -latency atomic.Uint32
        -generation atomic.Uint32
        -failing atomic.Uint32
        +Latency() time.Duration
        +MarkAsFailing()
        +Failing() bool
        +Close() error
    }

    class clusterState {
        -nodes *clusterNodes
        -Masters []*clusterNode
        -Slaves []*clusterNode
        -slots []*clusterSlot
        -generation uint32
        -createdAt time.Time
        +slotMasterNode(slot) (*clusterNode, error)
        +slotSlaveNode(slot) (*clusterNode, error)
        +slotClosestNode(slot) (*clusterNode, error)
        +slotRandomNode(slot) (*clusterNode, error)
    }

    class clusterSlot {
        -start int
        -end int
        -nodes []*clusterNode
    }

    class clusterStateHolder {
        -state atomic.Pointer~clusterState~
        -opt *ClusterOptions
        -reload func() (*clusterState, error)
        +Get(ctx) (*clusterState, error)
        +Reload(ctx) (*clusterState, error)
        +LazyReload()
    }

    class CommandPolicy {
        +Request RequestPolicy
        +Response ResponsePolicy
        +IsReadOnly() bool
    }

    clusterNodes *-- clusterNode
    clusterState o-- clusterNodes
    clusterState *-- clusterSlot
    clusterSlot *-- clusterNode
    clusterStateHolder o-- clusterState
    ClusterClient o-- clusterNodes
    ClusterClient o-- clusterStateHolder
```

### 3.4 Pipeline / Tx / PubSub 类图

```mermaid
classDiagram
    class Pipeliner {
        <<interface>>
        +Len() int
        +Do(ctx, args) *Cmd
        +Process(ctx, cmd) error
        +BatchProcess(ctx, cmds) error
        +Discard()
        +Exec(ctx) ([]Cmder, error)
        +Cmds() []Cmder
    }

    class Pipeline {
        -exec pipelineExecer
        -cmds []Cmder
    }

    class Tx {
        +baseClient
        +cmdable
        +statefulCmdable
        -watchArmed bool
    }

    class PubSub {
        -opt *Options
        -cn *Conn
        -channels map~string~
        -patterns map~string~
        -msgCh *channel
        +ReceiveMessage(ctx) (*Message, error)
        +Channel() <-chan *Message
        +Subscribe(ctx, channels)
        +Close() error
    }

    class StatefulCmdable {
        <<interface>>
        +Multi(ctx) *StatusCmd
        +Exec(ctx) *CmdsCmd
        +Discard(ctx) *StatusCmd
        +Watch(ctx, keys) *StatusCmd
        +Unwatch(ctx) *StatusCmd
    }

    Pipeliner <|.. Pipeline
    Pipeliner <|.. Tx
    Tx --|> baseClient
    Tx ..|> StatefulCmdable
```

### 3.5 RESP 协议层类图

```mermaid
classDiagram
    class Reader {
        -rd: bufio.Reader
        +ReadReply() (interface, error)
        +ReadString() (string, error)
        +ReadInt() (int64, error)
        +ReadFloat() (float64, error)
        +ReadArrayReply(scanFn) error
        +Buffered() int
        +Peek(n int) (byte_slice, error)
    }

    class Writer {
        -wr: writer
        -lenBuf: byte_slice
        -numBuf: byte_slice
        +WriteArgs(args) error
        +WriteArg(v) error
        +WriteByte(c byte) error
    }

    class ScanSlice {
        +Scan(dst interface) error
        +ScanSlice(data, dst) error
    }

    note for Reader "RESP2/3 协议解析\n+:Status  -:Error  $:Bulk\n*:Array  ::Int  ,:Float\n#:Bool  %:Map  _:Nil\n|:Attr  >:Push"
    note for Writer "按 RESP 协议格式\n序列化命令参数"
```

---

## 4. 时序图

### 场景：ClusterClient 执行 `SET mykey "hello"`（含 MOVED 重定向）

```mermaid
sequenceDiagram
    actor User as 用户代码
    participant CC as ClusterClient
    participant Router as osscluster_router
    participant CS as clusterStateHolder
    participant CNS as clusterNodes
    participant CN1 as clusterNode-A<br/>(错误节点)
    participant BC1 as baseClient-A
    participant POOL1 as ConnPool-A
    participant CN2 as clusterNode-B<br/>(正确节点)
    participant BC2 as baseClient-B
    participant POOL2 as ConnPool-B
    participant Redis as Redis Server

    User->>CC: Set(ctx, "mykey", "hello")
    CC->>CC: processHook(ctx, cmd)

    Note over CC: 计算 key 的 slot<br/>hashtag.Key("mykey") → slot=14687

    CC->>Router: routeAndRun(ctx, cmd, node)
    Router->>CS: Get(ctx)
    CS-->>Router: clusterState

    Note over Router: slot 14687 映射到<br/>clusterNode-A (addr:7000)

    Router->>CNS: GetOrCreate("addr:7000")
    CNS-->>Router: clusterNode-A

    Router->>CN1: Client.Process(ctx, cmd)
    CN1->>BC1: Process(ctx, cmd)
    BC1->>POOL1: Get(ctx)
    POOL1-->>BC1: *Conn

    Note over BC1,Redis: 通过 RESP3 协议发送<br/>*3\r\n$3\r\nSET\r\n$5\r\nmykey\r\n$5\r\nhello\r\n

    BC1->>Redis: 发送 SET mykey hello
    Redis-->>BC1: -MOVED 14687 addr:7001

    Note over BC1: 检测到 MOVED 错误

    BC1-->>CN1: MOVED error
    CN1-->>Router: MOVED error

    Note over Router: 解析 MOVED 错误<br/>目标: addr:7001

    Router->>CS: LazyReload()
    CS->>CS: 后台异步刷新集群拓扑

    Router->>CNS: GetOrCreate("addr:7001")
    CNS-->>Router: clusterNode-B

    Router->>CN2: Client.Process(ctx, cmd)
    CN2->>BC2: Process(ctx, cmd)
    BC2->>POOL2: Get(ctx)
    POOL2-->>BC2: *Conn

    BC2->>Redis: 发送 SET mykey hello
    Redis-->>BC2: +OK

    BC2-->>CN2: nil (成功)
    CN2-->>Router: nil (成功)

    Router-->>CC: nil (成功)
    CC-->>User: *StatusCmd{val: "OK"}
```

---

## 5. 命令执行流程详解

### 5.1 Hook 链中间件机制

```mermaid
sequenceDiagram
    participant User
    participant Client
    participant Hook1 as Hook-1
    participant Hook2 as Hook-2
    participant Core as 核心处理
    participant Redis

    User->>Client: Set(ctx, key, value)
    Client->>Client: processHook(ctx, cmd)
    Client->>Hook1: ProcessHook(next)
    Hook1->>Hook1: "hook-1 start"
    Hook1->>Hook2: next(ctx, cmd)
    Hook2->>Hook2: "hook-2 start"
    Hook2->>Core: next(ctx, cmd)
    Core->>Redis: 执行命令
    Redis-->>Core: 响应
    Hook2->>Hook2: "hook-2 end"
    Hook2-->>Hook1: return nil
    Hook1->>Hook1: "hook-1 end"
    Hook1-->>Client: return nil
    Client-->>User: *Cmd
```

### 5.2 连接状态机生命周期

```mermaid
stateDiagram-v2
    [*] --> Created: pool 创建连接
    Created --> Initializing: initConn() 获取初始化权限
    Initializing --> Idle: HELLO/AUTH/SELECT 完成

    state Idle {
        [*] --> 空闲等待
    }

    Idle --> InUse: Get() 被用户获取
    InUse --> Idle: Put() 归还到池
    InUse --> Unusable: 出现连接错误
    Unusable --> Closed: Remove() 关闭连接

    Idle --> Unusable: 连接超时/健康检查失败
    Closed --> [*]
```

---

## 6. 关键设计要点

| 组件 | 设计要点 |
|------|----------|
| **baseClient** | 所有客户端的基类，封装连接池、Hook链、Push通知、维护通知、凭证管理 |
| **hooksMixin** | 基于 COW (Copy-on-Write) + atomic.Pointer 的无锁读取 Hook 链，支持运行时动态添加 Hook |
| **Conn 状态机** | 有限状态机 (Created→Initializing→Idle⇄InUse→Unusable→Closed)，保证并发安全 |
| **clusterStateHolder** | 集群拓扑懒加载 + 周期刷新，以 generation 机制回收过期节点 |
| **路由策略** | 支持 ReqAllNodes/ReqAllShards/ReqMultiShard/ReqSpecial 多种请求策略和 RespAllSucceeded/RespAggSum 等聚合响应策略 |
| **MOVED/ASK 重定向** | 自动处理集群重定向，透明重试 |
| **Ring 心跳** | 周期性检测分片存活，自动踢除/恢复死节点 |
| **Pipeline/Tx** | 批量命令打包，Tx 通过 StickyConnPool 绑定专用连接支持 WATCH |
| **Push 通知** | RESP3 协议原生支持服务器推送消息，用于维护通知、客户端缓存失效等场景 |
| **可观测性** | 通过 Hook 机制注入 OpenTelemetry tracing/metrics 和 Prometheus collector |
