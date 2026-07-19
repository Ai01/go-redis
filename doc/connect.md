# go-redis 连接池详解

## 1. 连接池的本质

连接池的本质是 **TCP 连接的缓存管理器**——通过复用已建立的连接，避免频繁创建/销毁带来的开销。

**如果没有连接池**，每次 Redis 命令的完整流程是：

```
net.Dial() → TCP 三次握手 → TLS 握手 → HELLO/AUTH/SELECT → 执行命令 → Close()
```

高并发场景下会导致：连接数爆炸、文件描述符耗尽、大量 TIME_WAIT、CPU 高负载。

**有了连接池**，TCP 连接变成可复用的资源，生命周期变为：

```
Dial → HELLO/AUTH/SELECT (仅首次) → Get → 执行命令 → Put → 等待下次 Get → ... → 超时/关闭
```

## 2. 核心数据结构

### 2.1 ConnPool 结构体

[ConnPool](file:///home/bhh/Desktop/go-backend/go-redis/internal/pool/pool.go) 是连接池的核心实现：

```go
type ConnPool struct {
    cfg             *Options
    semaphore       *FastSemaphore      // 信号量，限制最大连接数
    conns           map[uint64]*Conn    // 所有存活连接（含正在使用的）
    idleConns       []*Conn             // 空闲连接列表 ← 这就是"池"的本体
    poolSize        atomic.Int32        // 池大小上限
    idleConnsLen    atomic.Int32        // 空闲连接数
    dialsInProgress chan struct{}       // 限制并发新建连接数 (MaxConcurrentDials)
    dialsQueue      *wantConnQueue      // 等待队列 (FIFO)
    stats           Stats               // 统计：Hits/Misses/Timeouts
    hookManager     atomic.Pointer      // Pool Hooks，用于维护通知等

    // 后台 goroutine: idleCheck (空闲检查), reaper (连接收割)
}
```

### 2.2 Conn 结构体

[Conn](file:///home/bhh/Desktop/go-backend/go-redis/internal/pool/conn.go) 封装了单个 TCP 连接：

```go
type Conn struct {
    id              uint64              // 唯一标识
    usedAt          atomic.Int64        // 最后使用时间
    dialStartNs     atomic.Int64        // Dial 开始时间（用于度量）
    netConnAtomic   atomic.Value        // 底层 TCP 连接 (无锁读写)
    rd              *proto.Reader       // RESP 协议读取器
    wr              *proto.Writer       // RESP 协议写入器
    stateMachine    *StateMachine       // 连接状态机
    onClose         func()              // 关闭回调（如取消凭证订阅）
}
```

### 2.3 连接状态机

连接在整个生命周期中经历严格的状态变换：

```mermaid
stateDiagram-v2
    [*] --> Created: pool 创建连接
    Created --> Initializing: initConn() 获取初始化权限

    state Initializing {
        [*] --> HELLO: 协议协商
        HELLO --> AUTH: 认证
        AUTH --> SELECT: 选择 DB
        SELECT --> READONLY: 只读模式
    }

    Initializing --> Idle: 初始化完成，放入空闲池

    state Idle {
        [*] --> 等待被获取
    }

    Idle --> InUse: Get() — 用户获取连接
    InUse --> Idle: Put() — 归还到池中
    InUse --> Unusable: 网络错误/连接损坏
    Idle --> Unusable: 超时/Cleanup/维护通知
    Unusable --> Closed: Remove() — 关闭连接
    Closed --> [*]
```

关键点：
- **Created → Initializing** 是 CAS 操作，多个 goroutine 竞争，只有一个执行初始化，其余等待
- **Idle ⇄ InUse** 是核心的借用-归还循环
- **Unusable** 是不可逆的过渡态，一旦进入必然走向 Closed

## 3. 核心操作流程

### 3.1 Get — 获取连接

```mermaid
sequenceDiagram
    participant User as 调用方
    participant Pool as ConnPool
    participant Sem as 信号量
    participant Idle as 空闲列表
    participant Dial as 新建连接

    User->>Pool: Get(ctx)
    Pool->>Sem: waitTurn() 获取槽位
    alt 槽位不可用
        Sem-->>Pool: 等待/超时 → ErrPoolTimeout
    end

    Pool->>Idle: popIdle() 尝试从空闲列表取
    alt 有空闲连接
        Idle-->>Pool: *Conn (状态: Idle→InUse)
        Pool-->>User: 返回连接 (Hits++)
    else 无空闲连接
        Pool->>Dial: 异步新建连接
        Dial-->>Pool: *Conn (状态: Created)
        Note over Pool: 空闲连接复用率可通过<br/>Hits/(Hits+Misses) 计算
        Pool-->>User: 返回连接 (Misses++)
    end
```

### 3.2 Put — 归还连接

```mermaid
sequenceDiagram
    participant User as 调用方
    participant Pool as ConnPool
    participant Hook as PoolHooks
    participant Idle as 空闲列表

    User->>Pool: Put(ctx, cn)
    Pool->>Hook: OnPut(cn) 执行 Put Hooks
    alt Hook 返回错误
        Hook-->>Pool: ErrRemove 需要删除连接
        Pool->>Pool: Remove(cn) → Close
    else Hook 正常
        Pool->>Idle: 放回空闲列表 (InUse→Idle)
        Pool->>Pool: freeTurn() 释放信号量槽位
        Pool->>Pool: checkMinIdleConns() 补足最小空闲连接
    end
```

### 3.3 Remove — 移除损坏连接

```
Remove(ctx, cn, err)
  ├─ 从 conns map 删除
  ├─ 状态 → Closed
  ├─ 关闭底层 TCP 连接
  └─ freeTurn() 释放槽位
```

## 4. 后台 Goroutine

连接池启动后会运行两个后台 goroutine：

| Goroutine | 职责 | 触发 |
|-----------|------|------|
| **idleCheck** | 检查空闲连接健康状态，清理死连接 | `ConnMaxIdleTime`/`ConnMaxLifetime` 到期 |
| **reaper** | 定时收割超时/过期连接，补足 `MinIdleConns` | 定期轮询 |

## 5. 特殊连接池

### 5.1 StickyConnPool — 粘性连接池

用于 **事务 (Tx/WATCH)** 场景。`Tx` 需要在整个 WATCH-MULTI-EXEC 周期内独占同一根连接，`StickyConnPool` 首次 Get 后始终返回同一根连接。

```
StickyConnPool 结构:
  pool   Pooler     ← 底层的真实 ConnPool
  sticky *Conn      ← 粘住的那根连接
```

### 5.2 SingleConnPool — 单连接池

用于 `initConn()` / `reAuthConnection()` 等场景。包装指定的 `*Conn`，不涉及任何池化逻辑，只是让已有连接兼容 `Pooler` 接口。

### 5.3 PubSubPool — 发布订阅连接池

Pub/Sub 连接需要长期持有且不归还，`PubSubPool` 从底层池中取一根连接作为专用 Pub/Sub 连接，不再参与普通命令的 Get/Put 循环。

## 6. 关键设计要点

| 设计点 | 说明 |
|--------|------|
| **信号量 + 空闲列表 双层** | 信号量控制并发上限，空闲列表提供热路径缓存 |
| **FIFO/LIFO 可选** | `PoolFIFO` 控制获取空闲连接的顺序，FIFO 利于关闭空闲连接，LIFO 利于热点连接 |
| **原子操作 + 无锁读取** | `idleConnsLen` 等用 atomic，避免热路径 mutex 竞争 |
| **Pool Hooks 机制** | 通过 `atomic.Pointer[PoolHookManager]` 实现 COW，支持运行时动态注入 Put/Remove 钩子（用于维护通知升级/降级） |
| **MaxConcurrentDials** | 限制同时新建连接的 goroutine 数，防止惊群效应 |
| **MinIdleConns** | 保持最低空闲连接数，减少冷启动延迟 |
| **ConnMaxIdleTime / ConnMaxLifetime** | 控制连接最大空闲时间和最大存活时间，防止连接泄漏 |
| **状态机保护** | 每个 Conn 有严格的状态机，防止并发误用（如归还已关闭的连接） |
