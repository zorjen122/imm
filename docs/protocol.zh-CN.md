# IMM 协议 Wiki

本文记录客户端开始业务通信所需的步骤，以及一条聊天消息如何通过 Client、Gateway 和 Message。按通信阶段组织时序，并把每个阶段连到消息定义和实现。

## 导航

- [1. 通信边界](#1-通信边界)
- [2. 业务请求前的连接过程](#2-业务请求前的连接过程)
- [3. 在线租约](#3-在线租约)
- [4. 分帧和消息封装](#4-分帧和消息封装)
- [5. 单聊发送时序](#5-单聊发送时序)

## 1. 通信边界

| 链路 | 传输 | 用途 |
| --- | --- | --- |
| Client → Gate | HTTP + ProtoJSON | 账号登录、注册、验证码、查询 Gateway 地址 |
| Gate → State | gRPC 一元调用 | 选择 Gateway 地址 |
| Gateway → State | gRPC 一元调用 | 获取 Message 节点拓扑 |
| Client ↔ Gateway | TCP + 长度头 + Protobuf | TCP 登录、业务请求、服务器推送及客户端回执 |
| Gateway ↔ Message | gRPC 双向流 | 流注册、内部命令、命令结果和下行转发 |
| Gateway / Message → Redis | Redis 命令 | Gateway 验证登录凭据并维护租约。Message 据租约核对请求身份、定位在线设备 |
| Message → File | gRPC 一元调用 | 上传或下载文件分片 |

**Gate** 是账号 HTTP 入口，**Gateway** 持有客户端 TCP 连接，**Message** 执行聊天业务。服务器主动推送时，由目标设备所在的 Gateway 发送。下文的 **shard** 指服务进程内持有一组连接及其状态的 Seastar 执行单元。

源定义见 [Gate HTTP 消息](../server/gate/proto/gate_api.proto)、[State RPC](../server/common/proto/state.proto)、[客户端 TCP 消息](../server/common/proto/tcp_message.proto)、[Gateway–Message 流](../server/common/proto/gateway_message.proto)和 [File RPC](../server/common/proto/file.proto)。监听地址与传输保护见[配置说明](configuration.zh-CN.md)。

## 2. 业务请求前的连接过程

### 2.1 Gateway 准备内部流

~~~mermaid
sequenceDiagram
    participant G as Gateway shard
    participant S as State
    participant M as Message 接入 shard
    G->>S: ListMessageNodes
    S-->>G: Message 节点拓扑
    G->>M: Connect，首帧 RegisterGateway
    M-->>G: RegisterResult.accepted = true
    Note over G,M: 此流可以承载业务命令和推送
    G->>M: StreamHeartbeat
    M-->>G: StreamHeartbeatAck
~~~

1. Gateway 的每个 shard 从 State 拉取拓扑，为每个配置有效且启用的 Message 节点尝试建立一条流。同一 Gateway 节点的各 shard 用相同的 Gateway ID 计算 Message 的接入 shard，端口为 Message 基准端口加上接入 shard 编号。
2. 首帧 `RegisterGateway` 声明 Gateway 节点 ID、进程实例 ID、Gateway shard 和流标识等信息。
3. Gateway 收到成功注册结果后将流视为可用。启动时，**每个 Gateway shard 至少要有一条可用的 Message 流**，之后才开放客户端 TCP 监听。拓扑循环当前每轮结束后等待约 5 秒，在可用流上发送心跳。
4. Message 按 `(gateway_id, instance_id, shard_id)` 查找已注册的流。

[Gateway 启动](../server/gateway/main.cc) · [拓扑刷新与选流](../server/gateway/io/driver.cc) · [Gateway 流回调](../server/gateway/io/message_link.cc) · [Message 注册表](../server/message/transport/server.cc)

### 2.2 Client 先做 HTTP 登录，再绑定 TCP 连接

~~~mermaid
sequenceDiagram
    participant C as Client
    participant H as Gate
    participant S as State
    participant G as Gateway
    participant R as Redis
    C->>H: POST /post-signIn
    H->>S: PickConnectionGateway
    S-->>H: Gateway 地址
    H->>R: 保存短期聊天凭据
    H-->>C: uid、Gateway 地址、chatToken
    C->>G: 建立 TCP 连接
    C->>G: OP_LOGIN，携带 uid、device_id、auth_token
    G->>R: 校验聊天凭据
    Note over G: 首次绑定时检查用户资料和设备归属
    G->>R: 发布本连接的租约，返回上一条租约
    Note over G: 若上一条连接属于本进程，尝试关闭它
    G->>R: 确认本连接仍持有租约并续期
    G-->>C: ClientResponse，LoginResponse.uid
    Note over C,G: 客户端可以开始发送业务请求
~~~

- TCP 建立后，Client 发送 `LoginRequest`。其中 `auth_token` 是 HTTP 阶段拿到的 `chatToken`。需要初始化资料时，在同一个请求里设置 `init_profile` 并填写资料字段。
- TCP 登录成功后，Gateway 从已绑定的连接取得业务身份。尚未登录时，Gateway 拒绝业务请求。

[HTTP 路由和编码](../server/gate/api/protocol.cc) · [Gate 登录处理](../server/gate/transaction/handlers.cc) · [State 选节点](../server/state/service.cc) · [Gateway 登录](../server/gateway/transaction/service.cc)

## 3. 在线租约

`SessionLease` 是按用户和设备保存的**当前在线连接记录**。一个用户的不同设备分别持有租约。同一设备再次登录时，新连接替换该设备的记录。聊天凭据在 TCP 登录时校验，登录后的转发检查使用独立续期的在线租约。

| 字段 | 用途 |
| --- | --- |
| `device_id` | 与用户 ID 一起定位设备的租约 |
| `gateway_id` | 当前连接所在的 Gateway 节点 |
| `instance_id` | 区分同一个 Gateway 节点重启前后的进程 |
| `shard_id` | Gateway 上持有客户端连接的 shard |
| `connection_id` | 接收 TCP 连接时分配的连接 ID |
| `generation` | Redis 按用户和设备递增的绑定代数，每次重新绑定取一个新值 |

| Redis 键 | 内容 |
| --- | --- |
| `im:session:<uid>:<device_id>` | 租约的 JSON 表示。绑定或续期后有效 **60 秒** |
| `im:sessionGeneration:<uid>:<device_id>` | 绑定时递增的计数器，当前脚本不设置过期时间 |
| `im:userSessions:<uid>` | 用户的设备索引。绑定或续期后有效 **120 秒**，投递时仍须逐个查询设备租约 |

[租约定义](../server/common/proto/gateway_message.proto) · [Redis 脚本](../server/gateway/io/driver.cc) · [Gateway 续期入口](../server/gateway/transport/connection.cc) · [Message 鉴权和投递](../server/message/transaction/service.cc) · [目标 Gateway 校验](../server/gateway/transport/server.cc)

## 4. 分帧和消息封装

### 4.1 Client ↔ Gateway

每帧以 **4 字节无符号大端整数**开头，其值是随后序列化 `ClientEnvelope` 的字节数，长度头自身不计入。Gateway 的收发正文上限均为 **10 MiB**。读到零长度时 Gateway 跳过该帧。业务心跳走有正文的 `OP_PING`。

~~~text
TCP 字节流
└─ [4 字节正文长度][序列化的 ClientEnvelope]
   └─ body（oneof）
      ├─ request  = ClientRequest  { request_id, operation, packet }
      ├─ response = ClientResponse { request_id, operation, packet }
      └─ push     = ClientPush     { delivery_id, type, packet }

Packet
├─ status（可选，响应结果）
└─ payload（oneof，例如 login_request、send_text_request、text_message_push）
~~~

信封说明一帧是请求、响应还是推送，请求的 `operation` 还必须与内部 `Packet.payload` 匹配，例如 `OP_SEND_TEXT` 对应 `send_text_request`。响应原样返回请求的 `request_id` 和 `operation`。错误响应可以只包含 `Packet.status`。服务器主动推送使用 `type` 和 `delivery_id`。

[信封与 Packet 定义](../server/common/proto/tcp_message.proto) · [Gateway 分帧](../server/gateway/transport/connection.cc) · [信封校验](../server/gateway/api/protocol.cc) · [长度上限](../server/common/include/Const.h)

### 4.2 Gateway ↔ Message

内部链路由 gRPC 分帧。外层是 `GatewayToMessageFrame` 或 `MessageToGatewayFrame`。其中内部命令、结果和下行转发把序列化的 `Packet` 放在 `bytes packet` 字段里。

| 方向 | 流内消息 | 携带的数据 |
| --- | --- | --- |
| 来源 Gateway → Message | `CommandEnvelope` | Client 的业务 `Packet`，另带操作、会话提示与连接身份 |
| Message → 来源 Gateway | `CommandResult` | 响应 `Packet`、业务错误码和内部重试提示。Gateway 将 `Packet` 封装进 `ClientResponse` |
| Message → 目标 Gateway | `ClientForwardEnvelope` | 推送 `Packet`、目标用户设备、预期连接 ID 和代数。Gateway 将 `Packet` 封装进 `ClientPush` |
| 目标 Gateway → Message | `ClientForwardAck` | 用 `forward_id` 关联的 Gateway 转发结果 |

| 标识 | 作用 |
| --- | --- |
| 客户端 `request_id` | 匹配一次 TCP 请求与响应。Gateway 在共享流上用 `connection_id + ":" + request_id` 作为内部请求 ID，回 TCP 响应时恢复原 ID |
| `client_message_id` | 同一发送者重试同一聊天消息时保持不变，Message 用它去重 |
| `message_id` | 服务端持久化消息的 ID，也用作聊天消息推送的可靠序号 |
| `conversation_id` + `conversation_seq` | 标识消息在会话中的位置，用于增量同步和客户端回执 |
| `forward_id` | 关联某个设备的一次内部转发及 Gateway 回报 |

[流封装定义](../server/common/proto/gateway_message.proto) · [内部请求 ID 的生成与恢复](../server/gateway/io/driver.cc) · [构造转发信封](../server/message/api/protocol.cc)

## 5. 单聊发送时序

~~~mermaid
sequenceDiagram
    participant A as 发送方 Client
    participant GA as 来源 Gateway
    participant M as Message
    participant GB as 目标 Gateway
    participant B as 接收方 Client
    A->>GA: OP_SEND_TEXT，request_id 与 client_message_id
    GA->>M: CommandEnvelope，内部请求 ID 与连接身份
    Note over M: 校验租约、好友关系并提交消息
    M-->>GA: CommandResult，message_id 与会话位置
    GA-->>A: ClientResponse，原 request_id
    M->>GB: ClientForwardEnvelope，预期连接身份
    Note over GB: 校验连接并把推送加入写队列
    GB-->>M: ClientForwardAck，QUEUED
    GB-->>B: ClientPush，TextMessagePush
    B->>GB: OP_ACKNOWLEDGE，MessageReceipt
    GB->>M: 有会话位置时转发回执，更新进度
~~~

[Gateway 选路](../server/gateway/io/driver.cc) · [Message 回复及投递](../server/message/transaction/service.cc) · [单聊保存事务](../server/message/io/mysql_store.cc)
