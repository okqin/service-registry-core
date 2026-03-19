# 服务注册发现核心模块 — Rust 开发规格文档

> **文档版本**：v1.0
> **目标语言**：Rust 2024
> **目标 crate**：`service-registry-core`
> **适用范围**：核心领域逻辑、应用逻辑层、存储端口定义
> **明确排除**：HTTP、gRPC、CLI、消息队列等所有传输层/API 层实现
> **面向读者**：Coding Agent / Rust 开发者

---

## 1. 目标与边界

### 1.1 一句话目标

实现一个高性能、可持久化、面向 Rust 2024 的服务注册与发现核心模块，能够支撑数千个服务实例的注册与查询，并以传输层无关的纯 Rust API 对外暴露能力。

### 1.2 核心职责

- 维护服务实例的注册状态（注册 / 注销 / 心跳续约）
- 提供服务发现能力（按服务名查询健康实例列表）
- 持久化注册数据，进程重启后可恢复状态
- 支持健康检查与过期实例自动清理
- 为上层 Adapter 提供稳定、可测试、无框架耦合的 Rust 接口

### 1.3 明确不做（Out of Scope）

| 排除项 | 说明 |
|--------|------|
| HTTP / REST API | 由上层 Adapter 负责，不在本模块实现 |
| gRPC / Protobuf | 同上 |
| CLI 命令行接口 | 同上 |
| 消息驱动适配器 | 同上 |
| 服务间负载均衡策略 | 调用方自行处理，本模块只返回实例列表 |
| 分布式一致性协议 | 当前版本为单节点设计，集群扩展仅预留端口 |
| 认证 / 鉴权 | 由 API 层负责 |
| 主动拨测 | 当前版本仅支持客户端主动心跳 |
| 旧协议字段兼容 | 由 Adapter 负责解析与拼装；核心只提供透明存储槽，不解释字段语义 |

---

## 2. Rust 优先设计原则（优先级从高到低）

1. **正确性优先**：注册状态必须准确，过期判断与恢复逻辑必须可证明且可测试。
2. **所有权清晰**：可变状态仅由应用层 Actor 持有，避免跨任务共享可变状态导致竞态。
3. **类型表达约束**：领域对象必须用新类型和值对象表达约束，尽量让非法状态无法表示。
4. **端口与实现解耦**：领域层只依赖 trait 和数据模型，不依赖传输框架、数据库驱动或文件格式。
5. **异步边界最小化**：只在真正需要 IO 或调度的边界使用 `async`，纯领域逻辑保持同步且可单测。
6. **结果可观测**：所有关键操作必须以 `tracing` 记录，并为错误保留上下文。
7. **实现可替换**：默认先提供内存实现，持久化实现通过端口替换，不回写到核心逻辑。

---

## 3. 数据模型

### 3.1 边界命令对象（Adapter -> Application）

边界命令对象允许携带原始字符串与数值，应用层在进入核心逻辑前必须完成验证与转换。它们需要兼容 `serde` 和 `validator`，但不得直接在领域层流转。

其中 `metadata` 仅用于承载核心理解并可能参与过滤的规范化字符串标签；对于上层 Adapter 为兼容旧协议而收集到的未知 JSON 字段，必须放入 `passthrough_fields`，不得复用 `metadata`。

```rust
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use validator::Validate;

#[derive(Debug, Clone, Serialize, Deserialize, Validate)]
#[serde(rename_all = "camelCase")]
pub struct RegistrationCommand {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance_id: Option<String>,
    #[validate(length(min = 1, max = 128), regex(path = "*SERVICE_NAME_REGEX"))]
    pub service_name: String,
    #[validate(custom(function = "validate_host"))]
    pub host: String,
    #[validate(range(min = 1, max = 65535))]
    pub port: u16,
    #[serde(default)]
    #[validate(custom(function = "validate_metadata"))]
    pub metadata: BTreeMap<String, String>,
    #[serde(default)]
    #[validate(custom(function = "validate_passthrough_fields"))]
    pub passthrough_fields: BTreeMap<String, Value>,
    #[serde(default = "default_ttl_seconds")]
    #[validate(range(min = 5, max = 3600))]
    pub ttl_seconds: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, Validate)]
#[serde(rename_all = "camelCase")]
pub struct HeartbeatCommand {
    #[validate(length(min = 1))]
    pub instance_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Validate)]
#[serde(rename_all = "camelCase")]
pub struct DiscoveryQuery {
    #[validate(length(min = 1, max = 128), regex(path = "*SERVICE_NAME_REGEX"))]
    pub service_name: String,
}
```

说明：若 HTTP/JSON Adapter 需要兼容旧系统的“未知顶层字段”，推荐在 Adapter 自己的请求 DTO 中使用 `#[serde(flatten)]` 捕获额外字段，再映射到 `RegistrationCommand.passthrough_fields`。核心注册模块不直接承担旧协议字段名兼容逻辑。

### 3.2 领域值对象与内部已验证命令

命令对象验证通过后，必须立即转换为强类型的领域值对象。除边界层外，核心逻辑中不再传递裸 `String`/`u16`/`u32` 来表示服务名、主机、TTL 或实例 ID。

```rust
use std::collections::BTreeMap;
use std::num::{NonZeroU16, NonZeroU32};

use derive_builder::Builder;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct InstanceId(pub String);

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ServiceName(pub String);

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct HostAddress(pub String);

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct MetadataKey(pub String);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TtlSeconds(pub NonZeroU32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TimestampMillis(pub u64);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServiceEndpoint {
    pub host: HostAddress,
    pub port: NonZeroU16,
}

#[derive(Debug, Clone, PartialEq, Eq, Builder)]
pub struct ValidatedRegistration {
    #[builder(default)]
    pub instance_id: Option<InstanceId>,
    pub service_name: ServiceName,
    pub endpoint: ServiceEndpoint,
    #[builder(default)]
    pub metadata: BTreeMap<MetadataKey, String>,
    #[builder(default)]
    pub passthrough_fields: BTreeMap<String, Value>,
    pub ttl: TtlSeconds,
}
```

### 3.3 服务实例与查询结果

```rust
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum InstanceStatus {
    Up,
    Down,
    Expired,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct ServiceInstance {
    pub instance_id: InstanceId,
    pub service_name: ServiceName,
    pub endpoint: ServiceEndpoint,
    #[serde(default)]
    pub metadata: BTreeMap<MetadataKey, String>,
    #[serde(default)]
    pub passthrough_fields: BTreeMap<String, Value>,
    pub status: InstanceStatus,
    pub registered_at: TimestampMillis,
    pub last_heartbeat_at: TimestampMillis,
    pub ttl: TtlSeconds,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct DiscoveryResult {
    pub service_name: ServiceName,
    pub instances: Vec<ServiceInstance>,
    pub total_count: usize,
}
```

### 3.4 约束规则

| 字段/类型 | 约束 |
|-----------|------|
| `ServiceName` | 允许 ASCII 字母（大小写）、数字、连字符，长度 `1..=128`；保留原始大小写，不做大小写折叠或归一化 |
| `HostAddress` | 合法 IP 地址或合法主机名 |
| `NonZeroU16` 端口 | 端口范围 `1..=65535` |
| `TtlSeconds` | TTL 范围 `5..=3600` |
| 自动生成 `InstanceId` | 格式 `{service_name}:{host}:{port}:{uuid}`；其中 `service_name` 保留验证通过后的原始大小写 |
| `MetadataKey` | 仅允许小写字母、数字、点、连字符 |
| `metadata` | 最多 64 个 KV，对外序列化时保持稳定顺序；仅用于核心可理解且可能参与过滤的字符串标签 |
| `passthrough_fields` | 保存 Adapter 映射的额外 JSON 字段，键保留原始大小写，值允许任意合法 JSON；核心只负责存储与回传，不参与索引、过滤、排序或业务语义校验 |
| `RegistryTimestamp` | 使用 `chrono::DateTime<Utc>` 表达 UTC 时间点；对外序列化保持 Unix epoch 毫秒；比较时一律基于同一 `Clock` 提供者 |

边界层 `SERVICE_NAME_REGEX` 推荐定义为 `^[A-Za-z0-9-]{1,128}$`。

当上层 Adapter 需要把 `passthrough_fields` 重新投影为旧协议的顶层字段时，字段名冲突检测与覆盖策略由 Adapter 负责；核心只保证 `ServiceInstance.passthrough_fields` 的内容可稳定持久化并原样回传。

`validate_passthrough_fields` 只允许执行与资源保护相关的通用校验，例如字段数量、嵌套深度或序列化后大小限制；不得引入任何旧协议专用字段规则。

### 3.5 默认值

- 默认 TTL：`30` 秒
- `metadata` 默认值：空 `BTreeMap`
- `passthrough_fields` 默认值：空 `BTreeMap`
- `discover()` 返回的实例顺序：按 `(host, port, instance_id)` 升序稳定排序
- `list_services()` 返回值：去重后按 `ServiceName` 原始值的 Rust `Ord` 升序排序

---

## 4. 核心组件与接口契约

### 4.1 对外应用接口：`RegistryHandle`

对外暴露的不是框架接口，而是一个可克隆的 Rust 句柄。上层 HTTP/gRPC Adapter 只持有该句柄并调用异步方法。

```rust
#[derive(Debug, Clone)]
pub struct RegistryHandle {
    // 内部封装 mpsc::Sender<RegistryCommand>
}

impl RegistryHandle {
    /// 注册服务实例。
    ///
    /// # Errors
    /// 返回验证错误或存储错误。
    pub async fn register(
        &self,
        command: RegistrationCommand,
    ) -> RegistryResult<ServiceInstance>;

    /// 注销服务实例。
    ///
    /// # Errors
    /// 当实例不存在或存储失败时返回错误。
    pub async fn deregister(&self, instance_id: String) -> RegistryResult<()>;

    /// 续约心跳。
    ///
    /// # Errors
    /// 当实例不存在、已过期或存储失败时返回错误。
    pub async fn heartbeat(
        &self,
        command: HeartbeatCommand,
    ) -> RegistryResult<ServiceInstance>;

    /// 查询指定服务的所有健康实例。
    ///
    /// # Errors
    /// 当服务名无效或底层存储读取失败时返回错误。
    pub async fn discover(&self, query: DiscoveryQuery) -> RegistryResult<DiscoveryResult>;

    /// 查询单个实例详情。
    pub async fn get_instance(&self, instance_id: String) -> RegistryResult<ServiceInstance>;

    /// 获取所有已注册服务名列表。
    pub async fn list_services(&self) -> RegistryResult<Vec<ServiceName>>;
}
```

### 4.2 内部执行模型：`RegistryActor`

实现必须采用 Actor 模式：单一任务拥有可变状态，所有写操作通过 `mpsc` 消息串行化，避免 `Mutex<HashMap<...>>` 或 `RwLock<HashMap<...>>`。

```rust
use tokio::sync::{mpsc, oneshot};

#[derive(Debug)]
pub enum RegistryCommand {
    Register {
        command: RegistrationCommand,
        reply_tx: oneshot::Sender<RegistryResult<ServiceInstance>>,
    },
    Deregister {
        instance_id: String,
        reply_tx: oneshot::Sender<RegistryResult<()>>,
    },
    Heartbeat {
        command: HeartbeatCommand,
        reply_tx: oneshot::Sender<RegistryResult<ServiceInstance>>,
    },
    Discover {
        query: DiscoveryQuery,
        reply_tx: oneshot::Sender<RegistryResult<DiscoveryResult>>,
    },
    GetInstance {
        instance_id: String,
        reply_tx: oneshot::Sender<RegistryResult<ServiceInstance>>,
    },
    ListServices {
        reply_tx: oneshot::Sender<RegistryResult<Vec<ServiceName>>>,
    },
    ExpireOverdue {
        now: TimestampMillis,
        reply_tx: oneshot::Sender<RegistryResult<Vec<InstanceId>>>,
    },
}
```

Actor 内部必须维护以下状态：

- 主索引：`BTreeMap<InstanceId, ServiceInstance>`
- 服务索引：`BTreeMap<ServiceName, BTreeSet<InstanceId>>`
- 可选配置快照：使用 `ArcSwap` 持有只读运行时配置

### 4.3 存储、时钟与 ID 端口

本模块只声明端口，不绑定具体基础设施实现。由于默认实现将通过泛型注入，trait 直接使用 Rust 稳定版原生 `async fn`；若后续确实需要 `dyn Trait`，才允许引入 `async-trait`，并在模块文档中说明对象安全原因。

```rust
pub trait RegistryRepository: Send + Sync + 'static {
    async fn save(&self, instance: &ServiceInstance) -> RegistryResult<()>;
    async fn delete(&self, instance_id: &InstanceId) -> RegistryResult<()>;
    async fn find_by_id(
        &self,
        instance_id: &InstanceId,
    ) -> RegistryResult<Option<ServiceInstance>>;
    async fn find_by_service_name(
        &self,
        service_name: &ServiceName,
    ) -> RegistryResult<Vec<ServiceInstance>>;
    async fn find_all(&self) -> RegistryResult<Vec<ServiceInstance>>;
}

pub trait Clock: Send + Sync + 'static {
    fn now(&self) -> TimestampMillis;
}

pub trait InstanceIdGenerator: Send + Sync + 'static {
    fn generate(&self, service_name: &ServiceName, endpoint: &ServiceEndpoint) -> InstanceId;
}
```

### 4.4 健康检查组件：`HealthChecker`

健康检查不是独立维护状态的服务，而是定时向 `RegistryActor` 发送 `ExpireOverdue` 命令的后台任务。

```rust
#[derive(Debug)]
pub struct HealthChecker {
    interval_seconds: NonZeroU32,
    handle: RegistryHandle,
}

impl HealthChecker {
    /// 周期性触发过期扫描，直到收到关闭信号。
    pub async fn run(self, shutdown_rx: tokio::sync::watch::Receiver<bool>) -> RegistryResult<()>;
}
```

---

## 5. 错误模型

错误类型必须使用 `thiserror`，并保留稳定、可匹配的领域语义。禁止裸 `String` 错误和 `panic!` 替代业务错误。

```rust
use std::error::Error as StdError;

use thiserror::Error;

pub type BoxError = Box<dyn StdError + Send + Sync + 'static>;
pub type RegistryResult<T> = Result<T, RegistryError>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidationViolation {
    pub field: &'static str,
    pub message: String,
}

#[derive(Debug, Error)]
#[non_exhaustive]
pub enum RegistryError {
    #[error("validation failed")]
    Validation {
        violations: Vec<ValidationViolation>,
    },

    #[error("instance not found: {instance_id}")]
    InstanceNotFound {
        instance_id: String,
    },

    #[error("instance expired, re-registration required: {instance_id}")]
    InstanceExpired {
        instance_id: String,
    },

    #[error("storage operation failed during {operation}")]
    Storage {
        operation: &'static str,
        #[source]
        source: BoxError,
    },

    #[error("background task stopped unexpectedly: {task}")]
    TaskTerminated {
        task: &'static str,
    },
}
```

错误映射规则：

- 参数校验失败：`RegistryError::Validation`
- 查询不存在实例：`RegistryError::InstanceNotFound`
- 对已过期实例续约：`RegistryError::InstanceExpired`
- 持久化读写失败：`RegistryError::Storage`
- 后台任务 panic / channel 意外关闭：`RegistryError::TaskTerminated`

---

## 6. 功能规格（行为描述）

### 6.1 注册（Register）

```text
Given 合法的 RegistrationCommand
When  调用 handle.register().await
Then  应完成命令校验、生成或确认 instance_id，创建 ServiceInstance
      status = Up，写入存储，返回完整实例对象

Given service_name = "Payment-Service"
When  调用 handle.register().await
Then  应通过校验，并在 `ServiceInstance.service_name` 与后续 `discover()` / `list_services()` 结果中保留原始大小写值

Given 上层 Adapter 已将旧协议中的未知 JSON 字段映射到 `passthrough_fields`
When  调用 handle.register().await
Then  核心必须将这些字段原样保存到 `ServiceInstance.passthrough_fields`
      且后续 `get_instance()` / `discover()` 返回时保持值不变

Given instance_id 已存在且 status = Up
When  调用 register()（相同 instance_id）
Then  视为幂等注册，刷新 last_heartbeat_at = 当前时间
      registered_at 保持原值，其余业务字段（包括 `metadata`、`passthrough_fields`、`ttl`）保持既有值，返回更新后实例

Given instance_id 已存在且 status = Expired 或 Down
When  调用 register()
Then  重新激活实例，status = Up
      last_heartbeat_at = 当前时间
      registered_at = 当前时间
      `metadata`、`passthrough_fields` 与 `ttl` 使用本次请求值覆盖

Given service_name 含空格、下划线或其他非法字符
When  调用 register()
Then  返回 RegistryError::Validation
      不写入存储，不更新任何索引

Given port = 0 或 ttl 超出 5..=3600
When  调用 register()
Then  返回 RegistryError::Validation
```

### 6.2 注销（Deregister）

```text
Given 存在的 instance_id
When  调用 deregister()
Then  从主索引、服务索引和持久化存储中物理删除该实例
      discover() 不再返回该实例

Given 不存在的 instance_id
When  调用 deregister()
Then  返回 RegistryError::InstanceNotFound
```

### 6.3 心跳续约（Heartbeat）

```text
Given status = Up 的实例
When  调用 heartbeat()
Then  更新 last_heartbeat_at = 当前时间
      status 保持 Up，返回更新后实例
      `metadata` 与 `passthrough_fields` 不得被修改

Given status = Expired 的实例
When  调用 heartbeat()
Then  返回 RegistryError::InstanceExpired
      不更新存储，要求调用方重新注册

Given 不存在的 instance_id
When  调用 heartbeat()
Then  返回 RegistryError::InstanceNotFound
```

### 6.4 服务发现（Discover）

```text
Given service_name = "Payment-Service"，存在 3 个 Up 实例、1 个 Expired 实例
When  调用 discover()
Then  返回 3 个 Up 实例，Expired 实例不得包含在结果中
      total_count = 3
      返回顺序稳定
      每个实例的 `passthrough_fields` 必须与注册时保存的值一致

Given service_name 从未注册
When  调用 discover()
Then  返回 DiscoveryResult { instances: [], total_count: 0 }
      不报错

Given service_name 非法
When  调用 discover()
Then  返回 RegistryError::Validation
```

### 6.5 健康检查与过期清理

```text
Given 某实例的 last_heartbeat_at + ttl 秒 < 当前时间
When  HealthChecker 触发 ExpireOverdue
Then  该实例 status 更新为 Expired
      discover() 结果中不再出现该实例
      返回值包含该 instance_id

Given 所有实例心跳均在有效期内
When  触发 ExpireOverdue
Then  无实例状态变更，返回空列表
```

### 6.6 服务列表

```text
Given 已注册多个服务，其中部分服务当前无健康实例
When  调用 list_services()
Then  返回当前仍至少存在一条实例记录的服务名
      包含仅有 Down 或 Expired 实例的服务
      结果去重，并按 `ServiceName` 原始值的 Rust `Ord` 升序排列

Given 尚无任何注册
When  调用 list_services()
Then  返回空列表
```

---

## 7. 持久化要求

- 存储端口为 `RegistryRepository`，核心逻辑只能依赖该端口
- P0 必须提供 `InMemoryRegistryRepository`
- P1 首选 `FileRegistryRepository`
  - 建议格式：快照文件 + 追加日志（JSON Lines 或 CBOR 均可）
  - 写入策略：先写临时文件，再原子 `rename`
  - 恢复策略：启动时先加载快照，再回放日志
- 若后续引入 SQLite，实现必须额外满足：
  - 需要书面说明为何文件实现无法满足性能/恢复要求
  - 阻塞式数据库调用必须放到专用线程或 `spawn_blocking`
  - 不得把阻塞 IO 直接放在 Tokio 核心执行线程
- 持久化恢复必须保留所有实例状态，包括 `Expired`，以及 `passthrough_fields` 的完整内容
- 所有持久化失败都必须包装为 `RegistryError::Storage`
- 恢复流程必须校验存储格式版本，至少保留 `schema_version`

---

## 8. 并发、生命周期与性能要求

### 8.1 并发与生命周期

- 所有写请求必须进入同一个 `RegistryActor`
- `RegistryHandle` 对外可 `Clone`，但只作为消息发送端
- Actor 与后台任务必须通过 `tokio::task::JoinSet` 管理
- 关闭流程必须显式等待所有后台任务退出
- 任何后台任务 panic 都必须被捕获并映射为 `RegistryError::TaskTerminated`
- 禁止使用 `Mutex<HashMap<...>>` 或 `RwLock<HashMap<...>>` 存放主状态
- 若某个共享只读配置需要热更新，使用 `ArcSwap`
- 若某个基础设施实现确实需要共享并发 Map，可使用 `DashMap`，但不得因此绕过 Actor 的写入串行化语义

### 8.2 性能目标

| 指标 | 目标 |
|------|------|
| 单次 `register()` 延迟 | 内存实现 `< 1ms`，持久化实现 `< 10ms`（P99） |
| 单次 `discover()` 延迟 | 内存实现 `< 1ms`，5000 个实例规模可达成 |
| `ExpireOverdue` 扫描耗时 | 5000 个实例 `< 50ms` |
| 并发注册 | 同一 `instance_id` 并发调用时不产生重复记录 |
| 邮箱容量 | `mpsc` 使用有界队列，默认建议 `1024` |

### 8.3 可观测性

- `register`、`deregister`、`heartbeat`、`discover`、`expire` 必须加 `#[tracing::instrument]`
- 不记录敏感信息
- 默认不得记录 `passthrough_fields` 的完整内容；如确有排障需要，最多记录键数量或显式脱敏后的摘要
- 每次状态迁移至少记录：`instance_id`、`service_name`、旧状态、新状态

---

## 9. 推荐依赖与工具链

以下为本次 Rust 改写建议采用的 crate 组合；实现阶段应统一放入 `[workspace.dependencies]`，并在 `rust-toolchain.toml` 中固定最新稳定版 Rust。

| 依赖 | 当前建议版本 | 用途 |
|------|--------------|------|
| `tokio` | `~1` | 异步运行时、`mpsc`、`oneshot`、`time` |
| `serde` | `^1` | 序列化/反序列化 |
| `serde_json` | `^1` | `passthrough_fields` 的 JSON 值表达与持久化 |
| `thiserror` | `^2` | 库级错误类型 |
| `tracing` | `^0.1` | 结构化日志与诊断 |
| `validator` | `^0.20` | 边界命令校验 |
| `chrono` | `^0.4.44` | 时间表示与格式化 |
| `derive_builder` | `^0.20.2` | 已验证命令或复杂领域对象构造 |
| `dashmap` | `^6` | 仅限需要独立共享并发 Map 的基础设施实现 |
| `arc-swap` | `^1` | 读多写少的配置快照 |
| `uuid` | `^1` | 自动生成 `instance_id` 后缀 |

实现期必须满足：

- `edition = "2024"`
- 提交前执行：
  - `cargo build`
  - `cargo test`
  - `cargo +nightly fmt`
  - `cargo clippy -- -D warnings -W clippy::pedantic`
  - `cargo audit`
  - `cargo deny check`

---

## 10. 任务清单

### P0（必须完成，核心功能）

- [ ] 定义边界命令对象、领域值对象、错误类型
- [ ] 实现 `RegistryHandle` 和 `RegistryActor`
- [ ] 实现 `InMemoryRegistryRepository`
- [ ] 实现 `register`、`deregister`、`heartbeat`、`discover`、`get_instance`、`list_services`
- [ ] 实现 `HealthChecker`
- [ ] 实现命令校验与原始命令到领域对象的转换
- [ ] 实现 `passthrough_fields` 的透明存储、持久化与回传
- [ ] 为所有 P0 功能编写单元测试与集成测试

### P1（应该完成，可持久化）

- [ ] 实现 `FileRegistryRepository`
- [ ] 启动时恢复实例数据
- [ ] 增加异常恢复与格式版本校验
- [ ] 为恢复、重启与故障场景补齐集成测试

### P2（可以完成，增强能力）

- [ ] 基于 metadata 的过滤查询
- [ ] 变更事件发布端口 `RegistryEventSink`
- [ ] 运行时配置热更新
- [ ] 可插拔实例选择策略扩展点

---

## 11. 验收标准（Definition of Done）

### 11.1 功能验收

- [ ] 单元测试全部通过，核心服务层覆盖关键路径与错误路径
- [ ] 注册后实例可被 `discover` 立即返回
- [ ] 超过 TTL 未心跳的实例不会再出现在 `discover` 结果中
- [ ] 同一 `instance_id` 并发注册 100 次，最终只保留一条记录
- [ ] 注册时写入的 `passthrough_fields` 在 `get_instance`、`discover` 与持久化恢复后保持不变
- [ ] 持久化实现重启后，`discover` 结果与重启前一致

### 11.2 Rust 代码质量验收

- [ ] `Cargo.toml` 中不引入传输层框架依赖
- [ ] 生产代码中无 `unwrap()` / `expect()`
- [ ] 所有错误均为 `RegistryError` 或其受控包装
- [ ] 所有公共类型和函数都有 Rust doc 注释，并包含 `# Errors`
- [ ] `cargo build`、`cargo test`、`cargo +nightly fmt`、`cargo clippy -- -D warnings -W clippy::pedantic` 全部通过
- [ ] `cargo audit` 与 `cargo deny check` 无阻断问题

---

## 12. 决策规则

### 12.1 遇到歧义时的默认行为

| 场景 | 默认行为 |
|------|----------|
| `register()` 时 `instance_id` 冲突 | 幂等处理，刷新心跳而非报错 |
| `discover()` 服务不存在 | 返回空列表，不报错 |
| 存储读取失败 | 包装为 `RegistryError::Storage` 上抛 |
| `ttl` 未提供 | 使用默认值 `30` 秒 |
| `instance_id` 未提供 | 通过 `InstanceIdGenerator` 自动生成 |

### 12.2 禁止 Agent 自行决定的事项

以下情况必须停止实现并报告，等待人工确认：

1. 修改 `RegistryRepository` trait 的对外语义
2. 修改 `ServiceInstance` 字段名或序列化格式
3. 引入新的传输层实现
4. 引入 `unsafe`
5. 引入 FFI 型持久化方案且没有明确性能理由
6. 修改持久化格式版本或迁移策略

### 12.3 冲突解决原则

**正确性 > 生命周期清晰 > 性能 > 代码简洁性**

---

## 13. 目录结构建议

```text
src/
├── lib.rs
├── application/
│   ├── health_checker.rs
│   ├── registry_actor.rs
│   └── registry_handle.rs
├── domain/
│   ├── error.rs
│   ├── instance.rs
│   ├── identifiers.rs
│   ├── registration.rs
│   └── validation.rs
├── ports/
│   ├── clock.rs
│   ├── id_generator.rs
│   └── registry_repository.rs
└── infrastructure/
    ├── in_memory/
    │   └── registry_repository.rs
    └── persistence/
        ├── file_registry_repository.rs
        └── storage_format.rs

tests/
├── registry_handle.rs
├── health_checker.rs
└── persistence_recovery.rs
```

测试组织要求：

- 单元测试优先放在对应模块内的 `#[cfg(test)] mod tests`
- 端到端行为与恢复场景放到 `tests/`
- 慢速恢复测试可使用 `#[ignore]`

---

## 14. 背景与上下文

- 本模块参考 Eureka / Consul 的核心注册逻辑，但不追求 API 兼容
- 当前版本是**单节点设计**
- 上层 Adapter 未来可通过依赖注入持有 `RegistryHandle`
- 健康检查采用客户端主动心跳模式，不主动探测服务端口

---

*文档结束。如有字段或行为未覆盖的边界情况，默认遵循第 12 节决策规则。*
