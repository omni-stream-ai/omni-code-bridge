# Agent 运行时插件：Bridge 技术设计

运行时插件声明自己实现的 Agent Runtime **契约**，以及启动或连接方式。Bridge 只校验契约、管理进程与生命周期，不按 Agent 品牌选择协议，也不内置品牌专用通道。通用适配器实现 `omni-agent-adapter/1`；ACP 由 Bridge 原生实现 `acp/1` 客户端，不需要额外适配器。

- 用户操作与验收：[产品规格 AG-07](https://github.com/omni-stream-ai/omni-code/blob/main/docs/product-spec/agent-runtime-plugins.md)。
- manifest 与发布示例：[插件作者指南](https://github.com/omni-stream-ai/omni-code-plugins/blob/main/docs/zh/agent-runtime-plugins.md)。
- 这里的「运行时」不是[项目运行环境](project-runtimes.md)，也不是 [Pi 扩展](pi-extension-bridge-protocol.md)。

## 1. 组件与数据流

```text
插件源索引 ──→ Omni Code 插件中心 ←── 当前 Bridge 的安装清单
manifest  ──→ 客户端校验 ID ──→ Bridge 校验 capability／契约 ──→ 设置存储
新建会话  ──→ Agent 目录项 ──→ Bridge 持久化运行时选择
发送消息  ──→ 解析会话绑定 ──→ Adapter 或原生 ACP ──→ 本地进程或 HTTP 服务
Agent 回包 ──→ Bridge 会话事件／消息投影 ──→ 客户端
```

| 组件 | 决策与职责 |
| --- | --- |
| 插件中心 | 按 ID 合并目录和所连 Bridge 的状态。同一 ID 有多个目录条目时取先出现的条目。客户端读取 manifest，核对条目 ID，再提交原始 JSON；不会在客户端执行插件。 |
| Bridge 安装层 | 校验 `schema_version: 1`、`capabilities` 与 `capability_configs.agent_runtime`，按主机平台安装产物或登记命令／端点，维护启用状态、连接参数和生命周期策略。官方 `codex`、`claude_code`、`opencode`、`acp`、`pi` 不跳过校验，也没有专用安装流程。 |
| Agent 目录 | 向客户端提供展示名称、底层 Agent 类型及可选状态。社区条目的选择器 ID 形如 `plugin:<id>`，这不是底层 Agent 类型。 |
| 会话域 | 保存会话绑定及 Agent 侧会话引用，处理回合与恢复。插件更新不改写会话，恢复上下文也不要求同一个本地进程一直活着。 |

已安装的旧记录仍能反序列化并继续服务已有会话；新建或更新插件必须使用能力声明格式。Bridge 不会把旧记录升级成新的品牌专用通道。

## 2. Manifest 与契约

新 manifest 必须声明能力，不再接受顶层 `type` 或 `runtime`：

```json
{
  "schema_version": 1,
  "id": "example-agent",
  "name": "Example Agent",
  "version": "1.0.0",
  "description": "Example Agent through the Omni Code Adapter Contract",
  "tags": ["agent", "adapter"],
  "capabilities": ["agent_runtime"],
  "capability_configs": {
    "agent_runtime": {
      "contract": "omni-agent-adapter/1",
      "command": "example-agent-adapter",
      "args": []
    }
  }
}
```

`capability_configs.agent_runtime` 的启动字段三选一：`command`、`artifacts`、`endpoint`。`contract` 目前只接受：

| 契约 | 实现方 | 传输 |
| --- | --- | --- |
| `omni-agent-adapter/1` | 插件自带适配器 | stdio 子进程，或 HTTP `/rpc` + `/events` |
| `acp/1` | Bridge 原生客户端 | ACP stdio 或 ACP HTTP，不需要安装适配器 |

Bridge 只认识契约，不关心适配器内部使用 Codex app-server、Claude stream-json、OpenCode HTTP API 还是私有协议。manifest 里的 `contract` 与适配器 `initialize` 返回的契约版本不一致时拒绝启动。官方 ID `codex`、`claude_code`、`opencode`、`acp`、`pi` 只用于延续已有会话和配置；`omni-codex-adapter`、`omni-claude-adapter`、`omni-opencode-adapter`、`omni-pi-adapter` 只能使用各自保留的 ID。

## 3. 管理接口

以下路径都基于 `/v2/agent-runtime-plugins`，复用 Bridge 客户端授权。除 `DELETE` 成功返回 `204` 外，成功响应使用 `{ "data": ... }` 封装。

| 方法与相对路径 | 请求 | `data` / 结果 |
| --- | --- | --- |
| `GET /` | 无 | 当前 Bridge 状态对象数组 |
| `POST /` | 完整 manifest | 安装或替换同 ID 条目后的状态 |
| `POST /{id}/install` | 无；仅保留官方 ID | 按内置快照登记官方条目；不会替用户安装裸 CLI |
| `PATCH /{id}` | `enabled` | 启用状态更新后的条目 |
| `PATCH /{id}/config` | `profile`、`endpoint`、`command`、`args`、`auth_token`、`default_model` 中需变更的字段 | 更新后的连接状态；Adapter 只接受令牌和默认模型，启动参数来自 manifest；不返回令牌明文 |
| `PATCH /{id}/policy` | `lifecycle`、`idle_timeout_seconds`、`shutdown_grace_seconds`、`max_processes_per_plugin` | 保存插件覆盖策略后的状态 |
| `POST /{id}/probe` | 无；Adapter 与 ACP | `attempted`、`success`、`mode`，以及适用的 `stage`、`message` |
| `DELETE /{id}` | 无 | 移除独立条目，或标记官方条目未安装；不清理产物 |

状态对象含 `manifest`、`installed`、`enabled`、`ready`、`policy`，可附 `message`。Adapter 与 ACP 条目适用时另外返回 `provider_id` 和 `acp`（连接参数、默认模型及 `has_token`）。未安装时不会标为已启用；未启用时不会标为就绪。Adapter 的就绪表示 manifest 中的命令可解析或端点可用；ACP HTTP 的就绪可只表示端点已配置。`ready` 不等于主动探测通过，也不等于真实会话回合成功。

不支持的 manifest、无效字段、产物获取失败等返回 `400`；找不到目标条目时返回 `404`；持久化失败返回 `500`。探测执行了但失败可以正常返回 `data.success: false`，调用方不能只看 HTTP 状态码。

## 4. 安装、更新与数据归属

1. **校验声明。** 只接受 `schema_version: 1`，必须声明 `agent_runtime` 能力；`contract` 必须是已知版本；`command`、`artifacts`、`endpoint` 恰好提供一个。新安装拒绝顶层 `type`/`runtime`。
2. **解析产物。** 以 Bridge 的 `<os>-<arch>` 为键，没有匹配时失败，不用客户端平台替代。产物需要 HTTPS、匹配的 SHA-256、非空，大小不超过 128 MiB。Bridge 流式下载至临时文件，校验通过后才发布为主机可执行文件。
3. **提交安装记录。** 安装记录及连接配置存入 Bridge 设置的 `agent_runtime_plugins`；插件策略覆盖单独存入 `agent_runtime_policy_overrides`，未覆盖时用 `agent_runtime_policy`。下载文件存入设置文件同级 `agent-runtime-plugins/<id>/<sha256>/agent`（Windows 为 `agent.exe`）。产物先落盘，设置后保存。
4. **更新与卸载。** 更新使用同 ID 覆盖，不做语义版本排序；已安装且停用的条目保持停用。由安装记录保存的 ACP 配置在 stdio→stdio 时保留；HTTP→HTTP 仅端点字符串不变时保留。卸载不清理下载文件、策略覆盖、外部 CLI 或会话；没有自动回滚或自动清理旧文件的契约。

`command` 由 Bridge 主机解析，参数作为独立参数传入，不是 shell 命令行。安装官方 Adapter 插件不会自动安装 `codex`、`claude` 或 `opencode` CLI；这些命令和适配器由插件产物或用户环境提供。Pi 是例外：官方 Pi CLI 随 Bridge 归档内置在 `vendor/pi`，Pi 适配器优先使用 `OMNI_PI_BIN`，其次使用内置二进制，最后才查找 `PATH` 中的 `pi`。登记外部命令也不会替用户安装该命令。

## 5. 会话绑定与执行

| 选择 | 新建会话请求的关键字段 | 运行时解析 |
| --- | --- | --- |
| 官方 Codex、Claude Code、OpenCode、Pi | `agent: codex`、`claude_code`、`opencode` 或 `pi`；`provider_id` 仍可指模型供应商 | 解析为该官方 ID 的 Adapter 插件；没有对应插件时明确报不可用，不回退到其他 Agent |
| 社区 Adapter 插件 | 真实 `agent` 类型，加 `runtime_plugin_id: <id>`；模型供应商仍独立 | 读取会话保存的 ID，检查启用及 `omni-agent-adapter/1` 契约，构造该插件的启动命令或端点 |
| ACP 插件 | `agent: acp`、`provider_id: plugin:<id>`；不传 `runtime_plugin_id` | 解析为具体 ACP 连接，stdio 启动进程，HTTP 发往配置的服务 |

创建接口为 `POST /v2/sessions`。会话 ID 由 `client_session_id` 指定；已有 ID 与项目、Agent 类型或运行时插件绑定冲突时拒绝，不把已创建会话改绑。ACP 的显式插件路由使用 `provider_id`，不是原生 `runtime_plugin_id`。插件提供的 ACP 连接以低优先级合并到现有 ACP 连接候选中；显式选择不依赖 `AUTO` 路由。

新回合会重新检查绑定是否可用，不会在绑定失效时换成其他插件。旧格式安装记录只在兼容路径中继续使用原 Agent provider；新格式插件缺少适配器时直接报错，不落到内置兜底。

### 5.1 Adapter 传输与会话

stdio 适配器由 `command` 或 `artifacts` 启动，一行一条 JSON-RPC 消息；stdout 只写协议消息，日志写 stderr。HTTP 适配器以 `endpoint` 为基地址：

- `POST {endpoint}/rpc` 发送 JSON-RPC 请求并接收对应结果。
- `GET {endpoint}/events?session_id=...` 订阅 SSE，每条事件带递增 `id`；断线用 `Last-Event-ID` 续传。
- 审批、取消和 `turn/ack` 仍走 `/rpc`；Bearer 令牌来自 Bridge 保存的插件配置。

新会话调用 `session/new`，已有 Agent 引用时先调用 `session/load`。`resumable: false` 时直接报告原因，不假装恢复。`turn/start` 带 `client_turn_id`，立即返回 `turn_id`；事件异步推送，Bridge 以 `turn/completed` 作为唯一终止事件。回合运行中收到的审批请求原样映射到 Bridge 审批 UI；取消时先结掉待审批请求，再等待或补发终止事件。

### 5.2 ACP 原生执行

ACP 条目使用同一份 manifest，但 `contract` 为 `acp/1`，由 Bridge 直接实现客户端。stdio 先初始化 ACP，再 `session/new`；有保存的引用时尝试 `session/load`，失败后明确报告并清理该引用，不换 Agent。HTTP ACP 沿用现有连接配置。

ACP 的 `session/set_model`、模式切换和 `available_commands_update` 分别映射到会话配置、模式更新和命令更新。`fs/read_text_file`、`fs/write_text_file`、终端和权限请求由 Bridge 作为客户端处理；写入和起终端按审批策略走，读文件默认限制在项目目录内。ACP 没有 fork、reasoning delta、diff、Goal、后台任务和定时任务；这些入口不会显示。

### 5.3 探测

- Adapter 探测启动独立 stdio 进程或连接 HTTP 服务，依次执行 `initialize`、`health`、`session/new`、`turn/start`，等待 `turn/completed`。它不接触项目会话或生产审批；若适配器在探测回合请求审批，优先选择明确的取消／拒绝选项，否则选择最低风险且范围最小的选项。
- ACP 探测执行 ACP 握手和测试提示，复用现有 ACP 诊断结果；stdio 探测会启动独立进程。
- 探测通过只证明握手和测试回合可用，不替代在目标项目执行真实回合，也不是下载摘要或来源审核。

## 6. 进程、生命周期与失败处理

默认策略是 `session`、空闲超时 `600` 秒、结束等待 `5` 秒、运行额度 `2`。字段约束分别为 `turn | session`、`1–86400` 秒、`0–300` 秒、`1–64`。单条覆盖优先于 Bridge 默认策略。

- Bridge 在执行路径上先取得运行槽位，满额时等待，退出释放槽位；等待中的回合可以被取消。Adapter 按插件 ID 计数，ACP 仍按通用 `acp` 键计数。
- 执行期间的活动重置空闲计时，等待交互与主动处理阶段不按空闲终止。正常收尾有结束等待期；超时后终止本地进程。对 HTTP，这些限制约束 Bridge 执行，不是对远端进程的管理。
- 当前实现保存并回显 `turn` / `session`，但回合执行路径没有据此保证常驻同一子进程。恢复依赖 Agent 的会话引用，而不是进程复用。
- 配额用于相应的执行路径，不是对 Bridge 上所有 Agent 进程的全局 CPU／内存限制。探测、诊断或原生扩展管理不是同一条回合启动路径。

任何回合都必须在有限时间内得到终态。进程崩溃、传输断开、心跳丢失或终止事件超时，由 Bridge 补 `turn/completed {status:"interrupted"}` 并保留已产生内容；不能让会话永久停在执行中。

| 情况 | Bridge 行为 |
| --- | --- |
| 命令不存在、无执行权限、架构或动态库不匹配 | 启动失败，记录阶段、实际命令和 stderr 尾部；标记不可用，不无限重启 |
| `initialize` 超时、契约版本不符或能力非法 | 拒绝进入就绪，不复用旧进程；返回具体版本和缺失能力 |
| HTTP 401／403／429／5xx、TLS 或网络失败 | 401／403 转登录或权限错误；429 遵循 `Retry-After`；网络和 5xx 有上限退避 |
| stdout 出现非 JSON 帧 | 丢弃该帧并记录诊断，不中断整条连接 |
| 事件重复或终止事件超时 | 重复丢弃；无法补齐时标记中断，不猜测缺失内容 |
| `turn/start` 响应丢失后重试 | 同 `client_turn_id` 返回同一 `turn_id`；同 key 不同输入拒绝，不能开第二个回合 |
| `turn/cancel` 与完成竞争、重复取消 | 幂等返回当前终态，先到者为准 |
| 审批到期、客户端全部离线或响应迟到 | 到期后 `expired`；迟到响应丢弃，绝不自动允许 |
| 磁盘满、无写权限或资源耗尽 | 保留旧安装和旧版本，删除临时文件，不做部分发布 |
| 回合运行中停用或卸载 | 停用只阻止新回合；卸载等待回合结束或用户取消，期间不换二进制、不删文件 |

适配器链路和客户端链路分开流控：适配器用 `turn/ack` 窗口、事件大小上限和 blob 约束；Bridge 到客户端按会话交互协议的 SSE 游标、心跳和回放规则处理，不能因节流丢 `turn/completed`、审批或 item 生命周期。HTTP 事件流用 `Last-Event-ID` 续订，保留窗口不足时必须报告缺口。

## 7. 信任边界与排查

- 只对可信来源安装和测试。摘要验证的是下载内容与 manifest 一致，不是签名、发布者审核或进程隔离。stdio 适配器会在 Bridge 主机权限下运行；HTTP 会把回合请求发送给配置的服务。
- 插件令牌由 Bridge 保存；API 只返回 `has_token`。省略 `auth_token` 保留旧值，空字符串清除。stdio 通过 `OMNI_AGENT_TOKEN` 传给适配器，HTTP 使用 Bearer 认证。令牌不能放在 manifest、命令参数或服务 URL 里。
- 排查顺序：先确认目标 Bridge 和安装记录，再查主机命令／产物或端点，再看探测，最后在目标项目发送消息并核对回合。更新后若能运行但不能续接，优先核对 Agent 会话引用与新版本的存档兼容性；不要换一个同名 ID 当作修复。

## 8. 回归覆盖

| 层级 | 应观察的结果 |
| --- | --- |
| 安装与授权 | 未授权请求不能写入；新安装拒绝 `type`/`runtime`；保留 ID 与官方适配器不匹配时拒绝；不匹配的平台或摘要不替换原有安装。 |
| Adapter | 注册的测试适配器能完成探测、首轮、重启后续接和停用；旧 schema 安装被拒绝；缺少命令或端点时明确不可用。 |
| ACP | 固定条目能保存默认模型和令牌状态，响应无令牌明文；stdio 能完成探测、首轮和重新启动后的续接；HTTP 单独验证真实回合。 |
| 会话路由 | 官方 ID 与新格式插件走 Adapter；社区 Adapter 与 ACP 条目用各自的绑定字段；更新同 ID 不改绑定；停用后新回合报不可用，不回退到其他 Agent。 |
| 资源管理 | 槽位满时等待、释放后继续；空闲超时与活跃／等待交互区分；不把策略保存成功当作进程复用或独立配额已生效。 |
| 协议与超时 | 非 JSON 帧被丢弃并产生诊断；重复序号不重复显示；进程存活但无终止事件时超时标中断，不永久显示执行中。 |
| 失败与资源 | 下载中断或磁盘满不替换旧版本并清理临时文件；同 `client_turn_id` 重试只产生一个回合；审批到期后迟到响应不生效。 |

## 9. 本地开发与内置 Pi

Bridge 先从自身可执行文件同目录解析适配器，再查 `vendor/agent-adapters`、`OMNI_AGENT_ADAPTER_DIR`，最后才查 `PATH`。本地联调时把三个适配器和 Codex 适配器构建到同一个 `target` 目录即可：

```bash
cargo build --manifest-path crates/omni-agent-adapters/Cargo.toml --target-dir target
cargo build --manifest-path crates/omni-codex-adapter/Cargo.toml --target-dir target
```

Pi 适配器按 `OMNI_PI_BIN` → 适配器同目录 `vendor/pi/pi` → `PATH` 的顺序查找官方 Pi CLI。发布归档会把官方 Pi CLI 的完整目录放在 `vendor/pi`；本地没有内置目录时，可以临时链接系统安装的 Pi：

```bash
mkdir -p target/debug/vendor/pi
ln -sf "$(command -v pi)" target/debug/vendor/pi/pi
```

Pi 会话默认写入 `~/.omni-code/pi-sessions/<native-id>.jsonl`，可用 `OMNI_PI_SESSION_DIR` 覆盖。Bridge 读取 Pi 归档时同时兼容旧的 Bridge 本地 `pi-sessions` 目录，用于外部 Pi CLI 与 Bridge 共享同一个 transcript。
