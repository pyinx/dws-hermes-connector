# dws-hermes-connector

基于 [dws CLI](https://github.com/DingTalk-Real-AI/dingtalk-workspace-cli) 的 Hermes 钉钉平台适配器。**以用户本人身份收发钉钉消息**（不使用机器人），支持多 Profile 隔离部署。

---

## 目录

- [与 webhook 版 connector 的对比](#与-webhook-版-connector-的对比)
- [工作原理](#工作原理)
- [前置条件](#前置条件)
- [安装与配置](#安装与配置)
  - [Step 1: 安装 dws CLI](#step-1-安装-dws-cli)
  - [Step 2: 部署 connector](#step-2-部署-connector)
  - [Step 3: 配置 Hermes](#step-3-配置-hermes)
  - [Step 4: 为每个 Profile 完成 dws 认证](#step-4-为每个-profile-完成-dws-认证)
  - [Step 5: 启动 Hermes gateway](#step-5-启动-hermes-gateway)
  - [Step 6: 验证](#step-6-验证)
- [多 Profile 隔离](#多-profile-隔离)
- [配置参考](#配置参考)
- [Hermes 工具](#hermes-工具)
- [能力实现详情](#能力实现详情)
- [故障排查](#故障排查)
- [开发](#开发)

---

## 与 webhook 版 connector 的对比

本项目（dws-hermes-connector）与原有的 [dingtalk-hermes-connector](https://github.com/DingTalk-Real-AI/dingtalk-hermes-connector)（基于机器人+Stream/Webhook）的核心差异：

| 维度 | dws-hermes-connector（本项目） | dingtalk-hermes-connector（webhook 版） |
|------|-------------------------------|---------------------------------------|
| **消息身份** | 用户本人（dws OAuth） | 机器人（clientId/clientSecret） |
| **接入方式** | 轮询 dws CLI | Stream SDK（WebSocket 长连接） |
| **前置配置** | dws CLI + 扫码认证 | 开发者后台创建应用 + clientId/Secret |
| **消息实时性** | 3 秒轮询延迟（可调） | 实时推送（<100ms） |
| **需要管理员权限** | 不需要（用户自己认证即可） | 需要（创建企业应用需要审批） |
| **多 Profile** | 原生支持（每个 Profile 独立 dws 身份） | 需为每个 Profile 创建独立机器人 |
| **消息搜索** | 支持（`dingtalk_search` 工具） | 不支持 |
| **消息转发** | 支持（`dingtalk_forward` / `dingtalk_combine_forward`） | 不支持 |
| **接收文本/Markdown** | 支持 | 支持 |
| **接收图片/文件/语音/视频** | 支持（下载到本地） | 支持（下载到本地） |
| **发送文本/Markdown** | 支持 | 支持 |
| **发送图片消息** | 不支持（MVP） | 支持（通过 Robot OpenAPI） |
| **发送语音消息** | 不支持 | 支持 |
| **发送视频消息** | 不支持 | 支持 |
| **发送文件消息** | 不支持（MVP） | 支持 |
| **引用回复** | 支持 | 支持 |
| **@群成员** | 支持 | 支持 |
| **AI 卡片（流式）** | 不支持 | 支持 |
| **多轮对话上下文** | 支持（Hermes session） | 支持（Hermes session） |
| **@机器人触发 / 白名单** | 支持 | 支持 |

### 选型建议

- **选 dws-hermes-connector**：不想创建机器人应用、需要消息搜索/转发能力、需要多 Profile 各自独立身份
- **选 dingtalk-hermes-connector**：需要实时推送（零延迟）、需要发送图片/语音/视频/文件原生消息、需要 AI 卡片流式回复

---

## 工作原理

```
                    ┌──────────────────────┐
                    │    钉钉服务端         │
                    └──────────┬───────────┘
                               │
                          消息产生
                               │
                    ┌──────────▼───────────┐
                    │     dws CLI           │
                    │  (用户 OAuth 身份)     │
                    └──────────┬───────────┘
                               │
                     ┌─────────▼──────────┐
                     │  DwsDingtalkAdapter │
                     │  (每 3 秒轮询)       │
                     │                     │
                     │  1. 拉未读会话列表   │
                     │  2. 拉每个会话新消息 │
                     │  3. 去重+过滤       │
                     │  4. 下载媒体文件     │
                     │  5. 构建 MessageEvent│
                     └─────────┬──────────┘
                               │
                     ┌─────────▼──────────┐
                     │   Hermes gateway    │
                     │  (session 管理)     │
                     │  (Agent 处理)       │
                     └─────────┬──────────┘
                               │
                     ┌─────────▼──────────┐
                     │  send() / reply()   │
                     │  → dws CLI 发送     │
                     └────────────────────┘
```

**核心流程**：

1. 每 3 秒（可配置）调用 `dws chat message list-unread-conversations` 发现活跃会话
2. 对每个会话拉取 watermark 之后的新消息（`list` 群聊 / `list-direct` 单聊）
3. 去重（openMessageId）、过滤自己发的消息、白名单检查
4. 解析消息内容、下载媒体文件到本地缓存
5. 构建 `MessageEvent` 交给 Hermes gateway 处理
6. Hermes 生成回复后调用 `send()` / `send_reply()` → dws CLI 发送

**Profile 隔离**：每个 dws 子进程通过独立的 `DWS_CONFIG_DIR` / `DWS_KEYCHAIN_DIR` 环境变量获得完全隔离的配置和 token，Python 进程的全局环境不被修改。

---

## 前置条件

1. **Python 3.10+**（Hermes 要求）
2. **dws CLI** 已安装：`dws --version`
3. **Hermes gateway** 已部署

---

## 安装与配置

### Step 1: 安装 dws CLI

```bash
# macOS
brew install dws

# 或 npm 全局安装
npm install -g @anthropic-ai/dws

# 验证安装
dws --version
```

### Step 2: 部署 connector

```bash
# 方式 A: 直接复制到 Hermes 的 adapter 目录
cp gateway/platforms/dws_dingtalk.py /path/to/hermes/gateway/platforms/

# 方式 B: 如果使用 git 管理 Hermes，可以作为 submodule 或符号链接
ln -s $(pwd)/gateway/platforms/dws_dingtalk.py /path/to/hermes/gateway/platforms/dws_dingtalk.py

# 安装 Hermes 插件（提供搜索/转发/合并转发工具）
mkdir -p ~/.hermes/plugins/dws-dingtalk-tools
cp -r hermes_plugin/* ~/.hermes/plugins/dws-dingtalk-tools/
```

### Step 3: 配置 Hermes

编辑 Hermes 的 `config.yaml`，添加 dingtalk 平台配置：

```yaml
platforms:
  dingtalk:
    enabled: true
    extra:
      dws_bin: "dws"                    # dws CLI 路径
      data_dir: "~/.hermes/dws_data"    # Profile 隔离数据根目录
      poll_interval: 3.0                # 轮询间隔（秒）
      poll_lookback_seconds: 300        # 冷启动回溯时间（秒）
      max_messages_per_poll: 100        # 单次轮询最大消息数
      require_mention: false            # 群聊是否需要 @ 才触发
      mention_patterns: []              # 额外触发关键词
      allowed_users: []                 # 允许触发的用户白名单（userId）
      search_default_limit: 20          # 消息搜索默认返回条数
```

> **注意**：本 connector 不使用 `client_id` / `client_secret`。如果 Hermes 的 config.py 自动检测 dingtalk 平台时需要这些字段，需要设置 `enabled: true` 显式启用以绕过自动检测。

### Step 4: 为每个 Profile 完成 dws 认证

每个 Hermes Profile 需要独立的 dws 身份认证。首次使用需要手动完成一次扫码认证：

```bash
# 为 Profile "alice" 认证
mkdir -p ~/.hermes/dws_data/alice/.dws
mkdir -p ~/.hermes/dws_data/alice/.keychain

DWS_CONFIG_DIR=~/.hermes/dws_data/alice/.dws \
DWS_KEYCHAIN_DIR=~/.hermes/dws_data/alice/.keychain \
DWS_DISABLE_KEYCHAIN=1 \
dws auth login

# 验证认证状态
DWS_CONFIG_DIR=~/.hermes/dws_data/alice/.dws \
DWS_DISABLE_KEYCHAIN=1 \
dws auth status

# 为其他 Profile 重复以上步骤
# Profile "bob"
mkdir -p ~/.hermes/dws_data/bob/.dws
mkdir -p ~/.hermes/dws_data/bob/.keychain

DWS_CONFIG_DIR=~/.hermes/dws_data/bob/.dws \
DWS_KEYCHAIN_DIR=~/.hermes/dws_data/bob/.keychain \
DWS_DISABLE_KEYCHAIN=1 \
dws auth login
```

认证完成后，dws 的 token 会持久化到对应 Profile 的 `.dws/` 目录下，后续启动 connector 时自动复用。

### Step 5: 启动 Hermes gateway

```bash
# 单 Profile 启动
hermes gateway start

# 多 Profile 启动（每个 Profile 使用自己的配置）
hermes gateway start --profile alice
hermes gateway start --profile bob
```

### Step 6: 验证

1. **检查连接状态**：
   ```bash
   hermes gateway status
   # 应显示 dingtalk 平台状态为 "connected"
   ```

2. **发送测试消息**：
   - 在钉钉中给当前用户发一条私聊消息
   - 或在群聊中 @ 当前用户
   - 观察 Hermes 日志，应看到消息接收和 Agent 处理

3. **验证多轮对话**：
   - 发送追问消息，确认上下文保持
   - 发送 `/new` 重置会话

4. **验证搜索工具**：
   - 让 Hermes 调用 `dingtalk_search` 工具搜索关键词
   - 确认返回结果正常

---

## 多 Profile 隔离

### 隔离机制

Hermes 支持多 Profile 部署（每个 Profile 是一个独立的 Agent 实例）。本 connector 通过 **子进程级环境变量** 为每个 Profile 提供完全隔离的 dws 环境：

| 环境变量 | 用途 | 作用域 |
|---------|------|--------|
| `DWS_CONFIG_DIR` | dws 配置目录（profiles.json, token.json 等） | 仅传递给 dws 子进程 |
| `DWS_KEYCHAIN_DIR` | dws keychain 目录（加密 token 文件） | 仅传递给 dws 子进程 |
| `DWS_DISABLE_KEYCHAIN=1` | 禁用 macOS Keychain，使用文件模式 | 仅传递给 dws 子进程 |

**关键**：Python 进程的全局 `os.environ` 不会被修改。每个 dws 子进程通过 `asyncio.create_subprocess_exec(env=...)` 获得独立的 env 副本，Profile 之间无交叉。

### 目录结构

```
~/.hermes/dws_data/
├── alice/                          # Profile "alice" 的隔离空间
│   ├── .dws/                       # DWS_CONFIG_DIR
│   │   ├── profiles.json           # dws 多 profile 注册表
│   │   ├── token.json              # token 标记文件
│   │   ├── app.json                # 应用凭据
│   │   └── ...
│   ├── .keychain/                  # DWS_KEYCHAIN_DIR
│   │   └── dws-cli/
│   │       └── *.enc               # 加密 token 文件
│   ├── dws_connector_state.json    # 轮询状态（watermark）
│   └── media_cache/                # 下载的媒体文件缓存
└── bob/                            # Profile "bob" 的隔离空间
    ├── .dws/
    ├── .keychain/
    ├── dws_connector_state.json
    └── media_cache/
```

### 安全性说明

使用 `DWS_DISABLE_KEYCHAIN=1` 意味着 token 加密密钥（DEK）存储在文件中而非 macOS Keychain。对于 Agent 场景这是可接受的权衡——完全隔离比系统级安全存储更重要。不建议在此模式下存放高权限账号。

---

## 配置参考

完整配置见 `config.example.yaml`。

| 参数 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `dws_bin` | string | `"dws"` | dws CLI 可执行文件路径 |
| `data_dir` | string | `"~/.hermes/dws_data"` | Profile 隔离数据根目录 |
| `profile_name` | string | `"default"` | 当前 Profile 名称（通常由 Hermes gateway 自动注入） |
| `poll_interval` | float | `3.0` | 轮询间隔（秒），消息延迟最坏 = poll_interval |
| `poll_lookback_seconds` | int | `300` | 冷启动回溯时间（秒），首次启动从此时间点开始拉取 |
| `max_messages_per_poll` | int | `100` | 单次轮询每个会话最多拉取的消息数 |
| `require_mention` | bool | `false` | 群聊是否需要 @ 当前用户才触发响应 |
| `mention_patterns` | list | `[]` | 额外的触发关键词（大小写不敏感），如 `["@hermes", "@助手"]` |
| `allowed_users` | list | `[]` | 允许触发的用户白名单（userId 列表），为空表示允许所有 |
| `search_default_limit` | int | `20` | `dingtalk_search` 工具的默认返回条数 |

---

## Hermes 工具

安装 `hermes_plugin/` 后，Hermes Agent 可以使用以下工具（LLM 可调用）：

### dingtalk_search

多维度搜索钉钉消息。

**参数**：

| 参数 | 类型 | 必填 | 说明 |
|------|------|------|------|
| `query` | string | 否 | 搜索关键词 |
| `user` | string | 否 | 发送者 userId（逗号分隔支持多个） |
| `users` | string | 否 | 发送者 userId 列表 |
| `sender_ids` | string | 否 | 发送者 openDingTalkId 列表 |
| `at_me` | bool | 否 | 只搜索 @ 我的消息 |
| `at_ids` | string | 否 | @ 指定人的 openDingTalkId 列表 |
| `conversation_ids` | string | 否 | 限定搜索的会话 ID 列表 |
| `start` | string | 否 | 开始时间（ISO-8601，如 `2026-07-01T00:00:00+08:00`） |
| `end` | string | 否 | 结束时间（ISO-8601） |
| `limit` | int | 否 | 返回条数（默认 20） |
| `cursor` | string | 否 | 分页游标（默认 `"0"`） |

**示例**：

```json
{
  "query": "周报",
  "start": "2026-07-01T00:00:00+08:00",
  "end": "2026-07-07T23:59:59+08:00",
  "at_me": true,
  "limit": 20
}
```

### dingtalk_forward

转发单条消息到目标会话。源/目标均支持单聊和群聊。

**参数**：

| 参数 | 类型 | 必填 | 说明 |
|------|------|------|------|
| `src_conversation_id` | string | 是 | 源会话 openConversationId |
| `msg_id` | string | 是 | 消息 openMessageId |
| `dest_conversation_id` | string | 是 | 目标会话 openConversationId |

### dingtalk_combine_forward

合并转发多条消息为一条转发消息。

**参数**：

| 参数 | 类型 | 必填 | 说明 |
|------|------|------|------|
| `src_conversation_id` | string | 是 | 源会话 openConversationId |
| `msg_ids` | list[string] | 是 | 消息 openMessageId 列表 |
| `dest_conversation_id` | string | 是 | 目标会话 openConversationId |

---

## 能力实现详情

### 已实现（MVP）

| 能力 | 实现方式 | dws 命令 |
|------|---------|---------|
| 接收文本/Markdown | 解析消息 JSON content | `chat message list` / `list-direct` |
| 接收图片消息 | 下载 mediaId 到本地 | `chat message download-media` |
| 接收文件/语音/视频 | 下载 mediaId 到本地 | `chat message download-media` |
| 发送文本/Markdown | 用户身份发送 | `chat message send` |
| 引用回复 | 以当前用户身份引用回复 | `chat message reply` |
| @群成员 | 群聊时 @ 指定人 | `chat message send --at-open-dingtalk-ids` |
| @所有人 | 群聊时 @ 所有人 | `chat message send --at-all` |
| 消息去重 | LRU cache（2000 条，600s TTL） | 内存 |
| 过滤自己消息 | 比对 senderId 与 self_user_id | `contact user get-self` |
| 群聊/单聊区分 | conversationType 判断 | `list-unread-conversations` |
| 消息搜索 | 多维度搜索 | `chat message search-advanced` |
| 消息转发 | 单条转发 | `chat message forward` |
| 合并转发 | 多条合并转发 | `chat message combine-forward` |
| Profile 隔离 | 子进程级 env 隔离 | `DWS_CONFIG_DIR` / `DWS_KEYCHAIN_DIR` |
| 白名单 | userId 过滤 | 配置 |
| @ 触发 | atUsers 字段 + 关键词匹配 | 配置 |

### 未实现（MVP 不包含）

| 能力 | 原因 | 未来可扩展 |
|------|------|-----------|
| 发送原生图片消息 | dws 没有直接的"上传图片获取 mediaId"命令 | 可通过 `dt_media_upload` + `scripts/extract_media_id.py` 实现 |
| 发送语音消息 | dws 无对应简单命令 | 需走钉盘上传流程 |
| 发送视频消息 | dws 无对应简单命令 | 需走钉盘上传流程 |
| 发送文件消息 | 钉盘上传 3 步流程（upload → info → send） | 可实现但复杂度高 |
| 富文本消息解析 | dws 返回格式需验证 | 可降级为纯文本 |
| AI 卡片（流式） | 需要 card 模板和 API | 后续可扩展 |
| 表情回应 | 优先级较低 | `chat message add-emoji` |

---

## 故障排查

### 常见问题

**Q: 启动时报 `DWS_NOT_FOUND`**

A: dws CLI 未安装或不在 PATH 中。检查 `which dws`，或在配置中指定完整路径：
```yaml
extra:
  dws_bin: "/usr/local/bin/dws"
```

**Q: 启动时报 `DWS_AUTH_CHECK_FAILED` 或认证失败**

A: 该 Profile 尚未完成 dws 认证。重新执行认证步骤：
```bash
DWS_CONFIG_DIR=~/.hermes/dws_data/<profile_name>/.dws \
DWS_KEYCHAIN_DIR=~/.hermes/dws_data/<profile_name>/.keychain \
DWS_DISABLE_KEYCHAIN=1 \
dws auth login
```

**Q: 消息延迟很高或收不到消息**

A: 检查轮询间隔配置：
- `poll_interval` 默认 3 秒，最大延迟 = poll_interval
- `poll_lookback_seconds` 冷启动回溯时间，确保覆盖了停机期间的消息
- 检查 dws 命令是否正常返回：`dws chat message list-unread-conversations --count 5 --format json`

**Q: 自己发的消息也触发了 Agent 回复**

A: 这是不正常的。检查：
- `dws contact user get-self --format json` 能否正确返回 userId
- connector 日志中 `self_user_id` 是否正确设置
- 消息发送者 ID 是否与 self_user_id 一致

**Q: 多 Profile 之间消息串了**

A: 检查每个 Profile 的 `data_dir` 和 `profile_name` 是否正确配置，确保各自的 `.dws/` 目录独立。

**Q: 搜索/转发工具不可用**

A: 确认 Hermes 插件已正确安装：
```bash
ls ~/.hermes/plugins/dws-dingtalk-tools/
# 应包含 plugin.yaml, __init__.py, handlers.py
```

---

## 开发

```bash
# 运行单元测试（38 个测试）
cd dws-hermes-connector
python -m pytest tests/ -v

# 代码检查
python -m py_compile gateway/platforms/dws_dingtalk.py
python -m py_compile hermes_plugin/__init__.py
python -m py_compile hermes_plugin/handlers.py
```

### 测试覆盖

- `_PollState`: 持久化、加载、损坏恢复、ID 裁剪
- `_DwsCli`: Profile 隔离 env、subprocess 调用、超时处理、各种命令构造
- `DwsDingtalkAdapter`: 初始化、消息解析、时间戳解析、@ 检测、发送/回复/搜索/转发
- `Hermes plugin`: 工具注册、错误处理、参数验证

---

## 许可

MIT
