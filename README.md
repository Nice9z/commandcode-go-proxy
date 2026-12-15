# commandcode-go-proxy

[![Release](https://img.shields.io/github/v/release/Nice9z/commandcode-go-proxy)](https://github.com/Nice9z/commandcode-go-proxy/releases)
[![Python](https://img.shields.io/badge/Python-3.8+-blue)](https://www.python.org/)
[![API](https://img.shields.io/badge/API-OpenAI_Compatible-purple)](#快速开始)
[![Dashboard](https://img.shields.io/badge/Dashboard-中文看板-teal)](#快速开始)
[![License](https://img.shields.io/badge/License-MIT-green)](LICENSE)
[![Vibe Coding](https://img.shields.io/badge/Vibe_Coding-100%25-ff69b4)](#)

本项目将 [Command Code](https://commandcode.ai) Go 订阅（$1/月）的额度转换为 OpenAI 兼容的 API 端点（`/v1/chat/completions`），并提供中文用量看板。

Go 订阅官方未提供 API，本项目通过分析 CLI 与服务端的通信协议实现该功能。支持 Go 计划内的 45 个模型（GLM-5.3 Flash、DeepSeek V4.1、Kimi K3、Qwen 3.8 Max 等），可在 Cursor、Aider 及任意 OpenAI SDK 中直接使用。

主要功能：

- 支持 OpenAI 格式的流式与非流式请求、工具调用、多轮对话
- 提供用量看板：请求数、成功率、token 分布、缓存命中率、平均延迟，支持按日期范围筛选
- 支持通过 systemd 部署，服务异常退出时自动重启
- 支持多设备通过 HTTPS 访问

> ⚠️ **上游已上线代理检测**：往该接口发送非 CLI 形状的请求会返回 `400 Proxy use detected`，官方报错文案明确写明"继续代理订阅违反 TOS，将导致账号封禁"。`cli` 传输能消除指纹和信封层面的差异，但请求频率、并发、调用模式仍在服务端可见——封号风险无法归零，使用前请自行评估。
>
> ⚠️ **免责声明**：非官方逆向工程产物，与 Command Code / Langbase 无关联。使用逆向协议可能违反其服务条款，账号风险自行承担，仅供学习研究与个人合法订阅使用。禁止转售或多用户共用。
>
> **本项目为 100% Vibe Coding 产物**：由人类提出需求和验收标准，全部代码由 AI 编写完成，未手工修改任何一行。

## 工作原理

Go 套餐没有官方 API（`/provider/v1/*` 返回 `upgrade_required`），但官方 CLI 每轮都调用 `POST https://api.commandcode.ai/alpha/generate`，该端点不限套餐。本代理把 OpenAI 格式请求翻译成该端点的信封格式（Vercel AI SDK `ModelMessage[]` + schema 严格的 `config`），把 NDJSON 响应流转回 OpenAI SSE/JSON。

```
OpenAI 客户端 ──POST /v1/chat/completions──▶ 本代理 ──翻译信封──▶ api.commandcode.ai/alpha/generate
   ◀──OpenAI SSE/JSON──  NDJSON→OpenAI 转换  ◀──NDJSON 流──
```

## 快速开始

前置：登录 [commandcode.ai](https://commandcode.ai) 后台，在设置里找到 API 密钥（API Keys）页面，创建一个新的 API 密钥（`user_` 开头），复制好。

---

### 方式一：VPS 一键部署（推荐）

适合：把服务部署在 VPS 上，24 小时在线，任何设备都能连。

SSH 登录 VPS（Ubuntu/Debian），执行以下命令：

```bash
curl -fsSL https://raw.githubusercontent.com/Nice9z/commandcode-go-proxy/main/deploy.sh | bash
```

首次安装时，脚本会依次让你输入 4 样东西：

| 提示 | 怎么填 |
|---|---|
| API 密钥 | 粘贴你刚复制的 `user_` 密钥 |
| 网关密码 | 直接回车（自动生成强随机密码） |
| 端口 | 直接回车（用 18787） |
| 默认模型 | 直接回车（用 GLM-5.3 Flash） |

已有配置时重跑（升级版本）：四项都直接回车即保留原值；想改哪项就输入新值，网关密码输入 `1` 可重新生成。

脚本随后自动完成：注册系统服务、设置开机自启、配置服务异常退出时自动重启，并发送一条测试请求验证服务是否正常。完成后屏幕上会显示你的接口地址、面板地址和网关密码。

常用管理命令：

```bash
journalctl -u cc-go-proxy -f      # 看实时日志
systemctl restart cc-go-proxy     # 重启服务
systemctl status cc-go-proxy      # 查看运行状态（VPS 重启后先看这个）
nano /etc/cc-go-proxy.env         # 改 API 密钥或网关密码，改完重启
```

VPS 重启后服务会自动启动。如果没起来，执行 `systemctl status cc-go-proxy` 看原因，再 `systemctl restart cc-go-proxy` 手动拉起。

版本有更新时，重新跑一遍上面那条安装命令就会自动换新（配置都在）。面板底部会显示当前版本号，有新版本时会提示你。

---

### 方式二：在本机直接运行（Windows / macOS / Linux）

适合：自己电脑上临时用，不买 VPS。

1. 下载仓库里的 [proxy.py](https://raw.githubusercontent.com/Nice9z/commandcode-go-proxy/main/proxy.py)
2. 在 proxy.py 所在目录打开终端，运行：

Windows（cmd）：

```bat
set CMD_CODE_TOKEN=user_你的API密钥
python proxy.py
```

macOS / Linux：

```bash
CMD_CODE_TOKEN=user_你的API密钥 python3 proxy.py
```

3. 浏览器打开 `http://127.0.0.1:18787/dashboard` 看面板。接口地址是 `http://127.0.0.1:18787/v1`。

注意：本机运行关掉终端服务就停了。要长期挂着请用方式一。

---

### 客户端怎么接（两种方式都一样）

任何支持自定义 OpenAI 接口的工具（Cursor、Aider、Continue 等）：

| 设置项 | 填什么 |
|---|---|
| Base URL / 接口地址 | 直连：`http://你的IP:18787/v1`（本机 `http://127.0.0.1:18787/v1`）；套 nginx 反代后用 `https://你的域名/v1` |
| API Key | 部署时生成的网关密码（本机直跑没设网关密码就随便填） |
| 模型 | 不填默认 GLM-5.3 Flash；要换就填模型名，如 `moonshotai/Kimi-K3`（常见简写会自动纠正为完整名称） |

---

## 环境变量

| 变量 | 默认 | 说明 |
|---|---|---|
| `CMD_CODE_TOKEN` | 空 | 上游 API 密钥（`user_*`，服务端保密；不设则要求客户端 Bearer 直传） |
| `CMD_CODE_DEFAULT_MODEL` | `z-ai/glm-5.3-flash` | 客户端未指定模型时使用（Go 计划主力：1M 上下文 / $0.15/$0.50） |
| `CMD_CODE_KEY` | 空 | 网关 key，客户端须以 `Bearer` 或 `?key=` 传入；**公网部署必设** |
| `CMD_CODE_HOST` / `CMD_CODE_PORT` | `127.0.0.1` / `18787` | 监听地址/端口 |
| `CMD_CODE_VERSION` | `1.96.2` | `x-command-code-version`（2026-12 起上游要求 ≥1.96.0，默认已对齐；钉在实测通过的版本上，勿盲目跟 npm 最新） |
| `CMD_CODE_PROJECT_SLUG` | `cc-proxy` | `x-project-slug` 头 |
| `CMD_CODE_DB` | 脚本旁 `cc_proxy_usage.db` | SQLite 用量库 |
| `CMD_CODE_UPSTREAM` | `https://api.commandcode.ai` | 上游地址 |
| `CMD_CODE_UPSTREAM_RETRY_MAX` | `2` | 首字节前的透明重试次数 |
| `CMD_CODE_MAX_INFLIGHT` | `4` | 全局在途请求上限（0=不限），超限返回 503+Retry-After |

## 功能

- 三种上游传输（部署时选择）：
  - `auto`（推荐）：工具类请求走 `http`（省额度），无工具请求按 `CMD_CODE_CLI_SHARE`（默认 15%）抽一部分走真 CLI，且每天 CLI token 超过 `CMD_CODE_CLI_DAILY_TOKENS`（默认 30 万）后自动全走 http。看板"通道"列可看到每次实际走的哪条
  - `cli`（推荐）：直接驱动官方 Command Code CLI 的 headless 模式发请求。TLS 指纹、HTTP/2、headers、信封、会话生命周期全部由官方二进制产生，不伪造任何特征
  - `http`：手工构造信封 + curl 请求（旧方式，CLI 不可用时用）
  - 客户端带 `tools`（函数调用）的请求自动走 `http` 通道：官方 CLI 有自己的工具层，无法接收客户端自定义函数定义
- OpenAI 兼容：流式（SSE）/ 非流式、系统提示词、多模态图片（data URL）
- 思考内容映射为 `reasoning_content`（DeepSeek 风格）
- 中文看板：请求数、成功率、token 分布、缓存命中率、平均延迟，按模型汇总 + 最近请求明细，今天/24小时/7天/本月/上月/全部筛选，5 秒自动刷新，深浅色主题，移动端适配
- SQLite 持久化（纯标准库 `sqlite3`），重启不丢
- 上游真实 401/402/403/429 语义错误原样回传，客户端能正确处理额度/鉴权问题

## 隐私与数据安全

**上行（离开你机器的只有这些）：**
- 翻译后的聊天信封本身（提示词文本——这是服务本体，不可避免）+ 必要 headers
- 会话 ID：由**上游 key 的 SHA-256** 派生（绝不从消息内容派生），12 小时轮换 + 确定性抖动——与官方 CLI 的长会话行为一致，且无法跨桶串联对话
- 不发送：文件路径、主机名、真实设备信息、客户端 IP、客户端 headers

**本地：**
- SQLite 只存：模型名、token 数、成本、延迟、状态码、**脱敏后**的错误文本。绝不存消息正文、绝不存在任何 key
- stderr 日志全部脱敏（`user_*`/`sk-*` 掩码），请求体永不落日志
- 每次请求的临时文件用后即删；数据库文件 chmod 600（Windows 上尽力而为）
- 你的 API 密钥只存在于环境变量（或客户端直传），从不写盘

## 防封措施

- **首选 `cli` 传输**：请求由官方 CLI 本体发出，指纹、协议版本、信封形状天然一致，无需伪造
- `http` 信封按官方 CLI 1.88.5 的实时抓包结果对齐（1.96.2 仍兼容）：`system` 为带 `cache_control` 的分段数组、`threadId`、`memory: null`、`permissionMode`、`max_tokens` 默认 64000、`user-agent: cli`、`x-taste-learning: true`、`traceparent`
- `http` 传输下协议版本默认 **1.96.2**（2026-12 上游拒绝低于 1.96.0 的客户端，返回 `403 upgrade_required`；实测 1.96.2 + 现有信封在 deepseek-v4.1-flash / glm-5.3-flash 上均 200）——"自称最新版却说旧方言"比版本旧更可疑；再升级前先核对 CLI 包并实测再 bump
- 每 key 稳定会话 + `x-project-slug` 头，对齐真实 CLI 流量形态
- 当请求不包含系统提示词时发送空格占位，避免上游注入约 7.5K token 的默认提示词（避免额外消耗额度）
- 在途并发上限（默认 4）：个人 CLI 使用不会同时打几十个请求
- 首字节前的传输层闪断才透明重试（2 次、400ms 退避）；语义错误（401/402/403/429）绝不重试；已向客户端吐字后绝不重试
- 饱和时对客户端 503 + Retry-After，让 SDK 自己退避
- **仍请保持人类式使用频率**：这是个人工具，不是农场。极高并发会触发风控

## 已知限制

- 上游高峰期可能掐断连接：未吐字前自动重试已覆盖；吐字后中断会报 502
- `x-command-code-version` 过旧被上游拒绝（`403 upgrade_required`）时：升级 CLI（`npm i -g command-code@latest`），再把 `CMD_CODE_VERSION` 设为新 CLI 版本（不设则用默认值），重启服务
- Windows 下依赖 `curl.exe`（系统自带）；Linux/macOS 用系统 curl
- Cloudflare 按 TLS 指纹拦截 python-urllib（403 error 1010），故上游请求经 curl 子进程发出

## 协议来源与致谢

- [safzanpirani/pi-commandcode-provider](https://github.com/safzanpirani/pi-commandcode-provider) — wire protocol 逆向文档
- [MAXeaglet/commandcode-proxy](https://github.com/MAXeaglet/commandcode-proxy)（MIT）— 空系统占位、版本纪律、会话稳定性、重试边界等对策的参考
- [nasrulhadi/proxy-commandcode](https://github.com/nasrulhadi/proxy-commandcode) / [learningdog1/CommandCodeGo-manager](https://github.com/learningdog1/CommandCodeGo-manager) — 实现参考

## License

MIT
