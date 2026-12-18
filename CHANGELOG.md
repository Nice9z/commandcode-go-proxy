# 修改记录

每个版本的改动写在对应的 Release 页面：

- [v0.4.0](https://github.com/Nice9z/commandcode-go-proxy/releases/tag/v0.4.0) - 后台改两栏布局（左侧导航：概览 / 模型与计费 / 账户池 / 导入与首登指引 / 最近请求）；新增「模型与计费」分区（抓取官方 Go 套餐页，69 个模型、峰谷价、免费与 Deal 标注、套餐限额规则，每 6 小时自动同步 + 手动刷新）；新增账户池：多个 $1 账号聚合、每 5 分钟读取官方额度、按列表顺序用完一个切下一个、401/402/429 自动切换、状态机（可用/冷却/额度用完/失效/停用）与错误码说明
- [v0.3.6](https://github.com/Nice9z/commandcode-go-proxy/releases/tag/v0.3.6) - 看板改为 Apple HIG 风格（白色为主、分组表格、Segmented 时间筛选、iOS 开关、登录弹层），新增总成本 KPI 与「刷新」按钮
- [v0.3.5](https://github.com/Nice9z/commandcode-go-proxy/releases/tag/v0.3.5) - 修复流式输出被整段缓冲：ndjson_lines 用 read1() 读子进程管道，SSE 分块实时到达（之前 read(65536) 要等 64KB/EOF，客户端看着像整段吐出来）
- [v0.3.4](https://github.com/Nice9z/commandcode-go-proxy/releases/tag/v0.3.4) - 对齐上游客户端版本门槛：默认 `x-command-code-version` 1.88.5 → 1.96.2，修复 `403 upgrade_required`
- [v0.3.3](https://github.com/Nice9z/commandcode-go-proxy/releases/tag/v0.3.3) - 拆分 CLI / HTTP 在途并发上限，槽位满时排队 5 秒而不是直接 503
- [v0.3.2](https://github.com/Nice9z/commandcode-go-proxy/releases/tag/v0.3.2) - 信封对齐 CLI 1.88.5、auto 传输路由、看板通道列
- [v0.0.2](https://github.com/Nice9z/commandcode-go-proxy/releases/tag/v0.0.2) - 修面板不显示用量、支持一条命令更新、文字改直白
- [v0.0.1](https://github.com/Nice9z/commandcode-go-proxy/releases/tag/v0.0.1) - 第一个版本
