# 修改记录

每个版本的改动写在对应的 Release 页面：

- [v0.3.6](https://github.com/Nice9z/commandcode-go-proxy/releases/tag/v0.3.6) - 看板改为 Apple HIG 风格（白色为主、分组表格、Segmented 时间筛选、iOS 开关、登录弹层），新增总成本 KPI 与「刷新」按钮
- [v0.3.5](https://github.com/Nice9z/commandcode-go-proxy/releases/tag/v0.3.5) - 修复流式输出被整段缓冲：ndjson_lines 用 read1() 读子进程管道，SSE 分块实时到达（之前 read(65536) 要等 64KB/EOF，客户端看着像整段吐出来）
- [v0.3.4](https://github.com/Nice9z/commandcode-go-proxy/releases/tag/v0.3.4) - 对齐上游客户端版本门槛：默认 `x-command-code-version` 1.88.5 → 1.96.2，修复 `403 upgrade_required`
- [v0.3.3](https://github.com/Nice9z/commandcode-go-proxy/releases/tag/v0.3.3) - 拆分 CLI / HTTP 在途并发上限，槽位满时排队 5 秒而不是直接 503
- [v0.3.2](https://github.com/Nice9z/commandcode-go-proxy/releases/tag/v0.3.2) - 信封对齐 CLI 1.88.5、auto 传输路由、看板通道列
- [v0.0.2](https://github.com/Nice9z/commandcode-go-proxy/releases/tag/v0.0.2) - 修面板不显示用量、支持一条命令更新、文字改直白
- [v0.0.1](https://github.com/Nice9z/commandcode-go-proxy/releases/tag/v0.0.1) - 第一个版本
