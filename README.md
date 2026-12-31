# FlowScriptPackage — FlyButter 自动脚本调度插件包

与 **FlyLan（`fly.lan`）** 联动的独立 FlyButter 插件包，配合桌面端 [FlowScriptStudio](https://github.com/JIEEE-29/FlowScriptStudio) 实现：

- **零手填 IP**：直接联动读取 FlyLan 的在线电脑列表，勾选单台或多台电脑一键下发执行；
- **零占主力机 & 云服务器 CPU**：流程逻辑、OpenCV 找图与低占用 OCR 全部跑在局域网副机执行器上，被控主力机直接复用原本常驻的 `flylan-agent`（无需额外装 `FlowAgent.exe`）；
- **网页表单改参数**：给每个 `.json` 流程定义参数字段（如 `账号`、`密码`、`路径`），支持全员统一填写或按每台电脑分别填写，执行时自动注入 `{{变量}}`；
- **实时追踪与强停**：网页实时回显执行日志、变量结果与耗时，支持随时一键强停。

## 快速构建

```sh
sh scripts/build-packages.sh
go test -race -count=1 ./...
```
