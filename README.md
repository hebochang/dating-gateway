# dating-gateway

99 相亲的客户端 HTTP、WebSocket、管理 HTTP 入口。部署进程为 `app-api`、`ws-gateway`、`admin-api`。可执行入口在 `cmd/server/`，业务实现位于 `internal/`。

## 本地开发

在并列克隆的仓库中，从 `dating-platform` 执行 `make workspace`。回到本仓库执行：

```sh
make test GO=../dating-platform/scripts/go
make build GO=../dating-platform/scripts/go
```

使用独立检出的仓库时，安装 Go 1.27.4 后执行 `make test build`。Go 会按 `go.mod` 下载 `dating-shared` 的版本。私有托管时需配置该依赖的读取权限。每个进程使用独立的 YAML 配置，联调启动、镜像构建、端口及部署说明见并列的 `dating-platform/README.md`。

## 构建本模块镜像

从本仓库执行，`shared` 指向与当前版本匹配的公共库检出目录。

```sh
docker buildx build --load --build-context shared=../dating-shared -t dating-gateway:local .
```
