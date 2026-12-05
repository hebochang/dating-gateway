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

## 聊天 WebSocket

客户端连接 `GET /v1/ws` 后发送第一条文本 JSON 帧。设备标识在同一设备重连时复用，各自独立收件的终端使用不同标识。

```json
{"type":"authenticate","token":"<accessToken>","device_id":"<deviceId>"}
```

网关确认订阅后返回 `authenticated`，包含 `connection_id` 和访问令牌到期时刻 `expires_at`。发送文字消息使用以下命令，重试时复用 `idempotency_key` 和 `clientMessageId`。

```json
{"type":"command","operation":"chat.send","request_id":"<requestId>","idempotency_key":"<retryKey>","payload":{"conversationId":"<conversationId>","clientMessageId":"<clientMessageId>","content":{"text":"你好"}}}
```

网关通过 `result` 帧返回相同的 `request_id`。成功响应的 `status` 为 200，`body.acceptedMessage` 是已接受的消息。收件端收到 `chat.message` 时，将消息及投递序号一并保存，然后确认已连续处理到的最高投递序号。

```json
{"type":"chat.message","delivery_sequence":"42","conversationId":"<conversationId>","message":{"conversationId":"<conversationId>","sequence":"7","messageId":"<messageId>","content":{"text":"你好"}}}
{"type":"ack","delivery_sequence":"42"}
```

`delivery_sequence` 属于账号收件流，`message.sequence` 属于单个会话，两者都使用十进制字符串。超时未确认时网关会再次发送，重连时从服务端保存的设备游标继续。客户端可按 `messageId` 去重。收到 `inbox.changed` 时刷新会话状态。没有 `delivery_sequence` 的通知直接处理即可。首次打开、重连和发现消息序号缺口时，客户端可用 `/v1/inbox/messages` 补齐历史。
