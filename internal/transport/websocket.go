package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math/rand/v2"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/99xiangqin/dating-shared/config"
	inboxv1 "github.com/99xiangqin/dating-shared/gen/dating/inbox/v1"
	"github.com/coder/websocket"
	"github.com/redis/go-redis/v9"
)

// WebSocketGateway 提供 GET /v1/ws。第一个文本帧必须是
// {"type":"authenticate","token":"<access JWT>"}。URL 中的令牌会被拒绝。
// 命令使用 {"type":"command","request_id":"...","operation":"chat.send",
// "idempotency_key":"...","payload":{...protobuf JSON...}}。
// 每个允许的命令都经过与 HTTP 相同的 Gateway.Handler 认证和 RPC 边界。
type WebSocketGateway struct {
	gateway     *Gateway
	options     config.WebSocket
	commands    map[string]Route
	mu          sync.Mutex
	connections map[*websocket.Conn]struct{}
	active      int
	closing     bool
	draining    chan struct{}
	sessions    sync.WaitGroup
	wakeups     inboxWakeups
}

type socketAuthentication struct {
	Type     string `json:"type"`
	Token    string `json:"token"`
	DeviceID string `json:"device_id,omitempty"`
}

type socketCommand struct {
	Type           string          `json:"type"`
	RequestID      string          `json:"request_id"`
	Operation      string          `json:"operation"`
	IdempotencyKey string          `json:"idempotency_key,omitempty"`
	Payload        json.RawMessage `json:"payload"`
}

type socketResponse struct {
	Type         string          `json:"type"`
	RequestID    string          `json:"request_id,omitempty"`
	Status       int             `json:"status,omitempty"`
	Body         json.RawMessage `json:"body,omitempty"`
	Error        string          `json:"error,omitempty"`
	ConnectionID string          `json:"connection_id,omitempty"`
	ExpiresAt    int64           `json:"expires_at,omitempty"`
}

// NewWebSocketGateway 接收互动或游戏 Gateway，以及已校验的限制。
func NewWebSocketGateway(gateway *Gateway, options config.WebSocket) (*WebSocketGateway, error) {
	if gateway == nil || gateway.Admin {
		return nil, errors.New("WebSocket requires an app gateway")
	}
	if options.MaxConnections < 1 || options.MaxMessageBytes < 1 || options.AuthTimeoutSeconds < 1 || options.HeartbeatSeconds < 1 {
		return nil, errors.New("WebSocket limits must be positive")
	}
	operations := map[string]string{
		"chat.send":   "/dating.interaction.v1.InteractionService/SendMessage",
		"game.create": "/dating.game.v1.GameService/CreateRoom",
		"game.answer": "/dating.game.v1.GameService/SubmitAnswer",
		"game.get":    "/dating.game.v1.GameService/GetRoom",
	}
	commands := make(map[string]Route, len(operations))
	for operation, method := range operations {
		for _, route := range gateway.Routes {
			if route.RPCMethod == method && !route.Public && !route.Admin && gateway.Backends[route.Domain] != nil {
				commands[operation] = route
			}
		}
		if _, ok := commands[operation]; !ok {
			return nil, errors.New("WebSocket command backend is missing: " + operation)
		}
	}
	return &WebSocketGateway{
		gateway: gateway, options: options, commands: commands,
		connections: make(map[*websocket.Conn]struct{}), draining: make(chan struct{}),
	}, nil
}

// RunInboxWakeups listens for new durable inbox records from interaction services.
func (s *WebSocketGateway) RunInboxWakeups(ctx context.Context, redisClient redis.UniversalClient) {
	if redisClient != nil {
		s.wakeups.run(ctx, redisClient)
	}
}

func (s *WebSocketGateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet || r.URL.RawQuery != "" {
		WriteError(w, http.StatusBadRequest, "INVALID_WEBSOCKET_REQUEST", newID())
		return
	}
	if !s.reserve() {
		w.Header().Set("Retry-After", "5")
		WriteError(w, http.StatusServiceUnavailable, "WEBSOCKET_UNAVAILABLE", newID())
		return
	}
	defer s.release()

	connection, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		OriginPatterns:  s.options.AllowedOrigins,
		CompressionMode: websocket.CompressionDisabled,
	})
	if err != nil {
		return
	}
	defer connection.CloseNow()
	connection.SetReadLimit(s.options.MaxMessageBytes)
	if !s.track(connection) {
		_ = connection.Close(websocket.StatusGoingAway, "server draining")
		return
	}
	defer s.untrack(connection)

	// 被劫持的 HTTP 请求不得决定套接字的生命周期。
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	authenticated := make(chan time.Time, 1)
	go s.monitor(ctx, cancel, connection, authenticated)

	authContext, authCancel := context.WithTimeout(ctx, time.Duration(s.options.AuthTimeoutSeconds)*time.Second)
	var authentication socketAuthentication
	err = readSocketJSON(authContext, connection, &authentication)
	authCancel()
	if err != nil || authentication.Type != "authenticate" {
		s.reject(ctx, connection, "AUTHENTICATION_REQUIRED")
		return
	}
	claims, err := s.gateway.Verifier.Verify(authentication.Token)
	if err != nil {
		s.reject(ctx, connection, "UNAUTHENTICATED")
		return
	}
	authenticated <- claims.ExpiresAt.Time
	var watch *inboxWatch
	var acks chan uint64
	if authentication.DeviceID != "" {
		if !validIdentifier(authentication.DeviceID) {
			s.reject(ctx, connection, "INVALID_DEVICE_ID")
			return
		}
		subscribeContext, stop := context.WithTimeout(ctx, 3*time.Second)
		watch, err = s.wakeups.watch(subscribeContext, claims.Subject)
		stop()
		if err != nil {
			_ = connection.Close(websocket.StatusTryAgainLater, "inbox delivery unavailable")
			return
		}
		defer watch.remove()
		unwatch := context.AfterFunc(watch.epoch, cancel)
		defer unwatch()
		acks = make(chan uint64, inboxBatchSize)
	}
	if err := writeSocketJSON(ctx, connection, socketResponse{
		Type: "authenticated", ConnectionID: newID(), ExpiresAt: claims.ExpiresAt.Unix(),
	}); err != nil {
		return
	}

	if watch != nil {
		backend := inboxv1.NewInboxServiceClient(s.gateway.Backends["interaction"])
		go func() {
			if err := pushInbox(s.deliveryContext(ctx, claims.Subject), connection, backend, watch, authentication.DeviceID, acks); err != nil {
				cancel()
			}
		}()
	}

	for {
		var command inboundSocketFrame
		if err := readSocketJSON(ctx, connection, &command); err != nil {
			if websocket.CloseStatus(err) == -1 && ctx.Err() == nil {
				_ = connection.Close(websocket.StatusPolicyViolation, "invalid command frame")
			}
			return
		}
		if command.Type == "ack" {
			sequence, err := strconv.ParseUint(command.DeliverySequence, 10, 64)
			if acks == nil || err != nil || sequence == 0 {
				_ = connection.Close(websocket.StatusPolicyViolation, "invalid delivery acknowledgement")
				return
			}
			select {
			case acks <- sequence:
			case <-ctx.Done():
				return
			default:
				_ = connection.Close(websocket.StatusPolicyViolation, "too many delivery acknowledgements")
				return
			}
			continue
		}
		response := s.dispatch(ctx, authentication.Token, command.socketCommand)
		if err := writeSocketJSON(ctx, connection, response); err != nil {
			return
		}
		if response.Status == http.StatusUnauthorized {
			_ = connection.Close(websocket.StatusPolicyViolation, "authentication expired")
			return
		}
	}
}

func (s *WebSocketGateway) dispatch(ctx context.Context, token string, command socketCommand) socketResponse {
	response := socketResponse{Type: "result", RequestID: command.RequestID}
	if command.Type != "command" || !validIdentifier(command.RequestID) {
		response.RequestID = ""
		response.Status, response.Error = http.StatusBadRequest, "INVALID_COMMAND"
		return response
	}
	route, ok := s.commands[command.Operation]
	if !ok {
		response.Status, response.Error = http.StatusBadRequest, "UNKNOWN_OPERATION"
		return response
	}
	deadline := 3 * time.Second
	if command.Operation == "chat.send" {
		deadline = 10 * time.Second
	}
	requestContext, cancel := context.WithTimeout(ctx, deadline)
	defer cancel()
	request, err := http.NewRequestWithContext(requestContext, route.Method, route.Path, bytes.NewReader(command.Payload))
	if err != nil {
		response.Status, response.Error = http.StatusInternalServerError, "INTERNAL_ERROR"
		return response
	}
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("X-Request-ID", command.RequestID)
	request.Header.Set("Idempotency-Key", command.IdempotencyKey)
	recorder := &socketHTTPResponse{headers: make(http.Header), status: http.StatusOK, limit: s.options.MaxMessageBytes}
	s.gateway.Handler(route)(recorder, request)
	if recorder.tooLarge {
		response.Status, response.Error = http.StatusBadGateway, "RESPONSE_TOO_LARGE"
		return response
	}
	response.Status = recorder.status
	response.Body = append(json.RawMessage(nil), recorder.body.Bytes()...)
	return response
}

func (s *WebSocketGateway) reject(ctx context.Context, connection *websocket.Conn, code string) {
	_ = writeSocketJSON(ctx, connection, socketResponse{Type: "error", Status: http.StatusUnauthorized, Error: code})
	_ = connection.Close(websocket.StatusPolicyViolation, "authentication required")
}

func (s *WebSocketGateway) monitor(ctx context.Context, cancel context.CancelFunc, connection *websocket.Conn, authenticated <-chan time.Time) {
	defer cancel()
	interval := time.Duration(s.options.HeartbeatSeconds) * time.Second
	// 错开同时建立的套接字，避免重连高峰让心跳同步。
	heartbeat := time.NewTimer(time.Duration(float64(interval) * (0.8 + rand.Float64()*0.4)))
	defer heartbeat.Stop()
	var expires <-chan time.Time
	var expiration *time.Timer
	defer func() {
		if expiration != nil {
			expiration.Stop()
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.draining:
			_ = connection.Close(websocket.StatusGoingAway, "server draining")
			return
		case deadline := <-authenticated:
			expiration = time.NewTimer(time.Until(deadline))
			expires = expiration.C
		case <-expires:
			_ = connection.Close(websocket.StatusPolicyViolation, "authentication expired")
			return
		case <-heartbeat.C:
			pingContext, pingCancel := context.WithTimeout(ctx, 5*time.Second)
			err := connection.Ping(pingContext)
			pingCancel()
			if err != nil {
				return
			}
			heartbeat.Reset(interval)
		}
	}
}

// Active 统计已预留的握手和存活套接字，包括尚未认证的套接字。
func (s *WebSocketGateway) Active() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.active
}

// Close 拒绝新握手，发送 GoingAway，并等待套接字处理器结束。
// 如果调用方的截止时间已到，剩余套接字会被强制关闭。
func (s *WebSocketGateway) Close(ctx context.Context) error {
	s.mu.Lock()
	if !s.closing {
		s.closing = true
		close(s.draining)
	}
	s.mu.Unlock()
	done := make(chan struct{})
	go func() {
		s.sessions.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		s.mu.Lock()
		connections := make([]*websocket.Conn, 0, len(s.connections))
		for connection := range s.connections {
			connections = append(connections, connection)
		}
		s.mu.Unlock()
		for _, connection := range connections {
			_ = connection.CloseNow()
		}
		return ctx.Err()
	}
}

func (s *WebSocketGateway) reserve() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.active >= s.options.MaxConnections {
		return false
	}
	s.active++
	s.sessions.Add(1)
	return true
}

func (s *WebSocketGateway) release() {
	s.mu.Lock()
	s.active--
	s.mu.Unlock()
	s.sessions.Done()
}

func (s *WebSocketGateway) track(connection *websocket.Conn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return false
	}
	s.connections[connection] = struct{}{}
	return true
}

func (s *WebSocketGateway) untrack(connection *websocket.Conn) {
	s.mu.Lock()
	delete(s.connections, connection)
	s.mu.Unlock()
}

func readSocketJSON(ctx context.Context, connection *websocket.Conn, value any) error {
	messageType, contents, err := connection.Read(ctx)
	if err != nil {
		return err
	}
	if messageType != websocket.MessageText {
		return errors.New("only text frames are supported")
	}
	decoder := json.NewDecoder(bytes.NewReader(contents))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return err
	}
	if decoder.Decode(new(any)) != io.EOF {
		return errors.New("expected one JSON object")
	}
	return nil
}

func writeSocketJSON(ctx context.Context, connection *websocket.Conn, value any) error {
	contents, err := json.Marshal(value)
	if err != nil {
		return err
	}
	writeContext, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return connection.Write(writeContext, websocket.MessageText, contents)
}

// socketHTTPResponse 复用共享的 HTTP 鉴权路径，不经过网络跳转。
type socketHTTPResponse struct {
	headers  http.Header
	status   int
	body     bytes.Buffer
	limit    int64
	tooLarge bool
}

func (r *socketHTTPResponse) Header() http.Header  { return r.headers }
func (r *socketHTTPResponse) WriteHeader(code int) { r.status = code }
func (r *socketHTTPResponse) Write(contents []byte) (int, error) {
	if int64(r.body.Len()+len(contents)) > r.limit {
		r.tooLarge = true
		return 0, errors.New("WebSocket response exceeds configured limit")
	}
	return r.body.Write(contents)
}
