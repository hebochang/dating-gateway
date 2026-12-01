package transport

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/99xiangqin/dating-shared/config"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

func testSocketGateway(t *testing.T, options config.WebSocket) (*WebSocketGateway, *Gateway, string, <-chan observedRPC) {
	t.Helper()
	gateway, observations := testGateway(t)
	socketGateway, err := NewWebSocketGateway(gateway, options)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(socketGateway)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = socketGateway.Close(ctx)
		server.Close()
	})
	return socketGateway, gateway, "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/ws", observations
}

func defaultSocketTestOptions() config.WebSocket {
	return config.WebSocket{MaxConnections: 8, MaxMessageBytes: 4096, HeartbeatSeconds: 30, AuthTimeoutSeconds: 5}
}

func dialTestSocket(t *testing.T, url string, options *websocket.DialOptions) *websocket.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	connection, _, err := websocket.Dial(ctx, url, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connection.CloseNow() })
	return connection
}

func socketWrite(t *testing.T, connection *websocket.Conn, value any) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := wsjson.Write(ctx, connection, value); err != nil {
		t.Fatal(err)
	}
}

func socketRead(t *testing.T, connection *websocket.Conn) socketResponse {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var response socketResponse
	if err := wsjson.Read(ctx, connection, &response); err != nil {
		t.Fatal(err)
	}
	return response
}

func authenticateTestSocket(t *testing.T, connection *websocket.Conn, gateway *Gateway, expiry time.Time) {
	t.Helper()
	socketWrite(t, connection, socketAuthentication{Type: "authenticate", Token: testToken(t, gateway, "socket-user", "user", expiry)})
	response := socketRead(t, connection)
	if response.Type != "authenticated" || response.ConnectionID == "" || response.ExpiresAt == 0 {
		t.Fatalf("invalid authentication response: %#v", response)
	}
}

func TestWebSocketCommandsUseProtectedRPC(t *testing.T) {
	_, gateway, url, observations := testSocketGateway(t, defaultSocketTestOptions())
	connection := dialTestSocket(t, url, nil)
	authenticateTestSocket(t, connection, gateway, time.Now().Add(time.Minute))
	for _, test := range []struct{ operation, requestID, payload, rpcMethod string }{
		{"chat.send", "message-1", `{"conversationId":"conversation","clientMessageId":"client-1","content":{"text":"hello"}}`, "/dating.interaction.v1.InteractionService/SendMessage"},
		{"game.create", "create-1", `{"conversationId":"conversation","gameKind":"pick-together"}`, "/dating.game.v1.GameService/CreateRoom"},
		{"game.answer", "answer-1", `{"roomId":"room","questionId":"question","choiceId":"choice","actionId":"action","expectedVersion":"2"}`, "/dating.game.v1.GameService/SubmitAnswer"},
	} {
		t.Run(test.operation, func(t *testing.T) {
			socketWrite(t, connection, socketCommand{Type: "command", Operation: test.operation, RequestID: test.requestID, IdempotencyKey: test.requestID, Payload: json.RawMessage(test.payload)})
			response := socketRead(t, connection)
			if response.Type != "result" || response.Status != 501 || response.RequestID != test.requestID || !strings.Contains(string(response.Body), "NOT_IMPLEMENTED") {
				t.Fatalf("business placeholder was not propagated: %#v", response)
			}
			observed := readObservedRPC(t, observations)
			if observed.method != test.rpcMethod || observed.metadata.Get("x-user-id")[0] != "socket-user" || observed.metadata.Get("idempotency-key")[0] != test.requestID {
				t.Fatalf("RPC authentication/contract mismatch: %#v", observed)
			}
		})
	}
	for _, test := range []struct{ operation, payload, idempotency, expected string }{
		{"admin.review", `{}`, "op-1", "UNKNOWN_OPERATION"},
		{"chat.send", `{}`, "", "IDEMPOTENCY_KEY_REQUIRED"},
		{"chat.send", `{"idempotencyKey":"other"}`, "op-1", "IDEMPOTENCY_KEY_MISMATCH"},
		{"chat.send", `{"senderUserId":"spoofed-user"}`, "op-1", "INVALID_REQUEST"},
	} {
		socketWrite(t, connection, socketCommand{Type: "command", Operation: test.operation, RequestID: "request-1", IdempotencyKey: test.idempotency, Payload: json.RawMessage(test.payload)})
		response := socketRead(t, connection)
		encoded, _ := json.Marshal(response)
		if response.Status != 400 || !strings.Contains(string(encoded), test.expected) {
			t.Fatalf("invalid command was not rejected: %s", encoded)
		}
		select {
		case observed := <-observations:
			t.Fatalf("invalid command reached RPC: %s", observed.method)
		default:
		}
	}
}

func TestWebSocketRequiresAuthenticationFirst(t *testing.T) {
	_, _, url, observations := testSocketGateway(t, defaultSocketTestOptions())
	connection := dialTestSocket(t, url, nil)
	socketWrite(t, connection, map[string]any{"type": "command", "operation": "chat.send"})
	response := socketRead(t, connection)
	if response.Status != 401 || response.Error != "AUTHENTICATION_REQUIRED" {
		t.Fatalf("missing first-frame authentication accepted: %#v", response)
	}
	select {
	case <-observations:
		t.Fatal("unauthenticated socket reached RPC")
	default:
	}
}

func TestWebSocketRejectsUntrustedOriginAndURLToken(t *testing.T) {
	_, _, url, _ := testSocketGateway(t, defaultSocketTestOptions())
	for _, test := range []struct {
		name, suffix string
		options      *websocket.DialOptions
		want         int
	}{
		{"origin", "", &websocket.DialOptions{HTTPHeader: http.Header{"Origin": []string{"https://unexpected.invalid"}}}, 403},
		{"URL token", "?token=secret", nil, 400},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			connection, response, err := websocket.Dial(ctx, url+test.suffix, test.options)
			if connection != nil {
				_ = connection.CloseNow()
			}
			if err == nil || response == nil || response.StatusCode != test.want {
				t.Fatalf("handshake result error=%v response=%#v", err, response)
			}
		})
	}
}

func TestWebSocketCapacityIncludesUnauthenticatedSockets(t *testing.T) {
	options := defaultSocketTestOptions()
	options.MaxConnections = 1
	socketGateway, _, url, _ := testSocketGateway(t, options)
	first := dialTestSocket(t, url, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	second, response, err := websocket.Dial(ctx, url, nil)
	if second != nil {
		_ = second.CloseNow()
	}
	if err == nil || response == nil || response.StatusCode != http.StatusServiceUnavailable || socketGateway.Active() != 1 {
		t.Fatalf("capacity was not enforced: err=%v response=%#v active=%d", err, response, socketGateway.Active())
	}
	_ = first.CloseNow()
	waitForSocketCount(t, socketGateway, 0)
	third := dialTestSocket(t, url, nil)
	_ = third.CloseNow()
}

func TestWebSocketMessageLimit(t *testing.T) {
	options := defaultSocketTestOptions()
	options.MaxMessageBytes = 1024
	_, gateway, url, observations := testSocketGateway(t, options)
	connection := dialTestSocket(t, url, nil)
	authenticateTestSocket(t, connection, gateway, time.Now().Add(time.Minute))
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = connection.Write(ctx, websocket.MessageText, []byte(strings.Repeat("x", 2048)))
	_, _, err := connection.Read(ctx)
	if websocket.CloseStatus(err) != websocket.StatusMessageTooBig {
		t.Fatalf("oversized message close status=%d error=%v", websocket.CloseStatus(err), err)
	}
	select {
	case <-observations:
		t.Fatal("oversized message reached RPC")
	default:
	}
}

func TestWebSocketAuthenticationDeadlineAndTokenExpiry(t *testing.T) {
	t.Run("authentication deadline", func(t *testing.T) {
		options := defaultSocketTestOptions()
		options.AuthTimeoutSeconds = 1
		socketGateway, _, url, _ := testSocketGateway(t, options)
		connection := dialTestSocket(t, url, nil)
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if _, _, err := connection.Read(ctx); err == nil || ctx.Err() != nil {
			t.Fatalf("unauthenticated socket did not expire: %v", err)
		}
		waitForSocketCount(t, socketGateway, 0)
	})
	t.Run("token expiry", func(t *testing.T) {
		_, gateway, url, _ := testSocketGateway(t, defaultSocketTestOptions())
		connection := dialTestSocket(t, url, nil)
		authenticateTestSocket(t, connection, gateway, time.Now().Add(3*time.Second))
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _, err := connection.Read(ctx)
		if websocket.CloseStatus(err) != websocket.StatusPolicyViolation {
			t.Fatalf("expired JWT left the socket open: %v", err)
		}
	})
}

func TestWebSocketHeartbeatAndGracefulShutdown(t *testing.T) {
	options := defaultSocketTestOptions()
	options.HeartbeatSeconds = 1
	socketGateway, gateway, url, _ := testSocketGateway(t, options)
	pings := make(chan struct{}, 1)
	connection := dialTestSocket(t, url, &websocket.DialOptions{OnPingReceived: func(context.Context, []byte) bool {
		select {
		case pings <- struct{}{}:
		default:
		}
		return true
	}})
	authenticateTestSocket(t, connection, gateway, time.Now().Add(time.Minute))
	closed := make(chan error, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() {
		_, _, err := connection.Read(ctx)
		closed <- err
	}()
	select {
	case <-pings:
	case <-ctx.Done():
		t.Fatal("server did not send a heartbeat")
	}
	if err := socketGateway.Close(ctx); err != nil {
		t.Fatalf("graceful shutdown failed: %v", err)
	}
	if err := <-closed; websocket.CloseStatus(err) != websocket.StatusGoingAway {
		t.Fatalf("unexpected shutdown close: %v", err)
	}
	if socketGateway.Active() != 0 {
		t.Fatal("shutdown retained socket reservations")
	}
	newConnection, response, err := websocket.Dial(ctx, url, nil)
	if newConnection != nil {
		_ = newConnection.CloseNow()
	}
	if err == nil || response == nil || response.StatusCode != 503 {
		t.Fatalf("draining server accepted a connection: %v", err)
	}
}

func waitForSocketCount(t *testing.T, gateway *WebSocketGateway, expected int) {
	t.Helper()
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for gateway.Active() != expected {
		select {
		case <-deadline.C:
			t.Fatalf("active=%d, want %d", gateway.Active(), expected)
		case <-tick.C:
		}
	}
}
