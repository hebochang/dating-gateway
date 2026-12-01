package transport

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"reflect"
	"strings"

	"github.com/99xiangqin/dating-shared/api"
	"github.com/99xiangqin/dating-shared/tlsutil"

	// Register each domain descriptor used to resolve HTTP and WebSocket routes.
	_ "github.com/99xiangqin/dating-shared/gen/dating/account/v1"
	_ "github.com/99xiangqin/dating-shared/gen/dating/discovery/v1"
	_ "github.com/99xiangqin/dating-shared/gen/dating/game/v1"
	_ "github.com/99xiangqin/dating-shared/gen/dating/inbox/v1"
	_ "github.com/99xiangqin/dating-shared/gen/dating/interaction/v1"
	_ "github.com/99xiangqin/dating-shared/gen/dating/moderation/v1"
	_ "github.com/99xiangqin/dating-shared/gen/dating/profile/v1"
	_ "github.com/99xiangqin/dating-shared/gen/dating/verification/v1"

	"github.com/99xiangqin/dating-shared/auth"
	"github.com/99xiangqin/dating-shared/config"
	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/zrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/dynamicpb"
)

type Route struct {
	Method      string `json:"method"`
	Path        string `json:"path"`
	Domain      string `json:"domain"`
	RPCMethod   string `json:"rpcMethod"`
	Public      bool   `json:"public"`
	Admin       bool   `json:"admin"`
	Idempotency bool   `json:"idempotency"`
}

type Gateway struct {
	Routes       []Route
	Backends     map[string]*grpc.ClientConn
	connections  []*grpc.ClientConn
	Verifier     auth.Verifier
	Admin        bool
	ServiceToken string
	MaxBytes     int64
}

func NewGateway(c config.Config) (*Gateway, error) {
	g := &Gateway{Backends: make(map[string]*grpc.ClientConn), Admin: c.Role == "admin", ServiceToken: os.Getenv(c.Security.ServiceTokenEnv), MaxBytes: c.HTTP.MaxBytes}
	g.Verifier = auth.Verifier{Secret: []byte(os.Getenv(c.Auth.SecretEnv)), Issuer: c.Auth.Issuer, Audience: c.Auth.Audience}
	if err := json.Unmarshal(api.RoutesJSON, &g.Routes); err != nil {
		return nil, err
	}
	for domain, clientConfig := range c.Backends {
		group := config.RPCGroup(domain)
		if group == "" {
			g.Close()
			return nil, fmt.Errorf("unknown RPC backend %q", domain)
		}
		// Domains on one listener can share a connection if their dial settings match.
		for previous, connection := range g.Backends {
			if config.RPCGroup(previous) == group && reflect.DeepEqual(c.Backends[previous], clientConfig) {
				g.Backends[domain] = connection
				break
			}
		}
		if g.Backends[domain] != nil {
			continue
		}
		// The duration middleware includes the request body on RPC errors.
		clientConfig.Middlewares.Duration = false
		// Placeholder RPCs intentionally return Unimplemented on every call.
		clientConfig.Middlewares.Breaker = false
		var options []zrpc.ClientOption
		if c.Security.TLS.Enabled {
			tlsConfig, err := tlsutil.TLS(c.Security.TLS, false)
			if err != nil {
				g.Close()
				return nil, err
			}
			tlsConfig.ServerName = group + "-rpc"
			options = append(options, zrpc.WithTransportCredentials(credentials.NewTLS(tlsConfig)))
		}
		client, err := zrpc.NewClient(clientConfig, options...)
		if err != nil {
			g.Close()
			return nil, fmt.Errorf("configure backend %s: %w", domain, err)
		}
		g.Backends[domain] = client.Conn()
		g.connections = append(g.connections, client.Conn())
	}
	for _, route := range g.Routes {
		if route.Admin != g.Admin {
			continue
		}
		if c.Role == "websocket" && route.Domain != "interaction" && route.Domain != "game" {
			continue
		}
		if g.Backends[route.Domain] == nil {
			g.Close()
			return nil, fmt.Errorf("backend %s is required", route.Domain)
		}
		if _, err := MethodDescriptor(route.RPCMethod); err != nil {
			g.Close()
			return nil, err
		}
	}
	return g, nil
}

func MethodDescriptor(full string) (protoreflect.MethodDescriptor, error) {
	parts := strings.Split(strings.TrimPrefix(full, "/"), "/")
	if len(parts) != 2 {
		return nil, errors.New("invalid RPC method")
	}
	descriptor, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(parts[0] + "." + parts[1]))
	if err != nil {
		return nil, err
	}
	method, ok := descriptor.(protoreflect.MethodDescriptor)
	if !ok {
		return nil, errors.New("descriptor is not an RPC method")
	}
	return method, nil
}

func (g *Gateway) Register(server *rest.Server) {
	for _, route := range g.Routes {
		if route.Admin == g.Admin {
			server.AddRoute(rest.Route{Method: route.Method, Path: route.Path, Handler: g.Handler(route)})
		}
	}
}

func (g *Gateway) Handler(route Route) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		requestID := r.Header.Get("X-Request-ID")
		if !validIdentifier(requestID) {
			requestID = newID()
		}
		w.Header().Set("X-Request-ID", requestID)
		w.Header().Set("Cache-Control", "no-store")
		userID := ""
		if !route.Public {
			claims, err := g.Verifier.Verify(auth.Bearer(r.Header.Get("Authorization")))
			if err != nil {
				WriteError(w, 401, "UNAUTHENTICATED", requestID)
				return
			}
			if route.Admin && claims.Role != "admin" {
				WriteError(w, 403, "FORBIDDEN", requestID)
				return
			}
			userID = claims.Subject
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, g.MaxBytes))
		if err != nil {
			WriteError(w, 413, "BODY_TOO_LARGE", requestID)
			return
		}
		if len(body) == 0 {
			body = []byte("{}")
		}
		method, err := MethodDescriptor(route.RPCMethod)
		if err != nil {
			WriteError(w, 500, "CONTRACT_ERROR", requestID)
			return
		}
		input := dynamicpb.NewMessage(method.Input())
		if err := protojson.Unmarshal(body, input); err != nil {
			WriteError(w, 400, "INVALID_REQUEST", requestID)
			return
		}
		idempotencyKey := r.Header.Get("Idempotency-Key")
		if route.Idempotency {
			if !validIdentifier(idempotencyKey) {
				WriteError(w, 400, "IDEMPOTENCY_KEY_REQUIRED", requestID)
				return
			}
			field := input.Descriptor().Fields().ByName("idempotency_key")
			if field != nil {
				old := input.Get(field).String()
				if old != "" && old != idempotencyKey {
					WriteError(w, 400, "IDEMPOTENCY_KEY_MISMATCH", requestID)
					return
				}
				input.Set(field, protoreflect.ValueOfString(idempotencyKey))
			}
		}
		ctx := metadata.NewOutgoingContext(r.Context(), metadata.Pairs("x-service-token", g.ServiceToken, "x-user-id", userID, "x-request-id", requestID, "idempotency-key", idempotencyKey))
		output := dynamicpb.NewMessage(method.Output())
		err = g.Backends[route.Domain].Invoke(ctx, route.RPCMethod, input, output)
		if err != nil {
			code, label := HTTPError(err)
			WriteError(w, code, label, requestID)
			return
		}
		encoded, err := protojson.Marshal(output)
		if err != nil {
			WriteError(w, 500, "ENCODING_ERROR", requestID)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(encoded)
	}
}

func (g *Gateway) Check(ctx context.Context) error {
	// Keep unrelated routes serving during a single-domain outage.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	healthy := make(chan bool, len(g.connections))
	for _, connection := range g.connections {
		go func(conn *grpc.ClientConn) {
			response, err := grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{})
			healthy <- err == nil && response.GetStatus() == grpc_health_v1.HealthCheckResponse_SERVING
		}(connection)
	}
	for range g.connections {
		select {
		case ok := <-healthy:
			if ok {
				return nil
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return errors.New("no healthy RPC backends")
}

func (g *Gateway) Close() {
	for _, connection := range g.connections {
		_ = connection.Close()
	}
}

func HTTPError(err error) (int, string) {
	switch status.Code(err) {
	case codes.Unimplemented:
		return 501, "NOT_IMPLEMENTED"
	case codes.InvalidArgument:
		return 400, "INVALID_REQUEST"
	case codes.Unauthenticated:
		return 401, "UNAUTHENTICATED"
	case codes.PermissionDenied:
		return 403, "FORBIDDEN"
	case codes.NotFound:
		return 404, "NOT_FOUND"
	case codes.AlreadyExists, codes.Aborted:
		return 409, "CONFLICT"
	case codes.ResourceExhausted:
		return 429, "RATE_LIMITED"
	case codes.DeadlineExceeded:
		return 504, "TIMEOUT"
	case codes.Unavailable:
		return 503, "UNAVAILABLE"
	default:
		return 500, "INTERNAL_ERROR"
	}
}

func WriteError(w http.ResponseWriter, code int, label, requestID string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{"code": label, "request_id": requestID}})
}

func validIdentifier(value string) bool {
	if len(value) == 0 || len(value) > 128 {
		return false
	}
	for _, r := range value {
		if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.') {
			return false
		}
	}
	return true
}

func newID() string {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(value[:])
}
