package transport

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/99xiangqin/dating-shared/api"
	"github.com/99xiangqin/dating-shared/auth"
	"github.com/99xiangqin/dating-shared/config"
	accountv1 "github.com/99xiangqin/dating-shared/gen/dating/account/v1"
	commonv1 "github.com/99xiangqin/dating-shared/gen/dating/common/v1"
	discoveryv1 "github.com/99xiangqin/dating-shared/gen/dating/discovery/v1"
	gamev1 "github.com/99xiangqin/dating-shared/gen/dating/game/v1"
	inboxv1 "github.com/99xiangqin/dating-shared/gen/dating/inbox/v1"
	interactionv1 "github.com/99xiangqin/dating-shared/gen/dating/interaction/v1"
	moderationv1 "github.com/99xiangqin/dating-shared/gen/dating/moderation/v1"
	profilev1 "github.com/99xiangqin/dating-shared/gen/dating/profile/v1"
	verificationv1 "github.com/99xiangqin/dating-shared/gen/dating/verification/v1"
	"github.com/golang-jwt/jwt/v4"
	"github.com/zeromicro/go-zero/zrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const gatewayTestServiceSecret = "test-service-key-with-at-least-thirty-two-bytes"

type observedRPC struct {
	method   string
	metadata metadata.MD
	request  proto.Message
}

func bufListener(t *testing.T, server *grpc.Server) *bufconn.Listener {
	t.Helper()
	listener := bufconn.Listen(1024 * 1024)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return listener
}

type accountLoginFixture struct {
	accountv1.UnimplementedAccountServiceServer
}

func (accountLoginFixture) Login(context.Context, *accountv1.LoginRequest) (*accountv1.LoginResponse, error) {
	return &accountv1.LoginResponse{UserId: "user-1", AccessToken: "app-fixture-token", RefreshToken: "app-fixture-refresh", IsNewUser: true}, nil
}

type profileFixture struct {
	profilev1.UnimplementedProfileServiceServer
}

func (profileFixture) GetProfile(_ context.Context, request *profilev1.GetProfileRequest) (*profilev1.GetProfileResponse, error) {
	if request.GetUserId() != "visible-peer" {
		return nil, status.Error(codes.NotFound, "profile not found")
	}
	return &profilev1.GetProfileResponse{Profile: &commonv1.PublicProfile{
		UserId: request.GetUserId(), DisplayName: "Peer Name", Interests: []string{"Reading"},
	}}, nil
}

type interactionFixture struct {
	interactionv1.UnimplementedInteractionServiceServer
	inboxv1.UnimplementedInboxServiceServer
}

func (interactionFixture) Like(context.Context, *interactionv1.LikeRequest) (*interactionv1.LikeResponse, error) {
	return &interactionv1.LikeResponse{Matched: true, ConversationId: "conversation-1"}, nil
}

func (interactionFixture) ListMatches(context.Context, *interactionv1.ListMatchesRequest) (*interactionv1.ListMatchesResponse, error) {
	return &interactionv1.ListMatchesResponse{Matches: []*interactionv1.Match{
		{MatchId: "match-1", ConversationId: "conversation-1", Peer: &commonv1.PublicProfile{UserId: "visible-peer"}},
		{MatchId: "match-2", ConversationId: "conversation-2", Peer: &commonv1.PublicProfile{UserId: "missing-peer"}},
	}}, nil
}

func (interactionFixture) ListLikes(_ context.Context, request *interactionv1.ListLikesRequest) (*interactionv1.ListLikesResponse, error) {
	if request.GetDirection() != "incoming" {
		return nil, status.Error(codes.InvalidArgument, "invalid direction")
	}
	return &interactionv1.ListLikesResponse{Likes: []*interactionv1.Like{
		{Peer: &commonv1.PublicProfile{UserId: "visible-peer"}, Matched: true, MatchId: "match-1", ConversationId: "conversation-1"},
	}}, nil
}

func (interactionFixture) ListConversations(context.Context, *inboxv1.ListConversationsRequest) (*inboxv1.ListConversationsResponse, error) {
	return &inboxv1.ListConversationsResponse{Conversations: []*commonv1.ConversationSummary{
		{ConversationId: "conversation-1", Peer: &commonv1.PublicProfile{UserId: "visible-peer"}},
	}}, nil
}

func testGateway(t *testing.T) (*Gateway, <-chan observedRPC) {
	t.Helper()
	observations := make(chan observedRPC, 32)
	observer := func(ctx context.Context, request any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		md, _ := metadata.FromIncomingContext(ctx)
		observations <- observedRPC{method: info.FullMethod, metadata: md.Copy(), request: proto.Clone(request.(proto.Message))}
		return handler(ctx, request)
	}
	server := grpc.NewServer(grpc.ChainUnaryInterceptor(auth.ServiceInterceptor(gatewayTestServiceSecret), observer))
	gateway := &Gateway{
		Backends:     make(map[string]*grpc.ClientConn),
		Verifier:     auth.Verifier{Secret: []byte(strings.Repeat("test-key", 6)), Issuer: "99xiangqin-test", Audience: "dating-app-test"},
		ServiceToken: gatewayTestServiceSecret,
		MaxBytes:     64 * 1024,
	}
	if err := json.Unmarshal(api.RoutesJSON, &gateway.Routes); err != nil {
		t.Fatal(err)
	}
	accountv1.RegisterAccountServiceServer(server, accountLoginFixture{})
	profilev1.RegisterProfileServiceServer(server, profileFixture{})
	discoveryv1.RegisterDiscoveryServiceServer(server, &discoveryv1.UnimplementedDiscoveryServiceServer{})
	interactionv1.RegisterInteractionServiceServer(server, interactionFixture{})
	inboxv1.RegisterInboxServiceServer(server, interactionFixture{})
	gamev1.RegisterGameServiceServer(server, &gamev1.UnimplementedGameServiceServer{})
	verificationv1.RegisterVerificationServiceServer(server, &verificationv1.UnimplementedVerificationServiceServer{})
	moderationv1.RegisterModerationServiceServer(server, &moderationv1.UnimplementedModerationServiceServer{})
	listener := bufListener(t, server)
	connection, err := grpc.NewClient("passthrough:///gateway-test", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
		return listener.Dial()
	}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	for _, route := range gateway.Routes {
		gateway.Backends[route.Domain] = connection
	}
	return gateway, observations
}

func TestGatewayReusesConnectionsWithMatchingSettings(t *testing.T) {
	client := zrpc.RpcClientConf{Target: "passthrough:///127.0.0.1:1", NonBlock: true, Timeout: 2000}
	fast := client
	fast.Timeout = 500
	gateway, err := NewGateway(config.Config{
		Role: "api", Backends: map[string]zrpc.RpcClientConf{
			"account": client, "profile": client, "discovery": fast,
			"interaction": client, "inbox": client, "game": client,
			"verification": client, "moderation": client,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(gateway.Close)
	if got := len(gateway.connections); got != 4 {
		t.Fatalf("got %d connections, want one per group and one for discovery's custom timeout", got)
	}
	if gateway.Backends["account"] != gateway.Backends["profile"] ||
		gateway.Backends["account"] == gateway.Backends["discovery"] ||
		gateway.Backends["account"] == gateway.Backends["interaction"] {
		t.Fatal("backend connection sharing ignored group or dial settings")
	}
}

func testToken(t *testing.T, gateway *Gateway, subject, role string, expiry time.Time) string {
	t.Helper()
	claims := auth.Claims{RegisteredClaims: jwt.RegisteredClaims{
		Subject: subject, Issuer: gateway.Verifier.Issuer,
		Audience: jwt.ClaimStrings{gateway.Verifier.Audience}, ExpiresAt: jwt.NewNumericDate(expiry),
	}, Role: role}
	token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(gateway.Verifier.Secret)
	if err != nil {
		t.Fatal(err)
	}
	return token
}

func testRoute(t *testing.T, gateway *Gateway, path string) Route {
	t.Helper()
	for _, route := range gateway.Routes {
		if route.Path == path {
			return route
		}
	}
	t.Fatalf("route %s is missing", path)
	return Route{}
}

func readObservedRPC(t *testing.T, observations <-chan observedRPC) observedRPC {
	t.Helper()
	select {
	case observed := <-observations:
		return observed
	case <-time.After(time.Second):
		t.Fatal("expected request never reached the registered business service")
		return observedRPC{}
	}
}

func assertGatewayError(t *testing.T, response *httptest.ResponseRecorder, status int, label string) {
	t.Helper()
	if response.Code != status {
		t.Fatalf("status=%d body=%s, want %d", response.Code, response.Body.String(), status)
	}
	var body struct {
		Error struct {
			Code      string `json:"code"`
			RequestID string `json:"request_id"`
		} `json:"error"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Error.Code != label || body.Error.RequestID == "" {
		t.Fatalf("unexpected error body %s", response.Body.String())
	}
	if response.Header().Get("X-Request-ID") != body.Error.RequestID {
		t.Fatal("request ID differs between response header and body")
	}
	if response.Header().Get("Cache-Control") != "no-store" {
		t.Fatal("sensitive error response may be cached")
	}
}

func TestLikeRequiresPublishedTargetProfile(t *testing.T) {
	gateway, observations := testGateway(t)
	route := testRoute(t, gateway, "/v1/interaction/like")
	like := func(target string) *httptest.ResponseRecorder {
		request := httptest.NewRequest(route.Method, route.Path, strings.NewReader(`{"targetUserId":"`+target+`"}`))
		request.Header.Set("Authorization", "Bearer "+testToken(t, gateway, "verified-user", "user", time.Now().Add(time.Minute)))
		request.Header.Set("Idempotency-Key", "like-attempt")
		response := httptest.NewRecorder()
		gateway.Handler(route)(response, request)
		return response
	}
	assertGatewayError(t, like("missing-peer"), http.StatusNotFound, "NOT_FOUND")
	observed := readObservedRPC(t, observations)
	if observed.method != profilev1.ProfileService_GetProfile_FullMethodName {
		t.Fatalf("missing target reached %s", observed.method)
	}
	select {
	case observed := <-observations:
		t.Fatalf("missing target reached %s", observed.method)
	default:
	}

	response := like("visible-peer")
	var result interactionv1.LikeResponse
	if response.Code != http.StatusOK || protojson.Unmarshal(response.Body.Bytes(), &result) != nil ||
		!result.GetMatched() || result.GetConversationId() != "conversation-1" {
		t.Fatalf("unexpected like response %d %s", response.Code, response.Body.String())
	}
	lookup := readObservedRPC(t, observations)
	if lookup.method != profilev1.ProfileService_GetProfile_FullMethodName ||
		lookup.request.(*profilev1.GetProfileRequest).GetUserId() != "visible-peer" {
		t.Fatalf("unexpected profile lookup %#v", lookup)
	}
	write := readObservedRPC(t, observations)
	if write.method != interactionv1.InteractionService_Like_FullMethodName ||
		write.request.(*interactionv1.LikeRequest).GetIdempotencyKey() != "like-attempt" ||
		strings.Join(write.metadata.Get("x-user-id"), ",") != "verified-user" {
		t.Fatalf("unexpected interaction write %#v", write)
	}
}

func TestGatewayEnrichesMatchLikeAndInboxPeers(t *testing.T) {
	gateway, _ := testGateway(t)
	list := func(path, body string, output proto.Message) {
		route := testRoute(t, gateway, path)
		request := httptest.NewRequest(route.Method, route.Path, strings.NewReader(body))
		request.Header.Set("Authorization", "Bearer "+testToken(t, gateway, "verified-user", "user", time.Now().Add(time.Minute)))
		response := httptest.NewRecorder()
		gateway.Handler(route)(response, request)
		if response.Code != http.StatusOK || protojson.Unmarshal(response.Body.Bytes(), output) != nil {
			t.Fatalf("%s returned %d %s", path, response.Code, response.Body.String())
		}
	}
	var matches interactionv1.ListMatchesResponse
	list("/v1/interaction/matches", `{}`, &matches)
	if len(matches.GetMatches()) != 2 {
		t.Fatalf("unexpected matches %v", matches.GetMatches())
	}
	peer := matches.GetMatches()[0].GetPeer()
	if peer.GetUserId() != "visible-peer" || peer.GetDisplayName() != "Peer Name" ||
		strings.Join(peer.GetInterests(), ",") != "Reading" ||
		matches.GetMatches()[1].GetPeer().GetUserId() != "missing-peer" {
		t.Fatalf("unexpected match peers %v", matches.GetMatches())
	}

	var liked interactionv1.ListLikesResponse
	list("/v1/interaction/likes", `{"direction":"incoming"}`, &liked)
	likes := liked.GetLikes()
	if len(likes) != 1 || !likes[0].GetMatched() || likes[0].GetConversationId() != "conversation-1" ||
		likes[0].GetMatchId() != "match-1" || !proto.Equal(likes[0].GetPeer(), peer) {
		t.Fatalf("unexpected likes %v", likes)
	}

	var inbox inboxv1.ListConversationsResponse
	list("/v1/inbox/conversations", `{}`, &inbox)
	conversations := inbox.GetConversations()
	if len(conversations) != 1 || conversations[0].GetConversationId() != "conversation-1" ||
		!proto.Equal(conversations[0].GetPeer(), peer) {
		t.Fatalf("unexpected conversations %v", conversations)
	}
}

func TestPublicWeChatLoginForwardsCodeAndReturnsAppSession(t *testing.T) {
	gateway, observations := testGateway(t)
	route := testRoute(t, gateway, "/v1/account/login")
	request := httptest.NewRequest(route.Method, route.Path, strings.NewReader(`{"code":"fixture-wechat-code","deviceId":"device"}`))
	request.Header.Set("Idempotency-Key", "login-attempt-1")
	request.Header.Set("X-Request-ID", "request-1")
	response := httptest.NewRecorder()
	gateway.Handler(route)(response, request)
	var session struct {
		UserID       string `json:"userId"`
		AccessToken  string `json:"accessToken"`
		RefreshToken string `json:"refreshToken"`
		IsNewUser    bool   `json:"isNewUser"`
	}
	if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &session) != nil ||
		session.UserID != "user-1" || session.AccessToken == "" || session.RefreshToken == "" || !session.IsNewUser {
		t.Fatal("public login did not forward the application session")
	}
	observed := readObservedRPC(t, observations)
	if observed.method != route.RPCMethod || observed.metadata.Get("x-request-id")[0] != "request-1" {
		t.Fatalf("unexpected forwarded method/metadata: %#v", observed)
	}
	if value := observed.request.ProtoReflect().Get(observed.request.ProtoReflect().Descriptor().Fields().ByName("idempotency_key")).String(); value != "login-attempt-1" {
		t.Fatalf("idempotency header was not injected into RPC request: %q", value)
	}
	if observed.request.(*accountv1.LoginRequest).GetCode() != "fixture-wechat-code" || strings.Contains(response.Body.String(), "fixture-wechat-code") {
		t.Fatal("authorization code should only reach the account RPC")
	}
}

func TestGatewayRejectsInvalidRequestsBeforeRPC(t *testing.T) {
	for _, test := range []struct {
		name, path, body, idempotency, label string
		authenticated                        bool
		status                               int
	}{
		{"missing token", "/v1/profile/get", `{}`, "", "UNAUTHENTICATED", false, 401},
		{"admin needs role", "/v1/admin/moderation/review", `{}`, "review-1", "FORBIDDEN", true, 403},
		{"unknown JSON field", "/v1/account/login", `{"unknown":true}`, "login-1", "INVALID_REQUEST", false, 400},
		{"conflicting idempotency", "/v1/account/login", `{"idempotencyKey":"body-key"}`, "header-key", "IDEMPOTENCY_KEY_MISMATCH", false, 400},
		{"missing idempotency", "/v1/account/login", `{}`, "", "IDEMPOTENCY_KEY_REQUIRED", false, 400},
	} {
		t.Run(test.name, func(t *testing.T) {
			gateway, observations := testGateway(t)
			route := testRoute(t, gateway, test.path)
			request := httptest.NewRequest(route.Method, route.Path, strings.NewReader(test.body))
			request.Header.Set("Idempotency-Key", test.idempotency)
			if test.authenticated {
				request.Header.Set("Authorization", "Bearer "+testToken(t, gateway, "user-1", "user", time.Now().Add(time.Minute)))
			}
			response := httptest.NewRecorder()
			gateway.Handler(route)(response, request)
			assertGatewayError(t, response, test.status, test.label)
			select {
			case observed := <-observations:
				t.Fatalf("rejected request reached RPC: %s", observed.method)
			default:
			}
		})
	}
}

func TestGatewayForwardsVerifiedIdentityAndServiceCredentials(t *testing.T) {
	gateway, observations := testGateway(t)
	route := testRoute(t, gateway, "/v1/messages/send")
	request := httptest.NewRequest(route.Method, route.Path, strings.NewReader(`{"conversationId":"conversation-1","clientMessageId":"message-1","content":{"text":"hello"}}`))
	request.Header.Set("Authorization", "Bearer "+testToken(t, gateway, "verified-user", "user", time.Now().Add(time.Minute)))
	request.Header.Set("Idempotency-Key", "message-1")
	request.Header.Set("X-User-ID", "spoofed-http-user")
	request.Header.Set("X-Service-Token", "spoofed-service-token")
	request = request.WithContext(metadata.NewOutgoingContext(request.Context(), metadata.Pairs("x-user-id", "spoofed-context-user")))
	response := httptest.NewRecorder()
	gateway.Handler(route)(response, request)
	assertGatewayError(t, response, http.StatusNotImplemented, "NOT_IMPLEMENTED")
	observed := readObservedRPC(t, observations)
	if values := observed.metadata.Get("x-user-id"); len(values) != 1 || values[0] != "verified-user" {
		t.Fatalf("untrusted user metadata was forwarded: %#v", values)
	}
	if values := observed.metadata.Get("x-service-token"); len(values) != 1 || values[0] != gatewayTestServiceSecret {
		t.Fatalf("untrusted service token was forwarded: %#v", values)
	}
}

func TestGatewayHonorsBodyLimitAndRPCServiceAuthentication(t *testing.T) {
	gateway, observations := testGateway(t)
	route := testRoute(t, gateway, "/v1/account/login")
	gateway.MaxBytes = 16
	request := httptest.NewRequest(route.Method, route.Path, strings.NewReader(`{"code":"more-than-sixteen-bytes"}`))
	response := httptest.NewRecorder()
	gateway.Handler(route)(response, request)
	assertGatewayError(t, response, http.StatusRequestEntityTooLarge, "BODY_TOO_LARGE")
	select {
	case <-observations:
		t.Fatal("oversized request reached RPC")
	default:
	}

	gateway.MaxBytes = 65536
	gateway.ServiceToken = "wrong-service-token"
	request = httptest.NewRequest(route.Method, route.Path, strings.NewReader(`{}`))
	request.Header.Set("Idempotency-Key", "login-1")
	response = httptest.NewRecorder()
	gateway.Handler(route)(response, request)
	assertGatewayError(t, response, http.StatusUnauthorized, "UNAUTHENTICATED")
	select {
	case <-observations:
		t.Fatal("invalid service credential reached the business handler")
	default:
	}
}
