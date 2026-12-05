package transport

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	commonv1 "github.com/99xiangqin/dating-shared/gen/dating/common/v1"
	inboxv1 "github.com/99xiangqin/dating-shared/gen/dating/inbox/v1"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"google.golang.org/grpc"
)

type testInboxDeliveryClient struct {
	inboxv1.InboxServiceClient
	acknowledged chan *inboxv1.AckDeliveryRequest
}

func (c testInboxDeliveryClient) AckDelivery(ctx context.Context, request *inboxv1.AckDeliveryRequest, _ ...grpc.CallOption) (*inboxv1.AckDeliveryResponse, error) {
	c.acknowledged <- request
	return &inboxv1.AckDeliveryResponse{DeliverySequence: request.GetDeliverySequence()}, nil
}

func TestWebSocketInboxRetransmitsUnacknowledgedMessage(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*inboxAckTimeout)
	defer cancel()
	acks := make(chan uint64, 1)
	backend := testInboxDeliveryClient{acknowledged: make(chan *inboxv1.AckDeliveryRequest, 1)}
	delivery := &inboxv1.Delivery{
		Sequence:       10,
		ConversationId: "conversation",
		Message:        &commonv1.ChatMessage{MessageId: "message", ConversationId: "conversation", Sequence: 2},
	}
	finished := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		connection, err := websocket.Accept(w, r, nil)
		if err != nil {
			finished <- err
			return
		}
		defer connection.CloseNow()
		finished <- pushInboxBatch(ctx, connection, backend, "device", acks, []*inboxv1.Delivery{delivery})
	}))
	defer server.Close()
	connection := dialTestSocket(t, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
	var pushed outboxSocketFrame
	for range 2 {
		if err := wsjson.Read(ctx, connection, &pushed); err != nil {
			t.Fatal(err)
		}
		if pushed.Type != "chat.message" || pushed.DeliverySequence != "10" || !strings.Contains(string(pushed.Message), `"messageId":"message"`) {
			t.Fatalf("unexpected push: %+v", pushed)
		}
	}
	acks <- 10
	select {
	case ack := <-backend.acknowledged:
		if ack.GetDeviceId() != "device" || ack.GetDeliverySequence() != 10 {
			t.Fatalf("unexpected persisted acknowledgement: %v", ack)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
}
