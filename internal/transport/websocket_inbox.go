package transport

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	inboxv1 "github.com/99xiangqin/dating-shared/gen/dating/inbox/v1"
	"github.com/coder/websocket"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/encoding/protojson"
)

const inboxBatchSize = 32
const inboxAckTimeout = 5 * time.Second
const inboxDeliveryAttempts = 3

type inboundSocketFrame struct {
	socketCommand
	DeliverySequence string `json:"delivery_sequence,omitempty"`
}

type outboxSocketFrame struct {
	Type             string          `json:"type"`
	DeliverySequence string          `json:"delivery_sequence,omitempty"`
	ConversationID   string          `json:"conversationId,omitempty"`
	Message          json.RawMessage `json:"message,omitempty"`
}

func pushInbox(ctx context.Context, connection *websocket.Conn, backend inboxv1.InboxServiceClient, watch *inboxWatch, device string, acks <-chan uint64) error {
	for {
		select {
		case conversation := <-watch.changed:
			if err := writeSocketJSON(ctx, connection, outboxSocketFrame{Type: "inbox.changed", ConversationID: conversation}); err != nil {
				return err
			}
		default:
		}
		query, stop := context.WithTimeout(ctx, 3*time.Second)
		response, err := backend.ListDeliveries(query, &inboxv1.ListDeliveriesRequest{DeviceId: device, Limit: inboxBatchSize})
		stop()
		if err != nil {
			return err
		}
		if len(response.GetDeliveries()) == 0 {
			if err := waitInboxWakeup(ctx, connection, watch, acks); err != nil {
				return err
			}
			continue
		}
		if err := pushInboxBatch(ctx, connection, backend, device, acks, response.GetDeliveries()); err != nil {
			return err
		}
	}
}

func waitInboxWakeup(ctx context.Context, connection *websocket.Conn, watch *inboxWatch, acks <-chan uint64) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-watch.wake:
			return nil
		case conversation := <-watch.changed:
			if err := writeSocketJSON(ctx, connection, outboxSocketFrame{Type: "inbox.changed", ConversationID: conversation}); err != nil {
				return err
			}
		case <-acks:
			// A retransmission can result in a duplicate ACK.
		}
	}
}

func pushInboxBatch(ctx context.Context, connection *websocket.Conn, backend inboxv1.InboxServiceClient, device string, acks <-chan uint64, deliveries []*inboxv1.Delivery) error {
	last := deliveries[len(deliveries)-1].GetSequence()
	for attempt := 0; attempt < inboxDeliveryAttempts; attempt++ {
		for _, delivery := range deliveries {
			frame := outboxSocketFrame{
				Type:             "inbox.changed",
				DeliverySequence: strconv.FormatUint(delivery.GetSequence(), 10),
				ConversationID:   delivery.GetConversationId(),
			}
			if message := delivery.GetMessage(); message != nil {
				frame.Type = "chat.message"
				value, err := protojson.Marshal(message)
				if err != nil {
					return err
				}
				frame.Message = value
			}
			if err := writeSocketJSON(ctx, connection, frame); err != nil {
				return err
			}
		}

		acknowledged, err := waitInboxAck(ctx, acks, deliveries[0].GetSequence(), last)
		if err != nil {
			return err
		}
		if acknowledged == 0 {
			continue
		}
		ackContext, stop := context.WithTimeout(ctx, 3*time.Second)
		_, err = backend.AckDelivery(ackContext, &inboxv1.AckDeliveryRequest{DeviceId: device, DeliverySequence: acknowledged})
		stop()
		// If only a prefix was acknowledged, the outer loop loads the
		// remaining records from the durable cursor.
		return err
	}
	return errors.New("inbox acknowledgement timed out")
}

func waitInboxAck(ctx context.Context, acks <-chan uint64, first, last uint64) (uint64, error) {
	timer := time.NewTimer(inboxAckTimeout)
	defer timer.Stop()
	var highest uint64
	for highest < last {
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-timer.C:
			return highest, nil
		case received := <-acks:
			if received > last {
				return 0, errors.New("inbox acknowledgement exceeds sent sequence")
			}
			if received >= first && received > highest {
				highest = received
			}
		}
	}
	return highest, nil
}

func (s *WebSocketGateway) deliveryContext(ctx context.Context, user string) context.Context {
	return metadata.NewOutgoingContext(ctx, metadata.Pairs(
		"x-service-token", s.gateway.ServiceToken,
		"x-user-id", user,
		"x-request-id", newID(),
	))
}
