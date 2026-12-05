package transport

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

const inboxTopicPrefix = "dating:inbox:"
const inboxControlTopic = inboxTopicPrefix + "gateway:control"

var errDeliveryUnavailable = errors.New("inbox delivery unavailable")

// inboxWakeups keeps one Redis connection per gateway and subscribes only to
// users with an active local socket. The durable inbox carries the messages.
type inboxWakeups struct {
	mu    sync.Mutex
	epoch *inboxSubscriptionEpoch
}

type inboxSubscriptionEpoch struct {
	pub     *redis.PubSub
	context context.Context
	users   map[string]*inboxSubscription
}

type inboxSubscription struct {
	ready   chan struct{}
	sockets map[*inboxWatch]struct{}
}

type inboxWatch struct {
	wake    chan struct{}
	changed chan string
	epoch   context.Context
	remove  func()
}

func (b *inboxWakeups) run(ctx context.Context, client redis.UniversalClient) {
	for ctx.Err() == nil {
		b.receive(ctx, client)
		retry := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
		case <-retry.C:
		}
		retry.Stop()
	}
}

func (b *inboxWakeups) receive(ctx context.Context, client redis.UniversalClient) {
	pub := client.Subscribe(ctx)
	defer pub.Close()
	stop := context.AfterFunc(ctx, func() { _ = pub.Close() })
	defer stop()
	if err := pub.Subscribe(ctx, inboxControlTopic); err != nil {
		return
	}
	frame, err := pub.ReceiveTimeout(ctx, 5*time.Second)
	ack, ok := frame.(*redis.Subscription)
	if err != nil || !ok || ack.Kind != "subscribe" || ack.Channel != inboxControlTopic {
		return
	}

	epochContext, cancel := context.WithCancel(ctx)
	epoch := &inboxSubscriptionEpoch{
		pub: pub, context: epochContext, users: make(map[string]*inboxSubscription),
	}
	b.mu.Lock()
	b.epoch = epoch
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		b.epoch = nil
		cancel()
		b.mu.Unlock()
	}()

	// A failed receive invalidates all established subscriptions. This also
	// catches an automatic Redis reconnect once it re-acknowledges channels.
	wait := 20 * time.Second
	for ctx.Err() == nil {
		frame, err := pub.ReceiveTimeout(ctx, wait)
		if err != nil {
			var timeout net.Error
			if wait == 20*time.Second && errors.As(err, &timeout) && timeout.Timeout() {
				if err := pub.Ping(ctx); err == nil {
					wait = 5 * time.Second
					continue
				}
			}
			return
		}
		wait = 20 * time.Second
		if !b.handle(ctx, epoch, frame) {
			return
		}
	}
}

func (b *inboxWakeups) handle(ctx context.Context, epoch *inboxSubscriptionEpoch, frame any) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch frame := frame.(type) {
	case *redis.Subscription:
		if frame.Kind != "subscribe" {
			return true
		}
		state := epoch.users[frame.Channel]
		if state == nil {
			return false
		}
		select {
		case <-state.ready:
			return false
		default:
			close(state.ready)
		}
		if len(state.sockets) == 0 {
			delete(epoch.users, frame.Channel)
			return epoch.pub.Unsubscribe(ctx, frame.Channel) == nil
		}
	case *redis.Message:
		state := epoch.users[frame.Channel]
		if state == nil {
			return true
		}
		for watch := range state.sockets {
			if frame.Payload == "" {
				select {
				case watch.wake <- struct{}{}:
				default:
				}
				continue
			}
			select {
			case watch.changed <- frame.Payload:
			default:
				// Coalesce several changes into one refresh of the inbox.
				select {
				case <-watch.changed:
				default:
				}
				watch.changed <- ""
			}
		}
	}
	return true
}

func (b *inboxWakeups) watch(ctx context.Context, user string) (*inboxWatch, error) {
	if !validIdentifier(user) {
		return nil, errDeliveryUnavailable
	}
	topic := inboxTopicPrefix + user
	b.mu.Lock()
	epoch := b.epoch
	if epoch == nil {
		b.mu.Unlock()
		return nil, errDeliveryUnavailable
	}
	state := epoch.users[topic]
	if state == nil {
		if err := epoch.pub.Subscribe(ctx, topic); err != nil {
			b.mu.Unlock()
			_ = epoch.pub.Close()
			return nil, errDeliveryUnavailable
		}
		state = &inboxSubscription{ready: make(chan struct{}), sockets: make(map[*inboxWatch]struct{})}
		epoch.users[topic] = state
	}
	watch := &inboxWatch{wake: make(chan struct{}, 1), changed: make(chan string, 1), epoch: epoch.context}
	state.sockets[watch] = struct{}{}
	b.mu.Unlock()

	watch.remove = func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		delete(state.sockets, watch)
		if b.epoch != epoch || len(state.sockets) > 0 {
			return
		}
		select {
		case <-state.ready:
			delete(epoch.users, topic)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if err := epoch.pub.Unsubscribe(ctx, topic); err != nil {
				_ = epoch.pub.Close()
			}
		default:
			// Keep pre-ack entries until Redis confirms subscription so
			// a second socket cannot confuse an old ack with a new one.
		}
	}
	select {
	case <-state.ready:
		return watch, nil
	case <-epoch.context.Done():
	case <-ctx.Done():
	}
	watch.remove()
	return nil, errDeliveryUnavailable
}
