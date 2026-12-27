package coord

import (
	"context"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"
)

// AnyType is the wake-up payload meaning "jobs of some type may be ready".
const AnyType = "*"

// Notifier announces "a job of type T just became claimable" over Redis
// pub/sub, and delivers those announcements to a callback.
//
// Pub/sub is fire-and-forget: a message published while a subscriber is
// disconnected is gone. That is acceptable only because a wake-up is a hint
// ("look now"), never the job itself: the job is in PostgreSQL, and the
// worker's fallback poll finds it if the hint is lost.
type Notifier struct {
	rdb     *redis.Client
	channel string
	log     *slog.Logger
}

func NewNotifier(rdb *redis.Client, prefix string, log *slog.Logger) *Notifier {
	return &Notifier{rdb: rdb, channel: prefix + "jobs:ready", log: log.With("component", "notifier")}
}

// notifyTimeout bounds a publish. Callers are on hot paths (an API request,
// a worker releasing a job); a hint is not worth waiting for.
const notifyTimeout = 250 * time.Millisecond

// Notify publishes a wake-up for jobType. Call it only after the change is
// committed in PostgreSQL: a worker woken earlier would look, find nothing,
// and go back to sleep. Errors are logged at debug level and dropped.
func (n *Notifier) Notify(ctx context.Context, jobType string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), notifyTimeout)
	defer cancel()
	if err := n.rdb.Publish(ctx, n.channel, jobType).Err(); err != nil {
		n.log.Debug("wake-up not published (workers will find the job by polling)", "type", jobType, "err", err)
	}
}

// Listen calls onReady for every wake-up until ctx is cancelled. Each time
// the subscription is (re)established it also calls onReady(AnyType):
// messages published while we were disconnected were lost, so the safe
// assumption after a reconnect is "something may be waiting".
func (n *Notifier) Listen(ctx context.Context, onReady func(jobType string)) {
	ps := n.rdb.Subscribe(ctx, n.channel)
	defer ps.Close()
	backoff := 100 * time.Millisecond
	connected := false
	for ctx.Err() == nil {
		// Receive reconnects and resubscribes by itself after an error;
		// the first reply after that is a *redis.Subscription.
		msg, err := ps.ReceiveTimeout(ctx, time.Minute)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if isTimeout(err) {
				continue // idle minute; Receive also pings to keep the connection healthy
			}
			if connected {
				n.log.Warn("wake-up subscription lost; workers fall back to polling until it is back", "err", err)
				connected = false
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			backoff = min(2*backoff, 5*time.Second)
			continue
		}
		switch m := msg.(type) {
		case *redis.Subscription:
			if m.Kind == "subscribe" {
				n.log.Info("subscribed to wake-ups", "channel", m.Channel)
				connected, backoff = true, 100*time.Millisecond
				onReady(AnyType)
			}
		case *redis.Message:
			onReady(m.Payload)
		}
	}
}

func isTimeout(err error) bool {
	type timeout interface{ Timeout() bool }
	t, ok := err.(timeout)
	return ok && t.Timeout()
}
