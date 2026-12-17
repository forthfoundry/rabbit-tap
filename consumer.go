package main

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// rawEvent is a message as it came off the wire, before it is stored.
type rawEvent struct {
	receivedAt  time.Time
	exchange    string
	routingKey  string
	contentType string
	body        []byte // as stored: cut to MAX_BODY_BYTES
	size        int    // the body's size as received
	truncated   bool
	preview     string

	// Where to acknowledge it once it is stored.
	acker amqp.Acknowledger
	tag   uint64
}

const firehoseExchange = "amq.rabbitmq.trace"

// runConsumer keeps a connection open, reconnecting with backoff, until ctx ends.
func runConsumer(ctx context.Context, cfg config, out chan<- rawEvent) {
	backoff := time.Second
	for ctx.Err() == nil {
		started := time.Now()
		err := consumeOnce(ctx, cfg, out)
		if ctx.Err() != nil {
			return
		}
		// A connection that lived a while resets the backoff.
		if time.Since(started) > time.Minute {
			backoff = time.Second
		}
		slog.Warn("rabbitmq disconnected; retrying", "err", err, "in", backoff.String())
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 30*time.Second)
	}
}

func consumeOnce(ctx context.Context, cfg config, out chan<- rawEvent) error {
	conn, err := amqp.DialConfig(cfg.rabbitURL, amqp.Config{
		Heartbeat:  10 * time.Second,
		Properties: amqp.Table{"connection_name": "rabbit-tap"},
	})
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("channel: %w", err)
	}
	defer ch.Close()

	// A named, durable queue that outlives the connection, so messages published while
	// rabbit-tap is down or restarting wait for it. x-expires has RabbitMQ delete the queue once
	// it has had no consumer for that long, so an abandoned queue cleans itself up. x-max-length
	// bounds how much it can hold meanwhile: past that, the oldest messages are dropped.
	q, err := ch.QueueDeclare(cfg.queueName, true, false, false, false, amqp.Table{
		"x-queue-type": "classic",
		"x-expires":    int64(cfg.queueExpires / time.Millisecond),
		"x-max-length": int64(cfg.queueMaxLength),
		"x-overflow":   "drop-head",
	})
	if err != nil {
		return fmt.Errorf("declare queue %q (if its arguments changed, delete it or set RABBITMQ_QUEUE to a new name): %w", cfg.queueName, err)
	}
	// Exchanges are declared by their publishers when they first connect, so some may not exist
	// yet. Those are skipped, and retried every minute, rather than holding up the rest.
	pending := bindAll(conn, q.Name, cfg.taps)

	// Messages are acknowledged only after they are committed to SQLite (see runWriter), so a
	// crash re-delivers rather than loses them. The prefetch bounds how many are in flight.
	if err := ch.Qos(1000, 0, false); err != nil {
		return fmt.Errorf("qos: %w", err)
	}

	// An exclusive consumer: a second rabbit-tap on the same queue is refused (and retries)
	// instead of silently taking half the messages.
	deliveries, err := ch.Consume(q.Name, "rabbit-tap", false, true, false, false, nil)
	if err != nil {
		return fmt.Errorf("consume: %w", err)
	}
	slog.Info("rabbitmq connected", "queue", q.Name, "waiting", q.Messages,
		"bound", len(cfg.taps)-len(pending), "pending", len(pending))

	closed := conn.NotifyClose(make(chan *amqp.Error, 1))
	retry := time.NewTicker(time.Minute)
	defer retry.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-retry.C:
			if len(pending) > 0 {
				pending = bindAll(conn, q.Name, pending)
				if len(pending) == 0 {
					slog.Info("all exchanges bound")
				}
			}
		case e := <-closed:
			return fmt.Errorf("connection closed: %v", e)
		case d, ok := <-deliveries:
			if !ok {
				return fmt.Errorf("delivery channel closed")
			}
			// The preview is made here rather than by the writer: it is most of the work of storing
			// an event, and here it runs alongside the writer's SQLite work instead of before it.
			ev := toRawEvent(d)
			ev.prepare(cfg.maxBodyBytes)
			select {
			case out <- ev:
			case <-ctx.Done():
				return nil
			}
		}
	}
}

// bindAll binds the queue to each tap and returns the ones that failed, to retry later. Each
// bind gets its own channel, because a failed bind (such as a 404 for a missing exchange) closes
// the channel it was made on.
func bindAll(conn *amqp.Connection, queue string, taps []tap) []tap {
	var failed []tap
	for _, t := range taps {
		if err := bindOne(conn, queue, t); err != nil {
			slog.Warn("exchange not bound; retrying every minute", "exchange", t.exchange, "key", t.bindingKey, "err", err)
			failed = append(failed, t)
		} else {
			slog.Debug("bound", "exchange", t.exchange)
		}
	}
	return failed
}

func bindOne(conn *amqp.Connection, queue string, t tap) error {
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()
	return ch.QueueBind(queue, t.bindingKey, t.exchange, false, nil)
}

func toRawEvent(d amqp.Delivery) rawEvent {
	ev := rawEvent{
		receivedAt:  time.Now(),
		exchange:    d.Exchange,
		routingKey:  d.RoutingKey,
		contentType: d.ContentType,
		body:        d.Body,
		acker:       d.Acknowledger,
		tag:         d.DeliveryTag,
	}
	// Firehose messages describe another message: the real exchange and routing
	// key are in the headers, and the routing key is "publish.<exchange>".
	if d.Exchange == firehoseExchange {
		if name, ok := d.Headers["exchange_name"].(string); ok {
			ev.exchange = name
			if ev.exchange == "" {
				ev.exchange = "(default)"
			}
		}
		if keys, ok := d.Headers["routing_keys"].([]interface{}); ok && len(keys) > 0 {
			if k, ok := keys[0].(string); ok {
				ev.routingKey = k
			}
		}
		if props, ok := d.Headers["properties"].(amqp.Table); ok {
			if ct, ok := props["content_type"].(string); ok {
				ev.contentType = ct
			}
		}
	}
	return ev
}

// prepare cuts the body to maxBody, recording its size as received, and makes its preview.
func (r *rawEvent) prepare(maxBody int) {
	r.size = len(r.body)
	if len(r.body) > maxBody {
		r.body, r.truncated = r.body[:maxBody], true
	}
	r.preview = makePreview(r.body)
}
