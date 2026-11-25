package watermark

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"tagweir/internal/ledger"
)

type Broker struct {
	URL   string
	Queue string
}

type channel struct {
	connection *amqp.Connection
	*amqp.Channel
}

func (c channel) close() {
	_ = c.Channel.Close()
	_ = c.connection.Close()
}

func (b Broker) connect(ctx context.Context) (channel, error) {
	dialer := net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}
	conn, err := amqp.DialConfig(b.URL, amqp.Config{
		Heartbeat: 10 * time.Second,
		Dial: func(network, address string) (net.Conn, error) {
			transport, err := dialer.DialContext(ctx, network, address)
			if err != nil {
				return nil, err
			}
			if err := transport.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
				_ = transport.Close()
				return nil, err
			}
			return transport, nil
		},
	})
	if err != nil {
		return channel{}, err
	}
	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return channel{}, err
	}
	active := channel{connection: conn, Channel: ch}
	_, err = active.QueueDeclare(b.Queue, true, false, false, false, amqp.Table{"x-single-active-consumer": true})
	if err != nil {
		active.close()
		return channel{}, err
	}
	return active, nil
}

func (s *Store) RunPublisher(ctx context.Context, logger *slog.Logger, broker Broker, idle time.Duration) {
	reconnect(ctx, logger, "publisher", func() error {
		return s.publishLoop(ctx, broker, idle)
	})
}

func (s *Store) publishLoop(ctx context.Context, b Broker, idle time.Duration) error {
	ch, err := b.connect(ctx)
	if err != nil {
		return err
	}
	defer ch.close()
	if err := ch.Confirm(false); err != nil {
		return err
	}
	returned := ch.NotifyReturn(make(chan amqp.Return, 1))
	for ctx.Err() == nil {
		attempt, cancel := context.WithTimeout(ctx, 8*time.Second)
		published, err := s.PublishNext(attempt, func(ctx context.Context, out Outbound) error {
			return send(ctx, ch.Channel, returned, b.Queue, out)
		})
		cancel()
		if err != nil {
			return err
		}
		if !published {
			wait(ctx, idle)
		}
	}
	return nil
}

func send(ctx context.Context, ch *amqp.Channel, returned <-chan amqp.Return, queue string, out Outbound) error {
	confirmation, err := ch.PublishWithDeferredConfirmWithContext(ctx, "", queue, true, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		MessageId:    out.ID,
		Type:         Kind,
		Body:         out.Body,
	})
	if err != nil {
		return err
	}
	ok, err := confirmation.WaitContext(ctx)
	if err != nil {
		return err
	}
	select {
	case ret, open := <-returned:
		if !open {
			return errors.New("broker return listener closed during publish")
		}
		return fmt.Errorf("broker returned %s with code %d", ret.MessageId, ret.ReplyCode)
	default:
	}
	if !ok {
		return errors.New("broker did not confirm delivery")
	}
	return nil
}

func (s *Store) RunSubscriber(ctx context.Context, logger *slog.Logger, broker Broker, idle time.Duration, page int) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.runSubscriptions(ctx, logger, idle, page)
	}()
	reconnect(ctx, logger, "subscriber", func() error {
		return s.consumeLoop(ctx, logger, broker)
	})
	<-done
}

func (s *Store) consumeLoop(ctx context.Context, logger *slog.Logger, b Broker) error {
	ch, err := b.connect(ctx)
	if err != nil {
		return err
	}
	defer ch.close()
	if err := ch.Qos(16, 0, false); err != nil {
		return err
	}
	deliveries, err := ch.ConsumeWithContext(ctx, b.Queue, "", false, false, false, false, nil)
	if err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case msg, ok := <-deliveries:
			if !ok {
				return errors.New("broker delivery stream closed")
			}
			if err := s.receive(ctx, logger, msg); err != nil {
				return err
			}
		}
	}
}

func (s *Store) receive(ctx context.Context, logger *slog.Logger, msg amqp.Delivery) error {
	event, err := Decode(msg.Body)
	if err != nil || event.ID != msg.MessageId || msg.Type != Kind {
		logger.Warn("discarded an invalid tag envelope", "error", err)
		return msg.Reject(false)
	}
	attempt, cancel := context.WithTimeout(ctx, 8*time.Second)
	err = s.Ingest(attempt, event)
	cancel()
	switch {
	case ledger.IsCode(err, ledger.Conflict):
		logger.Warn("discarded an event without a matching outbox", "id", event.ID)
		return msg.Reject(false)
	case err != nil:
		// Closing the consumer channel puts this unacknowledged message back
		// on the durable queue, including if commit returned an unknown result.
		return err
	default:
		return msg.Ack(false)
	}
}

func (s *Store) runSubscriptions(ctx context.Context, logger *slog.Logger, idle time.Duration, page int) {
	for ctx.Err() == nil {
		round, cancel := context.WithTimeout(ctx, 8*time.Second)
		progress, err := s.AdvanceSubscription(round, page)
		cancel()
		if err != nil && ctx.Err() == nil {
			logger.Warn("subscriber receipt page failed", "error", err)
		}
		if !progress || err != nil {
			wait(ctx, idle)
		}
	}
}

func reconnect(ctx context.Context, logger *slog.Logger, role string, loop func() error) {
	for ctx.Err() == nil {
		if err := loop(); err != nil && ctx.Err() == nil {
			logger.Warn("broker loop reconnecting", "role", role, "error", err)
		}
		wait(ctx, time.Second)
	}
}

func wait(ctx context.Context, delay time.Duration) {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
	}
}
