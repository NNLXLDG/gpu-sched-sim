package messaging

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	mysqlstore "github.com/NNXLDG/gpu-sched-sim/internal/store/mysql"
)

type Relay struct {
	store        *mysqlstore.Store
	url          string
	topology     Topology
	pollInterval time.Duration
	batchSize    int
	logger       *slog.Logger
}

func NewRelay(
	store *mysqlstore.Store,
	url string,
	topology Topology,
	pollInterval time.Duration,
	batchSize int,
	logger *slog.Logger,
) *Relay {
	if pollInterval <= 0 {
		pollInterval = time.Second
	}
	if batchSize <= 0 {
		batchSize = 50
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Relay{
		store: store, url: url, topology: topology,
		pollInterval: pollInterval, batchSize: batchSize, logger: logger,
	}
}

func (r *Relay) Run(ctx context.Context) {
	for ctx.Err() == nil {
		publisher, err := OpenPublisher(r.url, r.topology)
		if err != nil {
			r.logger.Error("open RabbitMQ publisher", "error", err)
			if !wait(ctx, r.pollInterval) {
				return
			}
			continue
		}
		err = r.runWithPublisher(ctx, publisher)
		_ = publisher.Close()
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			r.logger.Error("outbox relay disconnected", "error", err)
		}
		if !wait(ctx, r.pollInterval) {
			return
		}
	}
}

func (r *Relay) runWithPublisher(ctx context.Context, publisher *Publisher) error {
	for ctx.Err() == nil {
		published, err := r.ProcessOnce(ctx, publisher)
		if err != nil {
			return err
		}
		if published == 0 {
			if !wait(ctx, r.pollInterval) {
				return nil
			}
		}
	}
	return nil
}

// ProcessOnce reads pending outbox rows, publishes them with confirms, and
// updates each row in a separate short statement. No DB transaction spans the
// RabbitMQ publish.
func (r *Relay) ProcessOnce(ctx context.Context, publisher *Publisher) (int, error) {
	messages, err := r.store.PendingOutbox(ctx, r.batchSize)
	if err != nil {
		return 0, err
	}
	published := 0
	for _, message := range messages {
		if err := ctx.Err(); err != nil {
			return published, err
		}
		envelope := amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			MessageId:    message.MessageID,
			Timestamp:    time.Now().UTC(),
			AppId:        "gpu-sched-sim-relay",
			Body:         message.Payload,
		}
		if err := publisher.Publish(ctx, r.topology.Exchange, message.RoutingKey, envelope); err != nil {
			_ = r.store.MarkOutboxFailed(ctx, message.ID, message.Attempts, err.Error())
			return published, fmt.Errorf("publish outbox message %d: %w", message.ID, err)
		}
		if err := r.store.MarkOutboxPublished(ctx, message.ID); err != nil {
			return published, err
		}
		published++
	}
	return published, nil
}

func wait(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
