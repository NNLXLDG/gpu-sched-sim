package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type Outcome int

const (
	OutcomeAck Outcome = iota
	OutcomeAckAndWake
	OutcomeRetry
	OutcomeReject
)

type Inbound struct {
	Body       []byte
	MessageID  string
	RetryCount int
}

type Handler interface {
	Handle(ctx context.Context, message Inbound) Outcome
}

type Consumer struct {
	url        string
	topology   Topology
	handler    Handler
	prefetch   int
	maxRetries int
	logger     *slog.Logger
}

func NewConsumer(
	url string,
	topology Topology,
	handler Handler,
	prefetch int,
	maxRetries int,
	logger *slog.Logger,
) *Consumer {
	if prefetch <= 0 {
		prefetch = 1
	}
	if maxRetries <= 0 {
		maxRetries = 5
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Consumer{
		url: url, topology: topology, handler: handler,
		prefetch: prefetch, maxRetries: maxRetries, logger: logger,
	}
}

func (c *Consumer) Run(ctx context.Context) error {
	connection, err := dialRabbit(c.url)
	if err != nil {
		return err
	}
	defer connection.Close()
	channel, err := connection.Channel()
	if err != nil {
		return fmt.Errorf("open consumer channel: %w", err)
	}
	defer channel.Close()
	if err := c.topology.Declare(channel); err != nil {
		return err
	}
	if err := channel.Qos(c.prefetch, 0, false); err != nil {
		return fmt.Errorf("set consumer prefetch: %w", err)
	}
	retryPublisher, err := OpenPublisher(c.url, c.topology)
	if err != nil {
		return err
	}
	defer retryPublisher.Close()
	deliveries, err := channel.ConsumeWithContext(
		ctx, c.topology.MainQueue, "", false, false, false, false, nil,
	)
	if err != nil {
		return fmt.Errorf("consume analysis queue: %w", err)
	}
	for {
		select {
		case <-ctx.Done():
			// ConsumeWithContext cancels the AMQP consumer and closes the
			// delivery channel. Drain it before the deferred Channel.Close so
			// the library's cancellation goroutine and this goroutine do not
			// race to close the same channel.
			for range deliveries {
			}
			return nil
		case delivery, ok := <-deliveries:
			if !ok {
				if ctx.Err() != nil {
					return nil
				}
				return errors.New("analysis delivery channel closed")
			}
			if err := c.handleDelivery(ctx, delivery, retryPublisher); err != nil {
				return err
			}
		}
	}
}

func (c *Consumer) handleDelivery(
	ctx context.Context,
	delivery amqp.Delivery,
	retryPublisher *Publisher,
) error {
	inbound := Inbound{
		Body:       delivery.Body,
		MessageID:  delivery.MessageId,
		RetryCount: retryCount(delivery.Headers),
	}
	outcome := c.handler.Handle(ctx, inbound)
	switch outcome {
	case OutcomeAck:
		if err := delivery.Ack(false); err != nil {
			return fmt.Errorf("ack analysis delivery: %w", err)
		}
		return nil
	case OutcomeAckAndWake:
		// The analysis result is already committed. A wake is a fast-path hint;
		// if publishing it fails, still Ack and let the API's low-frequency
		// allocation recovery scan find the new WAITING task.
		if err := c.publishWake(ctx, retryPublisher, delivery.MessageId); err != nil {
			c.logger.Error("publish scheduler wake failed; relying on recovery scan", "error", err, "message_id", delivery.MessageId)
		}
		if err := delivery.Ack(false); err != nil {
			return fmt.Errorf("ack analysis delivery: %w", err)
		}
		return nil
	case OutcomeReject:
		if err := delivery.Nack(false, false); err != nil {
			return fmt.Errorf("reject analysis delivery: %w", err)
		}
		return nil
	case OutcomeRetry:
		if inbound.RetryCount >= c.maxRetries {
			if err := delivery.Nack(false, false); err != nil {
				return fmt.Errorf("dead-letter analysis delivery: %w", err)
			}
			return nil
		}
		headers := cloneTable(delivery.Headers)
		headers["x-retry-count"] = int32(inbound.RetryCount + 1)
		retry := amqp.Publishing{
			Headers:       headers,
			ContentType:   delivery.ContentType,
			DeliveryMode:  amqp.Persistent,
			CorrelationId: delivery.CorrelationId,
			MessageId:     delivery.MessageId,
			Timestamp:     delivery.Timestamp,
			Type:          delivery.Type,
			AppId:         "gpu-sched-sim-analyzer",
			Body:          delivery.Body,
		}
		if err := retryPublisher.Publish(ctx, c.topology.Exchange, c.topology.RetryRoutingKey, retry); err != nil {
			return fmt.Errorf("publish analysis retry: %w", err)
		}
		if err := delivery.Ack(false); err != nil {
			return fmt.Errorf("ack analysis delivery after retry publish: %w", err)
		}
		return nil
	default:
		c.logger.Error("unknown analysis handler outcome", "outcome", int(outcome))
		if err := delivery.Nack(false, false); err != nil {
			return fmt.Errorf("reject analysis delivery: %w", err)
		}
		return nil
	}
}

func (c *Consumer) publishWake(ctx context.Context, publisher *Publisher, analysisMessageID string) error {
	body, err := json.Marshal(map[string]any{
		"reason":              "analysis_enqueued",
		"analysis_message_id": analysisMessageID,
		"published_at":        time.Now().UTC(),
	})
	if err != nil {
		return fmt.Errorf("encode scheduler wake: %w", err)
	}
	wake := amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Timestamp:    time.Now().UTC(),
		AppId:        "gpu-sched-sim-analyzer",
		Body:         body,
	}
	if err := publisher.Publish(ctx, c.topology.WakeExchange, c.topology.WakeRoutingKey, wake); err != nil {
		return err
	}
	return nil
}

func retryCount(headers amqp.Table) int {
	if headers == nil {
		return 0
	}
	switch value := headers["x-retry-count"].(type) {
	case int:
		return value
	case int8:
		return int(value)
	case int16:
		return int(value)
	case int32:
		return int(value)
	case int64:
		return int(value)
	case uint8:
		return int(value)
	case uint16:
		return int(value)
	case uint32:
		return int(value)
	case uint64:
		return int(value)
	case float64:
		return int(value)
	case string:
		parsed, _ := strconv.Atoi(value)
		return parsed
	default:
		return 0
	}
}

func cloneTable(source amqp.Table) amqp.Table {
	target := make(amqp.Table, len(source)+1)
	for key, value := range source {
		target[key] = value
	}
	return target
}
