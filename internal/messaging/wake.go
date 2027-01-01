package messaging

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
)

// WakeConsumer receives coalescible scheduler wake hints. The callback only
// needs to notify the local scheduler; all durable checks happen when the
// allocator rereads MySQL. Manual Ack is used so a crash before notification
// leaves the hint available for redelivery.
type WakeConsumer struct {
	url      string
	topology Topology
	onWake   func()
	logger   *slog.Logger
}

func NewWakeConsumer(
	url string,
	topology Topology,
	onWake func(),
	logger *slog.Logger,
) *WakeConsumer {
	if logger == nil {
		logger = slog.Default()
	}
	return &WakeConsumer{url: url, topology: topology, onWake: onWake, logger: logger}
}

func (c *WakeConsumer) Run(ctx context.Context) error {
	connection, err := dialRabbit(c.url)
	if err != nil {
		return err
	}
	defer connection.Close()
	channel, err := connection.Channel()
	if err != nil {
		return fmt.Errorf("open scheduler wake channel: %w", err)
	}
	defer channel.Close()
	if err := c.topology.Declare(channel); err != nil {
		return err
	}
	if err := channel.Qos(1, 0, false); err != nil {
		return fmt.Errorf("set scheduler wake prefetch: %w", err)
	}
	deliveries, err := channel.ConsumeWithContext(
		ctx, c.topology.WakeQueue, "", false, false, false, false, nil,
	)
	if err != nil {
		return fmt.Errorf("consume scheduler wake queue: %w", err)
	}
	for {
		select {
		case <-ctx.Done():
			// Let ConsumeWithContext cancel the consumer and close the
			// delivery channel before deferred Channel.Close runs.
			for range deliveries {
			}
			return nil
		case delivery, ok := <-deliveries:
			if !ok {
				if ctx.Err() != nil {
					return nil
				}
				return errors.New("scheduler wake delivery channel closed")
			}
			if c.onWake != nil {
				c.onWake()
			}
			if err := delivery.Ack(false); err != nil {
				return fmt.Errorf("ack scheduler wake: %w", err)
			}
		}
	}
}
