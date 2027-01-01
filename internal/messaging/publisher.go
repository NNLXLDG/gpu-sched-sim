package messaging

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type Publisher struct {
	mu       sync.Mutex
	conn     *amqp.Connection
	channel  *amqp.Channel
	confirms <-chan amqp.Confirmation
	closed   bool
}

func dialRabbit(url string) (*amqp.Connection, error) {
	connection, err := amqp.DialConfig(url, amqp.Config{
		Heartbeat: 10 * time.Second,
		Locale:    "en_US",
	})
	if err != nil {
		return nil, fmt.Errorf("dial RabbitMQ: %w", err)
	}
	return connection, nil
}

func OpenPublisher(url string, topology Topology) (*Publisher, error) {
	connection, err := dialRabbit(url)
	if err != nil {
		return nil, err
	}
	channel, err := connection.Channel()
	if err != nil {
		_ = connection.Close()
		return nil, fmt.Errorf("open publisher channel: %w", err)
	}
	if err := topology.Declare(channel); err != nil {
		_ = channel.Close()
		_ = connection.Close()
		return nil, err
	}
	if err := channel.Confirm(false); err != nil {
		_ = channel.Close()
		_ = connection.Close()
		return nil, fmt.Errorf("enable publisher confirms: %w", err)
	}
	confirms := channel.NotifyPublish(make(chan amqp.Confirmation, 1))
	return &Publisher{conn: connection, channel: channel, confirms: confirms}, nil
}

func (p *Publisher) Publish(ctx context.Context, exchange, routingKey string, message amqp.Publishing) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.channel == nil {
		return errors.New("publisher is closed")
	}
	if err := p.channel.PublishWithContext(ctx, exchange, routingKey, false, false, message); err != nil {
		return fmt.Errorf("publish message: %w", err)
	}
	select {
	case confirmation, ok := <-p.confirms:
		if !ok {
			return errors.New("publisher confirmation channel closed")
		}
		if !confirmation.Ack {
			return errors.New("RabbitMQ negatively acknowledged the publish")
		}
		return nil
	case <-ctx.Done():
		p.closeLocked()
		return ctx.Err()
	}
}

func (p *Publisher) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	var firstErr error
	if p.channel != nil {
		if err := p.channel.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if p.conn != nil {
		if err := p.conn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (p *Publisher) closeLocked() {
	if p.closed {
		return
	}
	p.closed = true
	if p.channel != nil {
		_ = p.channel.Close()
	}
	if p.conn != nil {
		_ = p.conn.Close()
	}
}
