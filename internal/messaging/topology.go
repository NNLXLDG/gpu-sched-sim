package messaging

import (
	"fmt"
	"strings"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type Topology struct {
	Prefix          string
	Exchange        string
	MainQueue       string
	RetryQueue      string
	DLX             string
	DLQ             string
	MainRoutingKey  string
	RetryRoutingKey string
	DeadRoutingKey  string
	RetryTTL        time.Duration
	WakeExchange    string
	WakeQueue       string
	WakeRoutingKey  string
}

// DefaultTopologyPrefix keeps default exchanges and queues isolated from other
// applications sharing the same RabbitMQ virtual host.
const DefaultTopologyPrefix = "gpu_sched_sim"

func NewTopology(prefix string) Topology {
	const (
		exchange        = "analysis"
		mainQueue       = "analysis.v1"
		retryQueue      = "analysis.retry.v1"
		dlx             = "dlx"
		dlq             = "analysis.dlq"
		mainRoutingKey  = "analysis.request"
		retryRoutingKey = "analysis.retry"
		deadRoutingKey  = "analysis.dead"
		wakeExchange    = "scheduler"
		wakeQueue       = "scheduler.wake.v1"
		wakeRoutingKey  = "scheduler.wake"
	)
	prefix = strings.TrimSuffix(strings.TrimSpace(prefix), ".")
	if prefix == "" {
		prefix = DefaultTopologyPrefix
	}
	qualify := func(name string) string {
		return prefix + "." + name
	}
	return Topology{
		Prefix:          prefix,
		Exchange:        qualify(exchange),
		MainQueue:       qualify(mainQueue),
		RetryQueue:      qualify(retryQueue),
		DLX:             qualify(dlx),
		DLQ:             qualify(dlq),
		MainRoutingKey:  mainRoutingKey,
		RetryRoutingKey: retryRoutingKey,
		DeadRoutingKey:  deadRoutingKey,
		RetryTTL:        5 * time.Second,
		WakeExchange:    qualify(wakeExchange),
		WakeQueue:       qualify(wakeQueue),
		WakeRoutingKey:  wakeRoutingKey,
	}
}

func (t Topology) Declare(channel *amqp.Channel) error {
	if t.RetryTTL <= 0 {
		t.RetryTTL = 5 * time.Second
	}
	if err := channel.ExchangeDeclare(t.Exchange, amqp.ExchangeDirect, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare analysis exchange: %w", err)
	}
	if err := channel.ExchangeDeclare(t.DLX, amqp.ExchangeDirect, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare dead-letter exchange: %w", err)
	}
	if err := channel.ExchangeDeclare(t.WakeExchange, amqp.ExchangeDirect, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare scheduler wake exchange: %w", err)
	}
	if _, err := channel.QueueDeclare(t.MainQueue, true, false, false, false, amqp.Table{
		"x-dead-letter-exchange":    t.DLX,
		"x-dead-letter-routing-key": t.DeadRoutingKey,
	}); err != nil {
		return fmt.Errorf("declare analysis queue: %w", err)
	}
	if _, err := channel.QueueDeclare(t.RetryQueue, true, false, false, false, amqp.Table{
		"x-message-ttl":             int32(t.RetryTTL / time.Millisecond),
		"x-dead-letter-exchange":    t.Exchange,
		"x-dead-letter-routing-key": t.MainRoutingKey,
	}); err != nil {
		return fmt.Errorf("declare retry queue: %w", err)
	}
	if _, err := channel.QueueDeclare(t.DLQ, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare dead-letter queue: %w", err)
	}
	if _, err := channel.QueueDeclare(t.WakeQueue, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare scheduler wake queue: %w", err)
	}
	if err := channel.QueueBind(t.MainQueue, t.MainRoutingKey, t.Exchange, false, nil); err != nil {
		return fmt.Errorf("bind analysis queue: %w", err)
	}
	if err := channel.QueueBind(t.RetryQueue, t.RetryRoutingKey, t.Exchange, false, nil); err != nil {
		return fmt.Errorf("bind retry queue: %w", err)
	}
	if err := channel.QueueBind(t.DLQ, t.DeadRoutingKey, t.DLX, false, nil); err != nil {
		return fmt.Errorf("bind dead-letter queue: %w", err)
	}
	if err := channel.QueueBind(t.WakeQueue, t.WakeRoutingKey, t.WakeExchange, false, nil); err != nil {
		return fmt.Errorf("bind scheduler wake queue: %w", err)
	}
	return nil
}
