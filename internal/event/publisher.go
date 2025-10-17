// file: backend/voice/internal/event/publisher.go
package event

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type Publisher struct {
	conn    *amqp.Connection
	channel *amqp.Channel
	uri     string
	mutex   sync.RWMutex
	closed  bool
	
	// Track connection state
	notifyClose chan *amqp.Error
	isConnected bool
}

func NewPublisher(url string) (*Publisher, error) {
	p := &Publisher{
		uri:         url,
		closed:      false,
		isConnected: false,
	}
	
	if err := p.connect(); err != nil {
		return nil, err
	}
	
	// Start connection monitor
	go p.monitorConnection()
	
	return p, nil
}

func (p *Publisher) connect() error {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	
	if p.closed {
		return fmt.Errorf("publisher is closed")
	}
	
	// Close existing connections if any
	if p.channel != nil {
		p.channel.Close()
	}
	if p.conn != nil {
		p.conn.Close()
	}
	
	conn, err := amqp.Dial(p.uri)
	if err != nil {
		return fmt.Errorf("failed to connect to RabbitMQ: %w", err)
	}
	
	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		return fmt.Errorf("failed to open channel: %w", err)
	}
	
	if err := ch.Confirm(false); err != nil {
		ch.Close()
		conn.Close()
		return fmt.Errorf("failed to enable publisher confirms: %w", err)
	}
	
	p.conn = conn
	p.channel = ch
	p.notifyClose = make(chan *amqp.Error, 1)
	p.channel.NotifyClose(p.notifyClose)
	p.isConnected = true
	
	log.Println("Successfully connected to RabbitMQ")
	return nil
}

// monitorConnection watches for connection failures and attempts reconnection
func (p *Publisher) monitorConnection() {
	for {
		p.mutex.RLock()
		if p.closed {
			p.mutex.RUnlock()
			return
		}
		notifyClose := p.notifyClose
		p.mutex.RUnlock()
		
		err := <-notifyClose
		if err != nil {
			log.Printf("RabbitMQ connection lost: %v. Attempting to reconnect...", err)
			p.mutex.Lock()
			p.isConnected = false
			p.mutex.Unlock()
			
			p.reconnectWithBackoff()
		}
	}
}

func (p *Publisher) reconnectWithBackoff() {
	backoff := time.Second
	maxBackoff := 30 * time.Second
	
	for {
		p.mutex.RLock()
		if p.closed {
			p.mutex.RUnlock()
			return
		}
		p.mutex.RUnlock()
		
		log.Printf("Attempting to reconnect to RabbitMQ...")
		if err := p.connect(); err != nil {
			log.Printf("Reconnection failed: %v. Retrying in %v...", err, backoff)
			time.Sleep(backoff)
			
			// Exponential backoff
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
		} else {
			log.Println("Successfully reconnected to RabbitMQ")
			return
		}
	}
}

func (p *Publisher) isHealthy() bool {
	p.mutex.RLock()
	defer p.mutex.RUnlock()
	
	return !p.closed && p.isConnected && p.conn != nil && !p.conn.IsClosed()
}

func (p *Publisher) setupExchange(exchange string) error {
	p.mutex.Lock() // Use write lock for safety
	defer p.mutex.Unlock()
	
	if !p.isConnected || p.channel == nil {
		return fmt.Errorf("channel not available")
	}
	
	// Try passive declaration first
	err := p.channel.ExchangeDeclarePassive(
		exchange,
		"direct",
		true,
		false,
		false,
		false,
		nil,
	)
	
	if err != nil {
		log.Printf("Exchange %s doesn't exist, creating it", exchange)
		err = p.channel.ExchangeDeclare(
			exchange,
			"direct",
			true,
			false,
			false,
			false,
			nil,
		)
		if err != nil {
			return fmt.Errorf("failed to declare exchange %s: %w", exchange, err)
		}
		log.Printf("Successfully created exchange: %s", exchange)
	}
	
	return nil
}

func (p *Publisher) Publish(ctx context.Context, exchange, routingKey string, body []byte) error {
	if !p.isHealthy() {
		return fmt.Errorf("publisher not healthy")
	}

	// Setup exchange can be done outside the main lock if needed, but for safety,
	// it's simpler to include it.
	if err := p.setupExchange(exchange); err != nil {
		log.Printf("ERROR: Failed to setup exchange %s: %v", exchange, err)
		return err
	}

	// Use a single Write Lock to ensure the entire operation is atomic
	p.mutex.Lock()
	defer p.mutex.Unlock()

	// Re-check health after acquiring lock
	if !p.isConnected || p.channel == nil {
		return fmt.Errorf("channel not available after acquiring lock")
	}

	confirms := p.channel.NotifyPublish(make(chan amqp.Confirmation, 1))

	err := p.channel.PublishWithContext(ctx,
		exchange,
		routingKey,
		false,
		false,
		amqp.Publishing{
			ContentType:  "application/x-protobuf",
			DeliveryMode: amqp.Persistent,
			Body:         body,
		},
	)
	if err != nil {
		// Important to return here so we don't block waiting for a confirmation that will never come.
		return fmt.Errorf("failed to publish: %w", err)
	}

	// Wait for confirmation with timeout
	select {
	case confirm := <-confirms:
		if !confirm.Ack {
			return fmt.Errorf("message not acknowledged by broker")
		}
		// Don't log here; let the caller decide. This function should just do its job.
	case <-time.After(5 * time.Second): // A 5s timeout is reasonable
		log.Printf("Publish confirmation timeout for exchange %s, routing key %s", exchange, routingKey)
		return fmt.Errorf("confirmation timeout")
	case <-ctx.Done():
		return fmt.Errorf("context cancelled while waiting for confirmation: %w", ctx.Err())
	}

	return nil
}

func (p *Publisher) PublishWithRetry(ctx context.Context, exchange, routingKey string, body []byte, maxRetries int) error {
	var lastErr error
	
	for attempt := 1; attempt <= maxRetries; attempt++ {
		// Wait for connection to be healthy
		deadline := time.Now().Add(10 * time.Second)
		for !p.isHealthy() && time.Now().Before(deadline) {
			log.Printf("Waiting for healthy connection (attempt %d/%d)...", attempt, maxRetries)
			time.Sleep(500 * time.Millisecond)
			
			if ctx.Err() != nil {
				return fmt.Errorf("context cancelled: %w", ctx.Err())
			}
		}
		
		if !p.isHealthy() {
			log.Printf("Connection not healthy after waiting (attempt %d/%d)", attempt, maxRetries)
			lastErr = fmt.Errorf("connection not healthy")
			continue
		}
		
		err := p.Publish(ctx, exchange, routingKey, body)
		if err == nil {
			if attempt > 1 {
				log.Printf("Successfully published on attempt %d", attempt)
			}
			return nil
		}
		
		lastErr = err
		log.Printf("Publish attempt %d/%d failed for %s: %v", attempt, maxRetries, routingKey, err)
		
		if ctx.Err() != nil {
			return fmt.Errorf("context cancelled: %w", ctx.Err())
		}
		
		// Wait before retry
		if attempt < maxRetries {
			time.Sleep(time.Duration(attempt) * time.Second)
		}
	}
	
	return fmt.Errorf("failed after %d attempts: %w", maxRetries, lastErr)
}

func (p *Publisher) Close() {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	
	if p.closed {
		return
	}
	
	p.closed = true
	p.isConnected = false
	
	if p.channel != nil {
		p.channel.Close()
	}
	if p.conn != nil {
		p.conn.Close()
	}
	
	log.Println("RabbitMQ connection closed")
}