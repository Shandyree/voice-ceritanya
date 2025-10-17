// voice/internal/event/consumer.go
package event

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strconv"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// HandlerFunc is the type for our message processing function.
type HandlerFunc func(d amqp.Delivery) error

// Custom error types for better error handling
type NonRetryableError struct {
	Message string
}

func (e *NonRetryableError) Error() string {
	return e.Message
}

type RetryableError struct {
	Message string
}

func (e *RetryableError) Error() string {
	return e.Message
}

type Consumer struct {
	connManager   *ConnectionManager
	consumers     map[string]*ConsumerInstance
	mutex         sync.RWMutex
	shutdownChan  chan struct{}
	wg            sync.WaitGroup
}

type ConsumerInstance struct {
	channel      *amqp.Channel
	deliveries   <-chan amqp.Delivery
	done         chan struct{}
	handler      HandlerFunc
	config       ConsumerConfig
}

type ConsumerConfig struct {
	Exchange       string
	Queue          string
	RoutingKey     string
	Handler        HandlerFunc
	PrefetchCount  int           // QoS setting
	MaxRetries     int
	RetryDelay     time.Duration
	ConsumerTag    string
}

func NewConsumer(url string) (*Consumer, error) {
	connManager, err := NewConnectionManager(url)
	if err != nil {
		return nil, err
	}

	return &Consumer{
		connManager:  connManager,
		consumers:    make(map[string]*ConsumerInstance),
		shutdownChan: make(chan struct{}),
	}, nil
}

func (c *Consumer) StartConsumer(exchange, queueName, routingKey string, handler HandlerFunc) error {
	config := ConsumerConfig{
		Exchange:      exchange,
		Queue:         queueName,
		RoutingKey:    routingKey,
		Handler:       handler,
		PrefetchCount: 10,
		MaxRetries:    3,
		RetryDelay:    time.Second,
		ConsumerTag:   fmt.Sprintf("%s-%d", queueName, time.Now().Unix()),
	}
	
	return c.StartConsumerWithConfig(config)
}

func (c *Consumer) StartConsumerWithConfig(config ConsumerConfig) error {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	// Check if consumer already exists
	if _, exists := c.consumers[config.Queue]; exists {
		return fmt.Errorf("consumer for queue %s already exists", config.Queue)
	}

	instance, err := c.createConsumerInstance(config)
	if err != nil {
		return err
	}

	c.consumers[config.Queue] = instance
	
	c.wg.Add(1)
	go c.runConsumer(instance)
	
	log.Printf("Started consumer for queue: %s", config.Queue)
	return nil
}

func (c *Consumer) createConsumerInstance(config ConsumerConfig) (*ConsumerInstance, error) {
	conn := c.connManager.GetConnection()
	if conn == nil {
		return nil, fmt.Errorf("no connection available")
	}

	ch, err := conn.Channel()
	if err != nil {
		return nil, err
	}

	// Set QoS
	if err := ch.Qos(config.PrefetchCount, 0, false); err != nil {
		ch.Close()
		return nil, fmt.Errorf("failed to set QoS: %v", err)
	}

	// Setup exchanges and queues
	if err := c.setupInfrastructure(ch, config); err != nil {
		ch.Close()
		return nil, err
	}

	// Start consuming
	deliveries, err := ch.Consume(
		config.Queue,
		config.ConsumerTag,
		false, // auto-ack = false
		false, // exclusive
		false, // no-local
		false, // no-wait
		nil,   // args
	)
	if err != nil {
		ch.Close()
		return nil, err
	}

	return &ConsumerInstance{
		channel:    ch,
		deliveries: deliveries,
		done:       make(chan struct{}),
		handler:    config.Handler,
		config:     config,
	}, nil
}

func (c *Consumer) setupInfrastructure(ch *amqp.Channel, config ConsumerConfig) error {
	// Declare exchanges
	exchanges := []struct {
		name string
		kind string
	}{
		{config.Exchange, "direct"},
		{config.Exchange + ".dlx", "fanout"},
		{config.Exchange + ".retry", "direct"},
	}

	for _, ex := range exchanges {
		if err := ch.ExchangeDeclare(ex.name, ex.kind, true, false, false, false, nil); err != nil {
			return fmt.Errorf("failed to declare exchange %s: %v", ex.name, err)
		}
	}

	// Main queue
	_, err := ch.QueueDeclare(
		config.Queue,
		true,  // durable
		false, // auto-delete
		false, // exclusive
		false, // no-wait
		amqp.Table{"x-dead-letter-exchange": config.Exchange + ".dlx"},
	)
	if err != nil {
		return fmt.Errorf("failed to declare queue %s: %v", config.Queue, err)
	}

	if err := ch.QueueBind(config.Queue, config.RoutingKey, config.Exchange, false, nil); err != nil {
		return fmt.Errorf("failed to bind queue %s: %v", config.Queue, err)
	}

	// Retry queue
	retryQueue := config.Queue + ".retry"
	_, err = ch.QueueDeclare(
		retryQueue,
		true,  // durable
		false, // auto-delete
		false, // exclusive
		false, // no-wait
		amqp.Table{
			"x-message-ttl":             int32(config.RetryDelay.Milliseconds()),
			"x-dead-letter-exchange":    config.Exchange,
			"x-dead-letter-routing-key": config.RoutingKey,
		},
	)
	if err != nil {
		return fmt.Errorf("failed to declare retry queue: %v", err)
	}

	if err := ch.QueueBind(retryQueue, config.RoutingKey, config.Exchange+".retry", false, nil); err != nil {
		return fmt.Errorf("failed to bind retry queue: %v", err)
	}

	// Dead letter queue
	dlq := config.Queue + ".dead"
	if _, err := ch.QueueDeclare(dlq, true, false, false, false, nil); err != nil {
		return fmt.Errorf("failed to declare DLQ: %v", err)
	}

	if err := ch.QueueBind(dlq, "", config.Exchange+".dlx", false, nil); err != nil {
		return fmt.Errorf("failed to bind DLQ: %v", err)
	}

	return nil
}

func (c *Consumer) runConsumer(instance *ConsumerInstance) {
	defer c.wg.Done()
	defer instance.channel.Close()

	// Setup retry publisher channel
	retryConn := c.connManager.GetConnection()
	retryCh, err := retryConn.Channel()
	if err != nil {
		log.Printf("Failed to create retry channel: %v", err)
		return
	}
	defer retryCh.Close()

	for {
		select {
		case <-c.shutdownChan:
			log.Printf("Shutting down consumer for queue: %s", instance.config.Queue)
			return
		case <-instance.done:
			return
		case delivery, ok := <-instance.deliveries:
			if !ok {
				log.Printf("Delivery channel closed for queue: %s", instance.config.Queue)
				return
			}
			c.processMessage(instance, retryCh, delivery)
		}
	}
}

func (c *Consumer) processMessage(instance *ConsumerInstance, retryCh *amqp.Channel, delivery amqp.Delivery) {
	// Create context with timeout for message processing
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Process message in separate goroutine to respect context timeout
	done := make(chan error, 1)
	go func() {
		done <- instance.handler(delivery)
	}()

	select {
	case err := <-done:
		if err != nil {
			c.handleMessageError(instance, retryCh, delivery, err)
		} else {
			delivery.Ack(false)
		}
	case <-ctx.Done():
		log.Printf("Message processing timeout for queue: %s", instance.config.Queue)
		c.handleMessageError(instance, retryCh, delivery, fmt.Errorf("processing timeout"))
	}
}

func (c *Consumer) handleMessageError(instance *ConsumerInstance, retryCh *amqp.Channel, delivery amqp.Delivery, err error) {
	// Check if error is retryable
	var nonRetryableErr *NonRetryableError
	if errors.As(err, &nonRetryableErr) {
		log.Printf("Non-retryable error for queue %s: %v. Sending to DLQ.", instance.config.Queue, err)
		if c.sendToDLQ(retryCh, instance, delivery) {
			delivery.Ack(false)
		} else {
			delivery.Nack(false, false) // Don't requeue non-retryable errors
		}
		return
	}
	
	// Handle retryable errors with existing logic
	retryCount := c.getRetryCount(delivery)
	if retryCount < instance.config.MaxRetries {
		if c.sendToRetryQueue(retryCh, instance, delivery, retryCount+1) {
			log.Printf("Retryable error. Sent to retry queue. Attempt %d/%d for queue: %s. Error: %v", 
				retryCount+1, instance.config.MaxRetries, instance.config.Queue, err)
			delivery.Ack(false)
		} else {
			delivery.Nack(false, true) // Requeue on retry failure
		}
	} else {
		// Send to DLQ after max retries
		if c.sendToDLQ(retryCh, instance, delivery) {
			log.Printf("Max retries exceeded. Sent to DLQ for queue: %s. Final error: %v", 
				instance.config.Queue, err)
			delivery.Ack(false)
		} else {
			delivery.Nack(false, true)
		}
	}
}

func (c *Consumer) getRetryCount(delivery amqp.Delivery) int {
	if delivery.Headers == nil {
		return 0
	}
	if val, ok := delivery.Headers["x-retry-count"]; ok {
		if s, ok := val.(string); ok {
			if count, err := strconv.Atoi(s); err == nil {
				return count
			}
		}
	}
	return 0
}

func (c *Consumer) sendToRetryQueue(retryCh *amqp.Channel, instance *ConsumerInstance, delivery amqp.Delivery, retryCount int) bool {
	headers := delivery.Headers
	if headers == nil {
		headers = amqp.Table{}
	}
	headers["x-retry-count"] = strconv.Itoa(retryCount)

	err := retryCh.Publish(
		instance.config.Exchange+".retry",
		instance.config.RoutingKey,
		false,
		false,
		amqp.Publishing{
			Headers:      headers,
			ContentType:  delivery.ContentType,
			Body:         delivery.Body,
			DeliveryMode: amqp.Persistent,
		},
	)
	
	if err != nil {
		log.Printf("Failed to send message to retry queue: %v", err)
		return false
	}
	return true
}

func (c *Consumer) sendToDLQ(retryCh *amqp.Channel, instance *ConsumerInstance, delivery amqp.Delivery) bool {
	err := retryCh.Publish(
		instance.config.Exchange+".dlx",
		"",
		false,
		false,
		amqp.Publishing{
			Headers:      delivery.Headers,
			ContentType:  delivery.ContentType,
			Body:         delivery.Body,
			DeliveryMode: amqp.Persistent,
		},
	)
	
	if err != nil {
		log.Printf("Failed to send message to DLQ: %v", err)
		return false
	}
	return true
}

func (c *Consumer) Shutdown(timeout time.Duration) error {
	log.Println("Initiating consumer shutdown...")
	
	close(c.shutdownChan)
	
	// Wait for all consumers to finish with timeout
	done := make(chan struct{})
	go func() {
		c.wg.Wait()
		close(done)
	}()
	
	select {
	case <-done:
		log.Println("All consumers shut down gracefully")
	case <-time.After(timeout):
		log.Println("Consumer shutdown timeout exceeded")
		return fmt.Errorf("shutdown timeout exceeded")
	}
	
	c.connManager.Close()
	return nil
}

func (c *Consumer) Close() {
	c.Shutdown(30 * time.Second)
}