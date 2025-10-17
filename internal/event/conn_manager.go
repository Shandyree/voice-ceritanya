// file: backend/auth/internal/event/conn_manager.go
package event

import (
	"log"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type ConnectionManager struct {
	url        string
	connection *amqp.Connection
	mutex      sync.RWMutex
	closed     chan struct{}
	isClosing  bool
}

func NewConnectionManager(url string) (*ConnectionManager, error) {
	cm := &ConnectionManager{
		url:    url,
		closed: make(chan struct{}),
	}
	
	if err := cm.connect(); err != nil {
		return nil, err
	}
	
	go cm.handleReconnect()
	return cm, nil
}

func (cm *ConnectionManager) connect() error {
	conn, err := amqp.Dial(cm.url)
	if err != nil {
		return err
	}
	
	cm.mutex.Lock()
	cm.connection = conn
	cm.mutex.Unlock()
	
	log.Println("Successfully connected to RabbitMQ")
	return nil
}

func (cm *ConnectionManager) handleReconnect() {
	for {
		select {
		case <-cm.closed:
			return
		default:
			cm.mutex.RLock()
			conn := cm.connection
			cm.mutex.RUnlock()
			
			if conn == nil {
				continue
			}
			
			// Wait for connection to close
			err := <-conn.NotifyClose(make(chan *amqp.Error))
			if err != nil && !cm.isClosing {
				log.Printf("RabbitMQ connection lost: %v. Attempting to reconnect...", err)
				
				// Exponential backoff reconnection
				backoff := time.Second
				maxBackoff := 30 * time.Second
				
				for !cm.isClosing {
					if err := cm.connect(); err != nil {
						log.Printf("Reconnection failed: %v. Retrying in %v", err, backoff)
						time.Sleep(backoff)
						
						if backoff < maxBackoff {
							backoff *= 2
						}
					} else {
						log.Println("Successfully reconnected to RabbitMQ")
						break
					}
				}
			}
		}
	}
}

func (cm *ConnectionManager) GetConnection() *amqp.Connection {
	cm.mutex.RLock()
	defer cm.mutex.RUnlock()
	return cm.connection
}

func (cm *ConnectionManager) Close() {
	cm.isClosing = true
	close(cm.closed)
	
	cm.mutex.Lock()
	if cm.connection != nil {
		cm.connection.Close()
	}
	cm.mutex.Unlock()
}