// file: backend/voice/cmd/main.go
package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Shandyree/voice-ceritanya/internal/config"
	"github.com/Shandyree/voice-ceritanya/internal/database" // This path is now correct
	"github.com/Shandyree/voice-ceritanya/internal/event"
	helpers "github.com/Shandyree/voice-ceritanya/internal/helper"
	"github.com/Shandyree/voice-ceritanya/internal/server"
	voicepb "github.com/Shandyree/voice-ceritanya/proto/voice"
	mediapb "github.com/Shandyree/voice-ceritanya/proto/media"
	"github.com/rabbitmq/amqp091-go"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

type ConsumerConfig struct {
    Exchange   string
    Queue      string
    RoutingKey string
    Handler    func(amqp091.Delivery) error
}

type Application struct {
	grpcServer    *grpc.Server
	listener      net.Listener
	eventConsumer *event.Consumer
	redisClient   *redis.Client
	mediaConn     *grpc.ClientConn
}


func main() {
	log.Println("--- BUILDING AND RUNNING THE LATEST voice-SERVICE CODE ---") 
	cfg := config.Load()
	if cfg.Port == "" {
		cfg.Port = "3003"
	}

	app, err := initializeApplication(&cfg)
	if err != nil {
		log.Fatalf("Failed to initialize application: %v", err)
	}

	// Setup graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle shutdown signals
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

		// Start server in goroutine
	go func() {
		log.Printf("gRPC server listening at %v", app.listener.Addr())
		if err := app.grpcServer.Serve(app.listener); err != nil {
			log.Printf("gRPC server error: %v", err)
			cancel()
		}
	}()

	// Wait for shutdown signal or context cancellation
	select {
	case sig := <-sigChan:
		log.Printf("Received shutdown signal: %v", sig)
	case <-ctx.Done():
		log.Println("Context cancelled")
	}

	log.Println("Initiating graceful shutdown...")
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()

	app.shutdown(shutdownCtx)
	log.Println("Shutdown complete")
}

func initializeApplication(cfg *config.Config) (*Application, error) {
	// Initialize listener
	lis, err := net.Listen("tcp", fmt.Sprintf(":%s", cfg.Port))
	if err != nil {
		return nil, fmt.Errorf("failed to listen: %w", err)
	}
	// Initialize Redis with connection validation
	redisClient, err := initializeRedis(cfg.RedisURL)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize Redis: %w", err)
	}
	redisCache := helpers.NewRedisCache(redisClient)
	// Initialize database
	dbRepo, err := database.NewRepository(cfg.DBUrl,redisCache)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to database: %w", err)
	}

	log.Println("Running database migrations...")
	if err := dbRepo.AutoMigrate(); err != nil {
		return nil, fmt.Errorf("failed to migrate database: %w", err)
	}

	log.Println("Seeding baseline tags...")
	if err := dbRepo.SeedTags(); err != nil {
		return nil, fmt.Errorf("failed to seed tags: %w", err)
	}

	log.Println("Initialize Popular Voice tags...")
	if err := dbRepo.InitializePopularTags(context.Background()); err != nil {
		return nil, fmt.Errorf("failed to Initialize Popular Voice tags: %w", err)
	}

	// Connect to media service with retry
	mediaServiceConn, err := connectToMediaService(cfg.MediaPort, 3)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to media service: %w", err)
	}
	mediaServiceClient := mediapb.NewMediaServiceClient(mediaServiceConn)



	// Initialize event publisher
	eventPublisher, err := event.NewPublisher(cfg.RabbitMQUrl)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to RabbitMQ publisher: %w", err)
	}



	// Initialize event consumer
	eventConsumer, err := event.NewConsumer(cfg.RabbitMQUrl)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to RabbitMQ consumer: %w", err)
	}

	// Create gRPC server with middleware and health check
	s := grpc.NewServer(
		grpc.ChainUnaryInterceptor(
			helpers.RecoveryInterceptor(),
			helpers.LoggingInterceptor(),
			helpers.TimeoutInterceptor(30*time.Second), // Add timeout interceptor
		),
	)

	// Add health check service
	healthServer := health.NewServer()
	healthpb.RegisterHealthServer(s, healthServer)
	healthServer.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)

	// Create auth server
	voiceServer := &server.Server{
		DB:             dbRepo,
		JWTSecret:      cfg.JWTSecret,
		EventPublisher: eventPublisher,
		MediaClient:    mediaServiceClient,
		Cache:          redisCache,
	}

	// Setup consumers with proper configuration
	consumers := []event.ConsumerConfig{
		// {
        //     Exchange:   "character_events",
        //     Queue:      "character.character.processed.update_db",
        //     RoutingKey: "character.image.processed",
        //     Handler:    characterServer.HandleCharacterPutUpdateImage,
		// 	PrefetchCount: 5,
		// 	MaxRetries:    3,
		// 	RetryDelay:    2 * time.Second,
		// },
		// {
		// 	Exchange:      "user_events",
		// 	Queue:         "auth.user.image.processed.update_db",
		// 	RoutingKey:    "user.image.processed",
		// 	Handler:       authServer.HandleUserPutUpdateImage,
		// 	PrefetchCount: 10,
		// 	MaxRetries:    3,
		// 	RetryDelay:    time.Second,
		// },
	}

	// Start consumers
	for _, consumerConfig := range consumers {
		if err := eventConsumer.StartConsumerWithConfig(consumerConfig); err != nil {
			return nil, fmt.Errorf("failed to start consumer for %s: %w", consumerConfig.Queue, err)
		}
		log.Printf("Started consumer for queue: %s", consumerConfig.Queue)
	}

	// Register voice service
	voicepb.RegisterVoiceServiceServer(s, voiceServer)

	return &Application{
		grpcServer:    s,
		listener:      lis,
		eventConsumer: eventConsumer,
		redisClient:   redisClient,
		mediaConn:     mediaServiceConn,
	}, nil
}

func (app *Application) shutdown(ctx context.Context) {
	log.Println("Starting application shutdown...")
	
	// Create a channel to track shutdown completion
	shutdownComplete := make(chan struct{})
	
	go func() {
		defer close(shutdownComplete)
		
		// Stop accepting new connections
		log.Println("Stopping gRPC server...")
		app.grpcServer.GracefulStop()
		
		// Shutdown event consumer
		if app.eventConsumer != nil {
			log.Println("Shutting down event consumer...")
			app.eventConsumer.Shutdown(10 * time.Second)
		}
		

		
		// Close Redis connection
		if app.redisClient != nil {
			log.Println("Closing Redis connection...")
			app.redisClient.Close()
		}
		
		// Close media service connection
		if app.mediaConn != nil {
			log.Println("Closing media service connection...")
			app.mediaConn.Close()
		}
		
		log.Println("All services shut down")
	}()
	
	// Wait for shutdown to complete or timeout
	select {
	case <-shutdownComplete:
		log.Println("Graceful shutdown completed")
	case <-ctx.Done():
		log.Println("Shutdown timeout exceeded, forcing exit")
		app.grpcServer.Stop() // Force stop if graceful shutdown times out
	}
}

func connectToMediaService(target string, maxRetries int) (*grpc.ClientConn, error) {
    var conn *grpc.ClientConn
    var err error

    for attempt := 1; attempt <= maxRetries; attempt++ {
        conn, err = grpc.NewClient(
            target,
            grpc.WithTransportCredentials(insecure.NewCredentials()),
        )
        if err != nil {
            log.Printf("Failed to NewClient (attempt %d/%d): %v", attempt, maxRetries, err)
        } else {
            // Force a connection attempt
                conn.Connect()
				log.Printf("Successfully created gRPC client for media service on attempt %d", attempt)
				return conn, nil
        }

        if attempt < maxRetries {
            wait := time.Duration(attempt) * time.Second
            log.Printf("Retrying in %v...", wait)
            time.Sleep(wait)
        }
    }

    return nil, fmt.Errorf("failed to connect to media service after %d attempts: %w", maxRetries, err)
}

func initializeRedis(redisURL string) (*redis.Client, error) {
	opt, err := redis.ParseURL(redisURL)
	if err != nil {
		return nil, fmt.Errorf("could not parse redis url: %w", err)
	}
	
	redisClient := redis.NewClient(opt)
	
	// Test Redis connection with timeout
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	
	if err := redisClient.Ping(ctx).Err(); err != nil {
		redisClient.Close()
		return nil, fmt.Errorf("could not connect to redis: %w", err)
	}
	
	log.Println("Successfully connected to Redis")
	return redisClient, nil
}