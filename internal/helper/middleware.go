// file: backend/auth/internal/helpers/middleware.go
package helpers

import (
	"context"
	"log"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// LoggingInterceptor logs all gRPC calls
func LoggingInterceptor() grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req interface{},
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (interface{}, error) {
		start := time.Now()
		
		// Extract client info
		clientIP := GetClientIP(ctx)
		
		log.Printf("[gRPC] %s called from %s", info.FullMethod, clientIP)
		
		// Call the handler
		resp, err := handler(ctx, req)
		
		duration := time.Since(start)
		
		if err != nil {
			if st, ok := status.FromError(err); ok {
				log.Printf("[gRPC] %s failed with %s in %v: %s", 
					info.FullMethod, st.Code(), duration, st.Message())
			} else {
				log.Printf("[gRPC] %s failed in %v: %v", 
					info.FullMethod, duration, err)
			}
		} else {
			log.Printf("[gRPC] %s completed successfully in %v", 
				info.FullMethod, duration)
		}
		
		return resp, err
	}
}

// RecoveryInterceptor recovers from panics in gRPC handlers
func RecoveryInterceptor() grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req interface{},
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (resp interface{}, err error) {
		defer func() {
			if r := recover(); r != nil {
				log.Printf("[gRPC PANIC] %s panicked: %v", info.FullMethod, r)
				err = status.Errorf(codes.Internal, "internal server error")
			}
		}()
		
		return handler(ctx, req)
	}
}


// TimeoutInterceptor enforces a per-request timeout
func TimeoutInterceptor(timeout time.Duration) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req interface{},
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (interface{}, error) {
		// Create a new context with timeout
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()

		done := make(chan struct{})
		var (
			resp interface{}
			err  error
		)

		go func() {
			resp, err = handler(ctx, req)
			close(done)
		}()

		select {
		case <-done:
			return resp, err
		case <-ctx.Done():
			// Timeout or parent context canceled
			if ctx.Err() == context.DeadlineExceeded {
				return nil, status.Errorf(codes.DeadlineExceeded, "request timed out after %v", timeout)
			}
			return nil, status.Errorf(codes.Canceled, "request canceled: %v", ctx.Err())
		}
	}
}
