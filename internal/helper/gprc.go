// file: backend/character/internal/helpers/grpc.go
package helpers

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"gorm.io/gorm"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// GRPCError represents a structured gRPC error
type GRPCError struct {
	Code    codes.Code
	Message string
	Details string
}

func (e *GRPCError) Error() string {
	if e.Details != "" {
		return fmt.Sprintf("%s: %s", e.Message, e.Details)
	}
	return e.Message
}

// NewGRPCError creates a new structured gRPC error
func NewGRPCError(code codes.Code, message string, details ...string) *GRPCError {
	err := &GRPCError{
		Code:    code,
		Message: message,
	}
	if len(details) > 0 {
		err.Details = details[0]
	}
	return err
}

// ToStatusError converts GRPCError to gRPC status error
func (e *GRPCError) ToStatusError() error {
	if e.Details != "" {
		return status.Errorf(e.Code, "%s: %s", e.Message, e.Details)
	}
	return status.Errorf(e.Code, "%s", e.Message)
}

// Common gRPC error constructors
func InvalidArgumentError(message string, details ...string) *GRPCError {
	return NewGRPCError(codes.InvalidArgument, message, details...)
}

func NotFoundError(message string, details ...string) *GRPCError {
	return NewGRPCError(codes.NotFound, message, details...)
}

func AlreadyExistsError(message string, details ...string) *GRPCError {
	return NewGRPCError(codes.AlreadyExists, message, details...)
}

func UnauthenticatedError(message string, details ...string) *GRPCError {
	return NewGRPCError(codes.Unauthenticated, message, details...)
}

func PermissionDeniedError(message string, details ...string) *GRPCError {
	return NewGRPCError(codes.PermissionDenied, message, details...)
}

func InternalError(message string, details ...string) *GRPCError {
	return NewGRPCError(codes.Internal, message, details...)
}

func UnavailableError(message string, details ...string) *GRPCError {
	return NewGRPCError(codes.Unavailable, message, details...)
}

// HandleDBError converts database errors to appropriate gRPC errors
func HandleDBError(err error, resource string) error {
	if err == nil {
		return nil
	}

	if errors.Is(err, gorm.ErrRecordNotFound) {
		return NotFoundError(fmt.Sprintf("%s not found", resource)).ToStatusError()
	}

	if errors.Is(err, gorm.ErrDuplicatedKey) {
		return AlreadyExistsError(fmt.Sprintf("%s already exists", resource)).ToStatusError()
	}

	// Log internal database errors for debugging
	log.Printf("Database error for %s: %v", resource, err)
	return InternalError(fmt.Sprintf("database operation failed for %s", resource)).ToStatusError()
}

// ValidateRequired checks if required fields are present
func ValidateRequired(fields map[string]string) error {
	var missing []string
	for field, value := range fields {
		if value == "" {
			missing = append(missing, field)
		}
	}
	
	if len(missing) > 0 {
		return InvalidArgumentError(
			"required fields missing",
			fmt.Sprintf("missing: %v", missing),
		).ToStatusError()
	}
	
	return nil
}

// WithTimeout adds timeout to context if not already present
func WithTimeout(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if deadline, ok := ctx.Deadline(); ok {
		if time.Until(deadline) < timeout {
			return ctx, func() {}
		}
	}
	return context.WithTimeout(ctx, timeout)
}

// GetMetadata safely extracts metadata from context
func GetMetadata(ctx context.Context, key string) (string, bool) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", false
	}
	
	values := md.Get(key)
	if len(values) == 0 {
		return "", false
	}
	
	return values[0], true
}

// GetClientIP extracts client IP from gRPC metadata
func GetClientIP(ctx context.Context) string {
	if ip, ok := GetMetadata(ctx, "x-forwarded-for"); ok {
		return ip
	}
	if ip, ok := GetMetadata(ctx, "x-real-ip"); ok {
		return ip
	}
	return "unknown"
}

// LogGRPCCall logs gRPC method calls with context
func LogGRPCCall(method string, req interface{}, start time.Time) {
	duration := time.Since(start)
	log.Printf("[gRPC] %s completed in %v", method, duration)
}

// LogGRPCError logs gRPC errors with context
func LogGRPCError(method string, err error, req interface{}) {
	if st, ok := status.FromError(err); ok {
		log.Printf("[gRPC ERROR] %s failed with %s: %s", method, st.Code(), st.Message())
	} else {
		log.Printf("[gRPC ERROR] %s failed: %v", method, err)
	}
}