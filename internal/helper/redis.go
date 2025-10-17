// file: backend/character/internal/helper/redis.go
package helpers

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// RedisCache wraps Redis client with helper methods
type RedisCache struct {
	client *redis.Client
}

// NewRedisCache creates a new Redis cache instance
func NewRedisCache(client *redis.Client) *RedisCache {
	return &RedisCache{
		client: client,
	}
}

// Set stores a value in Redis with TTL
func (r *RedisCache) Set(ctx context.Context, key string, value interface{}, ttl time.Duration) error {
	var data interface{}
	
	switch v := value.(type) {
	case string, []byte, int, int64, float64, bool:
		data = v
	default:
		// JSON marshal for complex types
		jsonData, err := json.Marshal(v)
		if err != nil {
			return fmt.Errorf("failed to marshal cache value: %w", err)
		}
		data = string(jsonData)
	}

	return r.client.Set(ctx, key, data, ttl).Err()
}

// Get retrieves a string value from Redis
func (r *RedisCache) Get(ctx context.Context, key string) (string, error) {
	result := r.client.Get(ctx, key)
	if result.Err() != nil {
		if result.Err() == redis.Nil {
			return "", fmt.Errorf("key not found: %s", key)
		}
		return "", fmt.Errorf("redis get failed: %w", result.Err())
	}
	return result.Val(), nil
}

// GetJSON retrieves and unmarshals JSON from Redis
func (r *RedisCache) GetJSON(ctx context.Context, key string, dest interface{}) error {
	data, err := r.Get(ctx, key)
	if err != nil {
		return err
	}
	
	if err := json.Unmarshal([]byte(data), dest); err != nil {
		return fmt.Errorf("failed to unmarshal cache value: %w", err)
	}
	
	return nil
}

// SetJSON marshals and stores JSON in Redis
func (r *RedisCache) SetJSON(ctx context.Context, key string, value interface{}, ttl time.Duration) error {
	jsonData, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("failed to marshal JSON: %w", err)
	}
	
	return r.client.Set(ctx, key, string(jsonData), ttl).Err()
}

// Delete removes keys from Redis
func (r *RedisCache) Delete(ctx context.Context, keys ...string) error {
	if len(keys) == 0 {
		return nil
	}
	return r.client.Del(ctx, keys...).Err()
}

// Exists checks if key exists in Redis
func (r *RedisCache) Exists(ctx context.Context, key string) (bool, error) {
	result := r.client.Exists(ctx, key)
	if result.Err() != nil {
		return false, fmt.Errorf("redis exists check failed: %w", result.Err())
	}
	return result.Val() > 0, nil
}

// SetNX sets key only if it doesn't exist (atomic)
func (r *RedisCache) SetNX(ctx context.Context, key string, value interface{}, ttl time.Duration) (bool, error) {
	var data interface{}
	
	switch v := value.(type) {
	case string, []byte, int, int64, float64, bool:
		data = v
	default:
		jsonData, err := json.Marshal(v)
		if err != nil {
			return false, fmt.Errorf("failed to marshal cache value: %w", err)
		}
		data = string(jsonData)
	}
	
	result := r.client.SetNX(ctx, key, data, ttl)
	if result.Err() != nil {
		return false, fmt.Errorf("redis setnx failed: %w", result.Err())
	}
	return result.Val(), nil
}

// Increment atomically increments a key
func (r *RedisCache) Increment(ctx context.Context, key string) (int64, error) {
	result := r.client.Incr(ctx, key)
	if result.Err() != nil {
		return 0, fmt.Errorf("redis incr failed: %w", result.Err())
	}
	return result.Val(), nil
}

// IncrementWithExpiry atomically increments and sets expiry
func (r *RedisCache) IncrementWithExpiry(ctx context.Context, key string, ttl time.Duration) (int64, error) {
	pipe := r.client.Pipeline()
	incrCmd := pipe.Incr(ctx, key)
	pipe.Expire(ctx, key, ttl)
	
	_, err := pipe.Exec(ctx)
	if err != nil {
		return 0, fmt.Errorf("redis pipeline failed: %w", err)
	}
	
	return incrCmd.Val(), nil
}

// GetTTL returns the remaining TTL for a key
func (r *RedisCache) GetTTL(ctx context.Context, key string) (time.Duration, error) {
	result := r.client.TTL(ctx, key)
	if result.Err() != nil {
		return 0, fmt.Errorf("redis ttl failed: %w", result.Err())
	}
	return result.Val(), nil
}

// Ping checks Redis connection
func (r *RedisCache) Ping(ctx context.Context) error {
	return r.client.Ping(ctx).Err()
}

// WithTimeout methods for convenience (use background context with timeout)
func (r *RedisCache) SetWithTimeout(key string, value interface{}, ttl time.Duration, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return r.Set(ctx, key, value, ttl)
}

func (r *RedisCache) GetWithTimeout(key string, timeout time.Duration) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return r.Get(ctx, key)
}

func (r *RedisCache) DeleteWithTimeout(timeout time.Duration, keys ...string) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return r.Delete(ctx, keys...)
}

// Common cache key generators
func UserInfoCacheKey(userID string) string {
	return fmt.Sprintf("user:info:%s", userID)
}

func UserImageCacheKey(userID string) string {
	return fmt.Sprintf("user_image:%s", userID)
}

func SessionCacheKey(sessionID string) string {
	return fmt.Sprintf("session:%s", sessionID)
}

func RateLimitCacheKey(accountID, method string) string {
	return fmt.Sprintf("rate_limit:%s:%s", accountID, method)
}

func RefreshTokenCacheKey(tokenHash string) string {
	return fmt.Sprintf("refresh_token:%s", tokenHash)
}

func UserProfileCacheKey(userID string) string {
	return fmt.Sprintf("user_profile:%s", userID)
}

func AccountCacheKey(accountID string) string {
	return fmt.Sprintf("account:%s", accountID)
}

func PopularTagsCacheKey() string {
	return ("voice:popular_tags")
}

// character-specific helper methods

// CacheUserInfo stores signed image URL
func (r *RedisCache) CacheUserInfo(ctx context.Context, userID string, profile interface{}, ttl time.Duration) error {
	return r.Set(ctx, UserInfoCacheKey(userID), profile, ttl)
}

// CacheUserInfo retrieves cached user info data
func (r *RedisCache) GetCacheUserInfo(ctx context.Context, userID string, dest interface{}) error {
	return r.GetJSON(ctx, UserInfoCacheKey(userID), dest)
}

// CacheUserImage stores signed image URL
func (r *RedisCache) CacheUserImage(ctx context.Context, userID, signedURL string, ttl time.Duration) error {
	return r.Set(ctx, UserImageCacheKey(userID), signedURL, ttl)
}

// GetCachedUserImage retrieves cached signed image URL
func (r *RedisCache) GetCachedUserImage(ctx context.Context, userID string) (string, error) {
	return r.Get(ctx, UserImageCacheKey(userID))
}

// CacheUserSession stores session data
func (r *RedisCache) CacheUserSession(ctx context.Context, sessionID string, sessionData interface{}, ttl time.Duration) error {
	return r.SetJSON(ctx, SessionCacheKey(sessionID), sessionData, ttl)
}

// GetCachedUserSession retrieves session data
func (r *RedisCache) GetCachedUserSession(ctx context.Context, sessionID string, dest interface{}) error {
	return r.GetJSON(ctx, SessionCacheKey(sessionID), dest)
}

// InvalidateUserSession removes session from cache
func (r *RedisCache) InvalidateUserSession(ctx context.Context, sessionID string) error {
	return r.Delete(ctx, SessionCacheKey(sessionID))
}

// CacheUserProfile stores user profile data
func (r *RedisCache) CacheUserProfile(ctx context.Context, userID string, profile interface{}, ttl time.Duration) error {
	return r.SetJSON(ctx, UserProfileCacheKey(userID), profile, ttl)
}

// GetCachedUserProfile retrieves cached user profile
func (r *RedisCache) GetCachedUserProfile(ctx context.Context, userID string, dest interface{}) error {
	return r.GetJSON(ctx, UserProfileCacheKey(userID), dest)
}

func (r *RedisCache) InvalidatePopularTagsCache(ctx context.Context ) error {
	key := PopularTagsCacheKey();
	return r.Delete(ctx, key)
}

// helpers/keys.go
func UserCacheKeys(userID string) []string {
	return []string{
		UserImageCacheKey(userID),
		UserInfoCacheKey(userID),
		UserProfileCacheKey(userID),
	}
}

// InvalidateUserCache removes all cached data for a user
func (r *RedisCache) InvalidateUserCache(ctx context.Context, userID string) error {
	keys := UserCacheKeys(userID)
	return r.Delete(ctx, keys...)
}

// RateLimitCheck implements token bucket rate limiting
func (r *RedisCache) RateLimitCheck(ctx context.Context, key string, limit int64, window time.Duration) (bool, int64, error) {
	current, err := r.IncrementWithExpiry(ctx, key, window)
	if err != nil {
		return false, 0, err
	}
	
	if current > limit {
		return false, current, nil
	}
	
	return true, current, nil
}

// SetRefreshTokenBlacklist blacklists a refresh token
func (r *RedisCache) SetRefreshTokenBlacklist(ctx context.Context, tokenHash string, ttl time.Duration) error {
	return r.Set(ctx, fmt.Sprintf("blacklist:%s", tokenHash), "1", ttl)
}

// IsRefreshTokenBlacklisted checks if refresh token is blacklisted
func (r *RedisCache) IsRefreshTokenBlacklisted(ctx context.Context, tokenHash string) (bool, error) {
	_, err := r.Get(ctx, fmt.Sprintf("blacklist:%s", tokenHash))
	if err != nil {
		if err.Error() == fmt.Sprintf("key not found: blacklist:%s", tokenHash) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}