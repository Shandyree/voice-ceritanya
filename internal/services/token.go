// file: backend/voice/internal/services/token.go
package services

import (
	"time"


	"github.com/golang-jwt/jwt/v5"
)

func GenerateJWT(AccountID string, SessionId string, secret string) (string, error) {
	// Create the claims
	claims := jwt.MapClaims{
		"sub": AccountID,        
		"Session": SessionId,                  // Subject (who the token is for)
		"iat": time.Now().Unix(),               // Issued At
		"exp": time.Now().Add(15* time.Minute).Unix(), // Expiration Time (1 hour)
		"iss": "Voice-services",                  // Issuer
		"aud": "ceritanya.ai",                       // Audience"
	}

	// Create a new token object, specifying signing method and the claims
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)

	// Sign and get the complete encoded token as a string using the secret
	return token.SignedString([]byte(secret))
}

func GenerateTTS_JWT(accountID, sessionID, jwtSecret string) (string, error) {
	claims := jwt.MapClaims{
		"sub":       accountID,
		"sessionId": sessionID,
		"aud":       "tts_preview", // Audience claim to specify token's purpose
		"exp":       time.Now().Add(time.Hour * 1).Unix(), // Expires in 1 hour
		"iat":       time.Now().Unix(),
	}

	token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	return token.SignedString([]byte(jwtSecret))
}