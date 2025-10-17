// file: backend/voice/internal/config/config.go
package config

import (
	"github.com/spf13/viper"
	"log"
)

type Config struct {
	Port        string
	DBUrl       string
	JWTSecret   string
	RabbitMQUrl string
	RedisURL    string
	MediaPort   string
}

func Load() Config {
	// Tell viper the name of the file to look for (without extension)
	viper.SetConfigName(".env")
	// Tell viper the type of the file
	viper.SetConfigType("env")
	// Tell viper where to look for the file (the current directory)
	viper.AddConfigPath(".")

	// Allow viper to read from environment variables as a fallback
	viper.AutomaticEnv()

	// Attempt to read the config file
	if err := viper.ReadInConfig(); err != nil {
		// If the file is not found, it's not a fatal error if env vars are used.
		// But for this setup, we expect the file.
		if _, ok := err.(viper.ConfigFileNotFoundError); ok {
			log.Println("Warning: .env file not found, relying on environment variables.")
		} else {
			log.Fatalf("Fatal error config file: %s \n", err)
		}
	}

	// Unmarshal the loaded config into our struct if you prefer
	// var cfg Config
	// if err := viper.Unmarshal(&cfg); err != nil {
	//     log.Fatalf("Unable to decode into struct, %v", err)
	// }
	// return cfg

	// Or get values individually, which you were already doing
	return Config{
		// IMPORTANT: Your .env uses VOICE_PORT, but your code asks for PORT.
		// I have corrected it here to match your .env file.
		Port:        viper.GetString("VOICE_PORT"),
		DBUrl:       viper.GetString("DATABASE_URL"),
		JWTSecret:   viper.GetString("JWT_SECRET"),
		RabbitMQUrl: viper.GetString("RABBITMQ_URL"),
		MediaPort:   viper.GetString("MEDIA_PORT"),
		RedisURL:    viper.GetString("REDIS_URL"),
	}
}
