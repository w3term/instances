package main

import (
	"fmt"
	"os"
	"time"
)

// Config holds application configuration
type Config struct {
	// Exoscale API credentials
	ExoscaleAPIKey    string
	ExoscaleAPISecret string
	ExoscaleEndpoint  string

	// NATS configuration
	NatsURL string

	// Database configuration
	DatabaseDSN string

	// VM settings
	VMExpirationTime time.Duration
}

// LoadConfig loads configuration from environment variables
func LoadConfig() (*Config, error) {
	config := &Config{
		ExoscaleAPIKey:    os.Getenv("EXOSCALE_API_KEY"),
		ExoscaleAPISecret: os.Getenv("EXOSCALE_API_SECRET"),
		ExoscaleEndpoint:  os.Getenv("EXOSCALE_ENDPOINT"),
		NatsURL:           os.Getenv("NATS_URL"),
		DatabaseDSN:       os.Getenv("DATABASE_DSN"),
	}

	// Set defaults
	if config.NatsURL == "" {
		config.NatsURL = "nats://localhost:4222"
	}

	if config.ExoscaleEndpoint == "" {
		config.ExoscaleEndpoint = "CHDk2" // Default to Switzerland
	}

	// VM expiration time in hours, default to 3 hours
	vmExpirationStr := os.Getenv("VM_EXPIRATION_HOURS")
	if vmExpirationStr == "" {
		config.VMExpirationTime = 3 * time.Hour
	} else {
		hours, err := time.ParseDuration(vmExpirationStr + "h")
		if err != nil {
			return nil, fmt.Errorf("invalid VM_EXPIRATION_HOURS: %w", err)
		}
		config.VMExpirationTime = hours
	}

	// Validate required fields
	if config.ExoscaleAPIKey == "" || config.ExoscaleAPISecret == "" {
		return nil, fmt.Errorf("missing Exoscale API credentials")
	}

	if config.DatabaseDSN == "" {
		return nil, fmt.Errorf("missing database connection string")
	}

	return config, nil
}
