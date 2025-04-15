package main

import (
	"fmt"
	"log"

	egoscale "github.com/exoscale/egoscale/v3"
	"github.com/exoscale/egoscale/v3/credentials"
	"github.com/nats-io/nats.go"
)

// VMManager handles VM operations
type VMManager struct {
	config     *Config
	exoClient  *egoscale.Client
	natsClient *nats.Conn
	db         *DBManager
}

// NewVMManager creates a new VM manager
func NewVMManager(cfg *Config) (*VMManager, error) {
	// Create Exoscale client
	creds := credentials.NewStaticCredentials(cfg.ExoscaleAPIKey, cfg.ExoscaleAPISecret)
	client, err := egoscale.NewClient(
		creds,
		egoscale.ClientOptWithEndpoint(getExoscaleEndpoint(cfg.ExoscaleEndpoint)),
	)
	if err != nil {
		return nil, fmt.Errorf("error creating Exoscale client: %w", err)
	}

	// Connect to NATS
	nc, err := nats.Connect(cfg.NatsURL)
	if err != nil {
		return nil, fmt.Errorf("error connecting to NATS: %w", err)
	}

	// Create database manager
	dbManager, err := NewDBManager(cfg.DatabaseDSN)
	if err != nil {
		nc.Close() // Close NATS connection if DB connection fails
		return nil, fmt.Errorf("error creating database manager: %w", err)
	}

	return &VMManager{
		config:     cfg,
		exoClient:  client,
		natsClient: nc,
		db:         dbManager,
	}, nil
}

// InitDatabase initializes the database tables
func (m *VMManager) InitDatabase() error {
	return m.db.InitTables()
}

// Close closes all connections
func (m *VMManager) Close() {
	if m.natsClient != nil {
		m.natsClient.Close()
	}
	if m.db != nil {
		m.db.Close()
	}
	log.Println("VM manager connections closed")
}

// Helper function to map endpoint string to Exoscale endpoint
func getExoscaleEndpoint(endpoint string) egoscale.Endpoint {
	switch endpoint {
	case "CHDk2":
		return egoscale.CHDk2
	case "CHGva2":
		return egoscale.CHGva2
	case "ATVie1":
		return egoscale.ATVie1
	case "ATVie2":
		return egoscale.ATVie2
	case "DEFra1":
		return egoscale.DEFra1
	default:
		// Default to Switzerland
		return egoscale.CHDk2
	}
}
