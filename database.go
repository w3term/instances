package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"time"

	_ "github.com/lib/pq"
)

// DBManager handles database operations
type DBManager struct {
	db *sql.DB
}

// NewDBManager creates a new database manager
func NewDBManager(dsn string) (*DBManager, error) {
	// Connect to database - PostgreSQL uses a different connection string format
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, fmt.Errorf("error connecting to database: %w", err)
	}

	// Test database connection
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, fmt.Errorf("error pinging database: %w", err)
	}

	// Configure connection pool
	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(5 * time.Minute)

	return &DBManager{
		db: db,
	}, nil
}

// InitTables creates necessary tables if they don't exist
func (m *DBManager) InitTables() error {
	log.Println("Initializing database tables...")

	// Create VM status enum type (PostgreSQL uses custom enum types)
	_, err := m.db.Exec(`
		DO $$ 
		BEGIN
			IF NOT EXISTS (SELECT 1 FROM pg_type WHERE typname = 'vm_status') THEN
				CREATE TYPE vm_status AS ENUM ('active', 'busy', 'pending_deletion', 'deleted');
			END IF;
		END $$;
	`)
	if err != nil {
		return fmt.Errorf("error creating vm_status enum type: %w", err)
	}

	// Create vms table
	_, err = m.db.Exec(`
		CREATE TABLE IF NOT EXISTS vms (
			id VARCHAR(36) PRIMARY KEY,
			name VARCHAR(255) NOT NULL,
			ip VARCHAR(45) NOT NULL,
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			expires_at TIMESTAMP NOT NULL,
			status VARCHAR(20) DEFAULT 'active'
		)
	`)
	if err != nil {
		return fmt.Errorf("error creating vms table: %w", err)
	}

	// Create user_vm_mappings table
	_, err = m.db.Exec(`
		CREATE TABLE IF NOT EXISTS user_vm_mappings (
			id SERIAL PRIMARY KEY,
			user_id VARCHAR(255) NOT NULL,
			vm_id VARCHAR(36) NOT NULL,
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			FOREIGN KEY (vm_id) REFERENCES vms(id),
			UNIQUE (user_id, vm_id)
		)
	`)
	if err != nil {
		return fmt.Errorf("error creating user_vm_mappings table: %w", err)
	}

	// Create user_cooldowns table
	_, err = m.db.Exec(`
	CREATE TABLE IF NOT EXISTS user_cooldowns (
		id SERIAL PRIMARY KEY,
		user_id VARCHAR(255) NOT NULL,
		expires_at TIMESTAMP NOT NULL,
		reason VARCHAR(50) NOT NULL DEFAULT 'session_timeout',
		created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
		UNIQUE (user_id, reason)
	)
	`)
	if err != nil {
		return fmt.Errorf("error creating user_cooldowns table: %w", err)
	}

	log.Println("Database tables initialized successfully")
	return nil
}

// SaveVM stores VM information in the database (PostgreSQL syntax)
func (m *DBManager) SaveVM(ctx context.Context, vm *VM, expiresAt time.Time) error {
	log.Printf("Saving VM %s (%s) to database", vm.Name, vm.ID)

	// Begin transaction
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("error beginning transaction: %w", err)
	}
	defer func() {
		if err != nil {
			tx.Rollback()
			return
		}
	}()

	// Insert VM information - use $1, $2 style placeholders for PostgreSQL
	_, err = tx.ExecContext(ctx, `
		INSERT INTO vms (id, name, ip, expires_at, status)
		VALUES ($1, $2, $3, $4, $5)
	`, vm.ID, vm.Name, vm.IP, expiresAt, "busy")
	if err != nil {
		return fmt.Errorf("error inserting VM record: %w", err)
	}

	// Insert user-VM mapping if userId is provided
	if vm.UserID != nil {
		userId, ok := vm.UserID.(string)
		if !ok {
			return fmt.Errorf("expected UserID to be string, got %T", vm.UserID)
		}

		_, err = tx.ExecContext(ctx, `
			INSERT INTO user_vm_mappings (user_id, vm_id)
			VALUES ($1, $2)
		`, userId, vm.ID)
		if err != nil {
			return fmt.Errorf("error inserting user-VM mapping: %w", err)
		}
	}

	// Commit transaction
	if err = tx.Commit(); err != nil {
		return fmt.Errorf("error committing transaction: %w", err)
	}

	log.Printf("Successfully saved VM %s (%s) to database", vm.Name, vm.ID)
	return nil
}

// UpdateVMStatus updates the status of a VM in the database
func (m *DBManager) UpdateVMStatus(ctx context.Context, vmID string, status string) error {
	log.Printf("Updating VM %s status to %s", vmID, status)

	result, err := m.db.ExecContext(ctx, `
		UPDATE vms
		SET status = $1
		WHERE id = $2
	`, status, vmID)
	if err != nil {
		return fmt.Errorf("error updating VM status: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("error getting rows affected: %w", err)
	}

	if rowsAffected == 0 {
		return fmt.Errorf("VM with ID %s not found in database", vmID)
	}

	log.Printf("Successfully updated VM %s status to %s", vmID, status)
	return nil
}

// GetExpiredVMs retrieves VMs that have passed their expiration time
func (m *DBManager) GetExpiredVMs(ctx context.Context) ([]*VM, error) {
	log.Println("Checking for expired VMs...")

	rows, err := m.db.QueryContext(ctx, `
		SELECT v.id, v.name, v.ip, u.user_id
		FROM vms v
		LEFT JOIN user_vm_mappings u ON v.id = u.vm_id
		WHERE v.expires_at <= NOW()
		AND (v.status = $1 OR v.status = $2)
	`, VMStatusActive, VMStatusBusy)
	if err != nil {
		return nil, fmt.Errorf("error querying expired VMs: %w", err)
	}
	defer rows.Close()

	var vms []*VM
	for rows.Next() {
		var vm VM
		var userID sql.NullString
		if err := rows.Scan(&vm.ID, &vm.Name, &vm.IP, &userID); err != nil {
			return nil, fmt.Errorf("error scanning VM row: %w", err)
		}

		if userID.Valid {
			vm.UserID = userID.String
		}
		vm.DeletionNeeded = true
		vm.Status = VMStatusActive

		vms = append(vms, &vm)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating VM rows: %w", err)
	}

	log.Printf("Found %d expired VMs", len(vms))
	return vms, nil
}

// GetVMsByUser retrieves all VMs associated with a specific user
func (m *DBManager) GetVMsByUser(ctx context.Context, userID string) ([]*VM, error) {
	log.Printf("Retrieving VMs for user %s", userID)

	rows, err := m.db.QueryContext(ctx, `
		SELECT v.id, v.name, v.ip, v.status, v.expires_at
		FROM vms v
		JOIN user_vm_mappings u ON v.id = u.vm_id
		WHERE u.user_id = $1
		AND v.status != $2
	`, userID, VMStatusDeleted)
	if err != nil {
		return nil, fmt.Errorf("error querying user VMs: %w", err)
	}
	defer rows.Close()

	var vms []*VM
	for rows.Next() {
		var vm VM
		var status string
		var expiresAt time.Time
		if err := rows.Scan(&vm.ID, &vm.Name, &vm.IP, &status, &expiresAt); err != nil {
			return nil, fmt.Errorf("error scanning VM row: %w", err)
		}

		vm.UserID = userID
		vm.Busy = (status == VMStatusBusy)
		vm.DeletionNeeded = (status == VMStatusPendingDeletion)
		vm.Status = status
		vm.ExpiresAt = expiresAt

		vms = append(vms, &vm)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating VM rows: %w", err)
	}

	log.Printf("Found %d VMs for user %s", len(vms), userID)
	return vms, nil
}

// MarkVMDeleted marks a VM as deleted in the database
func (m *DBManager) MarkVMDeleted(ctx context.Context, vmID string) error {
	return m.UpdateVMStatus(ctx, vmID, VMStatusDeleted)
}

// Close closes the database connection
func (m *DBManager) Close() error {
	if m.db != nil {
		return m.db.Close()
	}
	return nil
}
