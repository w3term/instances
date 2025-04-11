// helpers.go
package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"time"
)

// checkPendingVMCreation checks if there's already a VM being created for this user
func (m *VMManager) checkPendingVMCreation(ctx context.Context, userId string) (bool, error) {
	// Query the database for any VM in "creating" state for this user
	var count int

	err := m.db.db.QueryRowContext(ctx, `
		SELECT COUNT(*) 
		FROM vms v
		JOIN user_vm_mappings u ON v.id = u.vm_id
		WHERE u.user_id = $1 
		AND v.status = $2
	`, userId, "creating").Scan(&count)

	if err != nil {
		return false, fmt.Errorf("error checking pending VM creation: %w", err)
	}

	return count > 0, nil
}

// findAvailableVM looks for an existing VM that is ready but not assigned to any user
func (m *VMManager) findAvailableVM(ctx context.Context) (*VM, error) {
	// Find a VM that is active but not assigned to any user
	rows, err := m.db.db.QueryContext(ctx, `
		SELECT v.id, v.name, v.ip, v.status, v.expires_at
		FROM vms v
		LEFT JOIN user_vm_mappings u ON v.id = u.vm_id
		WHERE v.status = $1
		AND u.id IS NULL
		LIMIT 1
	`, VMStatusActive)

	if err != nil {
		return nil, fmt.Errorf("error querying available VMs: %w", err)
	}
	defer rows.Close()

	if !rows.Next() {
		// No available VM found
		return nil, nil
	}

	var vm VM
	var status string
	var expiresAt time.Time

	if err := rows.Scan(&vm.ID, &vm.Name, &vm.IP, &status, &expiresAt); err != nil {
		return nil, fmt.Errorf("error scanning VM row: %w", err)
	}

	vm.Status = status
	vm.ExpiresAt = expiresAt

	return &vm, nil
}

// CheckUserCooldown checks if a user is in cooldown period
func (m *DBManager) CheckUserCooldown(ctx context.Context, userID string) (bool, map[string]interface{}, error) {
	// Check if the user has any cooldown entry in the database
	var expiryTime time.Time
	var reason string

	err := m.db.QueryRowContext(ctx, `
		SELECT expires_at, reason 
		FROM user_cooldowns 
		WHERE user_id = $1 AND expires_at > NOW()
		ORDER BY expires_at DESC 
		LIMIT 1
	`, userID).Scan(&expiryTime, &reason)

	if err != nil {
		if err == sql.ErrNoRows {
			// No active cooldown
			return false, nil, nil
		}
		return false, nil, fmt.Errorf("error checking user cooldown: %w", err)
	}

	// User is in cooldown, format the info
	formattedTime := expiryTime.Format("15:04")

	cooldownInfo := map[string]interface{}{
		"expiryTimestamp": expiryTime.UnixMilli(),
		"formattedTime":   formattedTime,
		"reason":          reason,
	}

	return true, cooldownInfo, nil
}

// SetUserCooldown sets a cooldown period for a user
func (m *DBManager) SetUserCooldown(ctx context.Context, userID string, duration time.Duration, reason string) error {
	expiresAt := time.Now().Add(duration)

	log.Printf("Setting cooldown for user %s until %s for reason: %s",
		userID, expiresAt.Format(time.RFC3339), reason)

	// Using upsert to handle the case where a cooldown already exists
	_, err := m.db.ExecContext(ctx, `
		INSERT INTO user_cooldowns (user_id, expires_at, reason)
		VALUES ($1, $2, $3)
		ON CONFLICT (user_id, reason) 
		DO UPDATE SET expires_at = $2, created_at = CURRENT_TIMESTAMP
	`, userID, expiresAt, reason)

	if err != nil {
		return fmt.Errorf("error setting user cooldown: %w", err)
	}

	return nil
}
