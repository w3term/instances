package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"time"

	egoscale "github.com/exoscale/egoscale/v3"
)

// Default VM templates and instance types
var (
	defaultTemplateID     = "a9ef2ae3-f34c-4265-a207-3e7a4747b1d4" // Update with your template ID
	defaultInstanceTypeID = "c6f99499-7f59-4138-9427-a09db13af2bc" // Update with your instance type
)

// Creates a new VM using the Exoscale API
func (m *VMManager) createVM(ctx context.Context, userId string) (*VM, error) {
	log.Println("Creating a new VM instance on Exoscale infrastructure")

	// Get the VM database entry that should already be created
	vm, err := m.db.GetUserVM(ctx, userId)
	if err != nil {
		return nil, fmt.Errorf("error retrieving VM for user %s: %w", userId, err)
	}

	// A VM database entry must already be there (created by initializeVMCreation)
	if vm == nil {
		return nil, fmt.Errorf("initial VM not retrieved for user %s", userId)
	}

	// VM should still have the VMStatusCreating status in DB

	if vm.Status != VMStatusCreating {
		return nil, fmt.Errorf("initial VM for user %s does not have the status %s", userId, VMStatusCreating)
	}

	// Create VM instance
	op, err := m.exoClient.CreateInstance(ctx, egoscale.CreateInstanceRequest{
		Name:         vm.Name,
		DiskSize:     50,
		Template:     &egoscale.Template{ID: egoscale.UUID(defaultTemplateID)},
		InstanceType: &egoscale.InstanceType{ID: egoscale.UUID(defaultInstanceTypeID)},
	})

	if err != nil {
		return nil, fmt.Errorf("error creating instance: %w", err)
	}

	// Wait for the operation to complete
	if err := m.waitForOperation(ctx, op.ID); err != nil {
		return nil, fmt.Errorf("error waiting for instance creation operation: %w", err)
	}

	// Get the instance details
	instance, err := m.exoClient.GetInstance(ctx, op.Reference.ID)
	if err != nil {
		return nil, fmt.Errorf("error getting instance details: %w", err)
	}

	// Extract IP address
	ipAddress := instance.PublicIP.String()

	// Wait for SSH port to be open
	log.Printf("Waiting for SSH (port 22) to be ready on VM %s (%s)...", instance.Name, ipAddress)
	if err := m.waitForSSHPort(ipAddress, 22, 3*time.Minute); err != nil {
		return nil, fmt.Errorf("error waiting for SSH to be ready: %w", err)
	}
	log.Printf("SSH is ready on VM %s (%s)", instance.Name, ipAddress)

	// Update VM object with Exoscale information
	vm.ExoscaleID = instance.ID.String()
	vm.IP = ipAddress
	vm.Busy = true
	vm.Status = VMStatusActive

	// Calculate VM expiration time
	expiresAt := time.Now().Add(m.config.VMExpirationTime)
	vm.ExpiresAt = expiresAt

	// Update VM in database with Exoscale information
	if err := m.db.UpdateVM(ctx, vm); err != nil {
		log.Printf("WARNING: Failed to update VM in database: %v", err)
	}

	log.Printf("Created new VM: %s (%s) with Exoscale ID %s, IP %s, expires at %s",
		vm.Name, vm.ID, vm.ExoscaleID, vm.IP, expiresAt.Format(time.RFC3339))
	return vm, nil
}

// Deletes a VM and waits for the operation to complete
func (m *VMManager) deleteVM(ctx context.Context, exoscaleID string) error {
	log.Printf("Deleting VM with exoscaleID %s", exoscaleID)

	// Parse the VM ID string into a UUID
	parsedExoscaleID, err := egoscale.ParseUUID(exoscaleID)
	if err != nil {
		return fmt.Errorf("error parsing VM with ExoscaleID %s: %w", exoscaleID, err)
	}

	// Delete the instance
	op, err := m.exoClient.DeleteInstance(ctx, parsedExoscaleID)
	if err != nil {
		return fmt.Errorf("error deleting VM with ExoscaleID %s: %w", exoscaleID, err)
	}

	// Wait for the operation to complete
	if err := m.waitForOperation(ctx, op.ID); err != nil {
		return fmt.Errorf("error waiting for VM deletion operation: %w", err)
	}

	log.Printf("Successfully deleted VM with ExoscaleID %s", exoscaleID)
	return nil
}

// waitForOperation follows the operation progress
func (m *VMManager) waitForOperation(ctx context.Context, operationID egoscale.UUID) error {
	// Create a timeout context to prevent infinite waiting
	timeoutCtx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()

	// Poll interval
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	log.Printf("Waiting for operation %s to complete...", operationID)

	for {
		select {
		case <-timeoutCtx.Done():
			return fmt.Errorf("operation timed out after 10 minutes")
		case <-ticker.C:
			// Get operation status
			op, err := m.exoClient.GetOperation(ctx, operationID)
			if err != nil {
				return fmt.Errorf("failed to get operation status: %w", err)
			}

			// Check operation state
			switch op.State {
			case "success":
				log.Printf("Operation %s completed successfully", operationID)
				return nil
			case "failure":
				return fmt.Errorf("operation %s failed", operationID)
			default:
				log.Printf("Operation %s in progress (state: %s)...", operationID, op.State)
			}
		}
	}
}

// waitForSSHPort checks if the SSH port is open and ready
func (m *VMManager) waitForSSHPort(ip string, port int, timeout time.Duration) error {
	// Create a timeout context
	deadline := time.Now().Add(timeout)
	address := net.JoinHostPort(ip, fmt.Sprintf("%d", port))

	// Initial backoff - start with 2 seconds
	backoff := 2 * time.Second
	maxBackoff := 15 * time.Second

	log.Printf("Starting checks for SSH on %s", address)

	for attempt := 1; time.Now().Before(deadline); attempt++ {
		conn, err := net.DialTimeout("tcp", address, 5*time.Second)
		if err == nil {
			// Successfully connected
			conn.Close()
			log.Printf("SSH port is open after %d attempts", attempt)
			return nil
		}

		// Log the failure
		log.Printf("SSH port check attempt %d failed: %v", attempt, err)

		// Calculate next backoff with exponential increase, capped at maxBackoff
		nextBackoff := backoff * 2
		if nextBackoff > maxBackoff {
			nextBackoff = maxBackoff
		}
		backoff = nextBackoff

		// Sleep until next attempt or until deadline
		sleepTime := backoff
		if time.Now().Add(sleepTime).After(deadline) {
			// Adjust sleep time to not exceed deadline
			sleepTime = time.Until(deadline)
		}

		log.Printf("Waiting %v before next SSH check attempt", sleepTime)
		time.Sleep(sleepTime)
	}

	return fmt.Errorf("SSH port did not open on %s within %s", address, timeout)
}
