package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/nats-io/nats.go"
)

// SetupNATSSubscriptions sets up NATS subscriptions for VM management
func (m *VMManager) SetupNATSSubscriptions() error {
	// Subscribe to VM creation requests
	_, err := m.natsClient.Subscribe("vm.create", func(msg *nats.Msg) {
		log.Println("Received VM creation request")

		// Parse the request to get userId
		var request struct {
			UserID      string `json:"userId"`
			RequestID   string `json:"requestId"`
			RequestedAt int64  `json:"requestedAt"`
		}

		if err := json.Unmarshal(msg.Data, &request); err != nil {
			log.Printf("Failed to unmarshal VM creation request: %v", err)

			// Send error response if Reply subject is provided
			if msg.Reply != "" {
				errResponse := map[string]string{
					"status": "error",
					"error":  "Invalid request format",
				}
				errData, _ := json.Marshal(errResponse)
				m.natsClient.Publish(msg.Reply, errData)
			}
			return
		}

		// Send immediate acknowledgment if Reply subject is provided
		if msg.Reply != "" {
			response := map[string]interface{}{
				"status":    "accepted",
				"message":   "VM creation started",
				"requestId": request.RequestID,
			}
			respData, err := json.Marshal(response)
			if err != nil {
				log.Printf("Failed to marshal acknowledgment response: %v", err)
			} else {
				if err := m.natsClient.Publish(msg.Reply, respData); err != nil {
					log.Printf("Failed to send acknowledgment response: %v", err)
				} else {
					log.Println("Sent acknowledgment response for VM creation request")
				}
			}
		}

		// Start VM creation in a separate goroutine
		go func() {
			ctx := context.Background()

			// Use the requestId if provided, otherwise generate one
			requestID := request.RequestID
			if requestID == "" {
				requestID = fmt.Sprintf("req-%s", GenerateUniqueID(8))
			}

			log.Printf("Starting VM creation process (RequestID: %s, UserID: %s)", requestID, request.UserID)

			vm, err := m.createVM(ctx, request.UserID)
			if err != nil {
				log.Printf("Failed to create VM (RequestID: %s): %v", requestID, err)

				// Publish error notification
				errorResp := map[string]interface{}{
					"status":     "error",
					"request_id": requestID,
					"error":      err.Error(),
				}
				errData, _ := json.Marshal(errorResp)
				m.natsClient.Publish("vm.creation.error", errData)
				return
			}

			// Publish created VM info
			vmInfo := &VMCreationResponse{
				RequestID: requestID,
				UserID:    request.UserID,
				VMID:      vm.ID,
				Name:      vm.Name,
				IP:        vm.IP,
				ExpiresAt: vm.ExpiresAt.Unix(),
				Status:    vm.Status,
			}

			vmData, err := json.Marshal(vmInfo)
			if err != nil {
				log.Printf("Failed to marshal VM data (RequestID: %s): %v", requestID, err)
				return
			}

			if err := m.natsClient.Publish("vm.created", vmData); err != nil {
				log.Printf("Failed to publish vm.created message (RequestID: %s): %v", requestID, err)
				return
			}

			log.Printf("Published VM creation for %s (%s) with IP %s (RequestID: %s)",
				vm.Name, vm.ID, vm.IP, requestID)
		}()
	})

	if err != nil {
		return fmt.Errorf("failed to subscribe to vm.create: %w", err)
	}

	// Subscribe to VM deletion requests
	_, err = m.natsClient.Subscribe("vm.delete", func(msg *nats.Msg) {
		var vmRequest VMRequest
		if err := json.Unmarshal(msg.Data, &vmRequest); err != nil {
			log.Printf("Failed to unmarshal VM deletion request: %v", err)

			// Send error response if Reply subject is provided
			if msg.Reply != "" {
				errResponse := map[string]string{
					"status": "error",
					"error":  "Invalid request format",
				}
				errData, _ := json.Marshal(errResponse)
				m.natsClient.Publish(msg.Reply, errData)
			}
			return
		}

		// Send immediate acknowledgment if Reply subject is provided
		if msg.Reply != "" {
			response := map[string]interface{}{
				"status":  "accepted",
				"message": "VM deletion started",
				"vmId":    vmRequest.VMID,
			}
			respData, err := json.Marshal(response)
			if err != nil {
				log.Printf("Failed to marshal acknowledgment response: %v", err)
			} else {
				if err := m.natsClient.Publish(msg.Reply, respData); err != nil {
					log.Printf("Failed to send acknowledgment response: %v", err)
				} else {
					log.Println("Sent acknowledgment response for VM deletion request")
				}
			}
		}

		// Start VM deletion in a separate goroutine
		go func() {
			ctx := context.Background()
			err := m.deleteVM(ctx, vmRequest.VMID)
			if err != nil {
				log.Printf("Failed to delete VM %s: %v", vmRequest.VMID, err)

				// Publish error notification
				errorResp := map[string]interface{}{
					"status": "error",
					"vmId":   vmRequest.VMID,
					"error":  err.Error(),
				}
				errData, _ := json.Marshal(errorResp)
				m.natsClient.Publish("vm.deletion.error", errData)
				return
			}

			// Publish deleted VM confirmation
			deleteResp := map[string]interface{}{
				"status": "deleted",
				"vmId":   vmRequest.VMID,
			}
			deleteData, _ := json.Marshal(deleteResp)
			if err := m.natsClient.Publish("vm.deleted", deleteData); err != nil {
				log.Printf("Failed to publish vm.deleted message: %v", err)
				return
			}

			log.Printf("Published VM deletion confirmation for ID %s", vmRequest.VMID)
		}()
	})

	if err != nil {
		return fmt.Errorf("failed to subscribe to vm.delete: %w", err)
	}

	// Subscribe to VM status query requests
	_, err = m.natsClient.Subscribe("vm.query", func(msg *nats.Msg) {
		var query struct {
			UserID string `json:"userId"`
		}

		if err := json.Unmarshal(msg.Data, &query); err != nil {
			log.Printf("Failed to unmarshal VM query request: %v", err)
			return
		}

		// Only proceed if we have a Reply subject
		if msg.Reply == "" {
			log.Println("No reply subject for VM query, ignoring request")
			return
		}

		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			vms, err := m.db.GetVMsByUser(ctx, query.UserID)
			if err != nil {
				log.Printf("Error retrieving VMs for user %s: %v", query.UserID, err)
				errResp := map[string]interface{}{
					"status": "error",
					"error":  err.Error(),
				}
				errData, _ := json.Marshal(errResp)
				m.natsClient.Publish(msg.Reply, errData)
				return
			}

			// Send VMs to the requester
			response := map[string]interface{}{
				"status": "success",
				"vms":    vms,
				"count":  len(vms),
			}
			respData, _ := json.Marshal(response)
			m.natsClient.Publish(msg.Reply, respData)
			log.Printf("Sent %d VMs for user %s", len(vms), query.UserID)
		}()
	})

	if err != nil {
		return fmt.Errorf("failed to subscribe to vm.query: %w", err)
	}

	// In the SetupNATSSubscriptions function, add this handler
	_, err = m.natsClient.Subscribe("vm.session.check", func(msg *nats.Msg) {
		log.Println("Received VM session check request")

		var request struct {
			UserID     string `json:"userId"`
			TerminalID string `json:"terminalId"`
		}

		if err := json.Unmarshal(msg.Data, &request); err != nil {
			log.Printf("Failed to unmarshal VM session check request: %v", err)

			// Send error response if Reply subject is provided
			if msg.Reply != "" {
				errResponse := map[string]string{
					"status": "error",
					"error":  "Invalid request format",
				}
				errData, _ := json.Marshal(errResponse)
				m.natsClient.Publish(msg.Reply, errData)
			}
			return
		}

		// Only proceed if we have a Reply subject
		if msg.Reply == "" {
			log.Println("No reply subject for VM session check, ignoring request")
			return
		}

		// Process the request in a separate goroutine
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			// Check if the user is in cooldown
			// (This would be implemented in your database layer)
			inCooldown, cooldownInfo, err := m.db.CheckUserCooldown(ctx, request.UserID)
			if err != nil {
				log.Printf("Error checking cooldown for user %s: %v", request.UserID, err)
			}

			if inCooldown {
				// User is in cooldown, return cooldown info
				response := map[string]interface{}{
					"status":   "cooldown",
					"cooldown": cooldownInfo,
				}
				respData, _ := json.Marshal(response)
				m.natsClient.Publish(msg.Reply, respData)
				return
			}

			// Check if user has an existing active session
			vms, err := m.db.GetVMsByUser(ctx, request.UserID)
			if err != nil {
				log.Printf("Error retrieving VMs for user %s: %v", request.UserID, err)
				errResp := map[string]interface{}{
					"status": "error",
					"error":  err.Error(),
				}
				errData, _ := json.Marshal(errResp)
				m.natsClient.Publish(msg.Reply, errData)
				return
			}

			// Check if there are any active VMs for this user
			for _, vm := range vms {
				if vm.Status == VMStatusActive || vm.Status == VMStatusBusy {
					// User has an existing session
					response := map[string]interface{}{
						"status": "existing_session",
						"vmId":   vm.ID,
						"vmIp":   vm.IP,
					}
					respData, _ := json.Marshal(response)
					m.natsClient.Publish(msg.Reply, respData)
					return
				}
			}

			// Check if there's a pending VM creation for this user
			isPending, err := m.checkPendingVMCreation(ctx, request.UserID)
			if err != nil {
				log.Printf("Error checking pending VM creation: %v", err)
			}

			if isPending {
				// VM is being created
				response := map[string]interface{}{
					"status": "pending",
				}
				respData, _ := json.Marshal(response)
				m.natsClient.Publish(msg.Reply, respData)
				return
			}

			// Check if there's an available VM in the pool
			availableVM, err := m.findAvailableVM(ctx)
			if err != nil {
				log.Printf("Error finding available VM: %v", err)
			}

			if availableVM != nil {
				// There's a VM ready to use
				response := map[string]interface{}{
					"status": "ready",
					"vmId":   availableVM.ID,
					"vmIp":   availableVM.IP,
				}
				respData, _ := json.Marshal(response)
				m.natsClient.Publish(msg.Reply, respData)
				return
			}

			// No existing session, no pending VM, no available VM
			// Indicate that the client should request a new VM
			response := map[string]interface{}{
				"status": "need_vm",
			}
			respData, _ := json.Marshal(response)
			m.natsClient.Publish(msg.Reply, respData)
		}()
	})

	if err != nil {
		return fmt.Errorf("failed to subscribe to vm.session.check: %w", err)
	}

	log.Println("NATS subscriptions set up successfully")
	return nil
}

// checkAndDeleteExpiredVMs checks for expired VMs and initiates deletion process
func (m *VMManager) checkAndDeleteExpiredVMs(ctx context.Context) error {
	expiredVMs, err := m.db.GetExpiredVMs(ctx)
	if err != nil {
		return fmt.Errorf("error getting expired VMs: %w", err)
	}

	for _, vm := range expiredVMs {
		// Update VM status to pending_deletion
		if err := m.db.UpdateVMStatus(ctx, vm.ID, VMStatusPendingDeletion); err != nil {
			log.Printf("Error updating VM %s status: %v", vm.ID, err)
			continue
		}

		// Create notification payload
		var userID string
		if vm.UserID != nil {
			if id, ok := vm.UserID.(string); ok {
				userID = id
			}
		}

		// Create expiration message
		notification := map[string]interface{}{
			"vmId":   vm.ID,
			"name":   vm.Name,
			"ip":     vm.IP,
			"userId": userID,
			"reason": "expired",
		}

		notifData, err := json.Marshal(notification)
		if err != nil {
			log.Printf("Error marshaling VM expiration notification: %v", err)
			continue
		}

		// Send Request and wait for Reply with timeout
		msg, err := m.natsClient.Request("vm.expiring", notifData, 5*time.Second)
		if err != nil {
			log.Printf("Error or timeout on VM expiration notification for VM %s: %v", vm.ID, err)
			// Handle error case - maybe retry or mark VM for forced deletion
			continue
		}

		// Process response
		var response struct {
			Acknowledged bool   `json:"acknowledged"`
			Error        string `json:"error,omitempty"`
		}

		if err := json.Unmarshal(msg.Data, &response); err != nil {
			log.Printf("Error parsing expiration response for VM %s: %v", vm.ID, err)
			continue
		}

		if response.Acknowledged && response.Error == "" {
			log.Printf("Successfully notified clients of VM %s expiration, proceeding with deletion", vm.ID)

			// Now proceed with actual deletion
			if err := m.db.MarkVMDeleted(ctx, vm.ID); err != nil {
				log.Printf("Error deleting expired VM %s: %v", vm.ID, err)
			}

			// Then delete the actual VM resources
			if err := m.deleteVM(ctx, vm.ID); err != nil {
				log.Printf("Error deleting VM %s resources: %v", vm.ID, err)
			}
		} else {
			log.Printf("Failed to notify clients of VM %s expiration: %s", vm.ID, response.Error)
		}
	}

	return nil
}

// StartExpirationChecker starts a goroutine to periodically check for VM expirations
func (m *VMManager) StartExpirationChecker(ctx context.Context, checkInterval time.Duration) {
	log.Printf("Starting VM expiration checker with interval %s", checkInterval)

	ticker := time.NewTicker(checkInterval)
	go func() {
		for {
			select {
			case <-ctx.Done():
				ticker.Stop()
				log.Println("VM expiration checker stopped")
				return
			case <-ticker.C:
				if err := m.checkAndDeleteExpiredVMs(ctx); err != nil {
					log.Printf("Error checking expired VMs: %v", err)
				}
			}
		}
	}()
}
