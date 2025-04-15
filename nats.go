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

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		// Forget if no Reply subject if provided
		if msg.Reply == "" {
			log.Println("No reply subject provided")
			return
		}

		// Parse the request to get userId
		var request struct {
			UserID      string `json:"userId"`
			RequestID   string `json:"requestId"`
			RequestedAt int64  `json:"requestedAt"`
		}

		if err := json.Unmarshal(msg.Data, &request); err != nil {
			log.Printf("Failed to unmarshal VM creation request: %v", err)

			errResponse := map[string]string{
				"status": "error",
				"error":  "Invalid request format",
			}
			errData, _ := json.Marshal(errResponse)
			m.natsClient.Publish(msg.Reply, errData)
			return
		}

		log.Printf("Received VM creation request for user %s", request.UserID)

		// Check if a VM is already associated to this user
		vm, err := m.db.GetUserVM(ctx, request.UserID)
		if err != nil {
			log.Printf("error retrieving VM for user %s: %w", request.UserID, err)
			errResp := map[string]interface{}{
				"status": "error",
				"error":  err.Error(),
			}
			errData, _ := json.Marshal(errResp)
			m.natsClient.Publish(msg.Reply, errData)
			return
		}

		// Do not go any further if the user already has a VM
		if vm != nil {
			log.Printf("user %s already has a VM which status is %s", request.UserID, vm.Status)

			var response map[string]interface{}
			response = make(map[string]interface{})
			response["userId"] = request.UserID
			response["vmId"] = vm.ID
			response["message"] = "VM found for user"
			response["status"] = vm.Status

			// Set IP address if VM is active
			if vm.Status == VMStatusActive {
				response["vmIp"] = vm.IP
			}

			respData, _ := json.Marshal(response)
			m.natsClient.Publish(msg.Reply, respData)
			return
		}

		// No VM found for the user

		// Create a VM in DB only to keep track of the creation step
		vm, err = m.initializeVMCreation(context.Background(), request.UserID)
		if err != nil {
			response := map[string]interface{}{
				"status": "error",
				"error":  err.Error(),
			}
			respData, _ := json.Marshal(response)
			msg.Respond(respData)
			return
		}

		// Send acknowledgment
		response := map[string]interface{}{
			"status":    "accepted",
			"message":   "VM creation started",
			"requestId": request.RequestID,
			"vmId":      vm.ID,
			"userId":    request.UserID,
		}
		respData, err := json.Marshal(response)
		if err != nil {
			log.Printf("Failed to marshal acknowledgment response: %v", err)
		} else {
			if err := msg.Respond(respData); err != nil {
				log.Printf("Failed to send acknowledgment response: %v", err)
			} else {
				log.Println("Sent acknowledgment response for VM creation request")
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

			// Create VM instance on infrastructure
			vm, err := m.createVM(ctx, request.UserID)
			if err != nil {
				log.Printf("Failed to create VM (RequestID: %s): %v", requestID, err)

				// Update VM status to failed
				updateErr := m.db.UpdateVMStatus(context.Background(), vm.ID, VMStatusFailed)
				if updateErr != nil {
					log.Printf("Failed to update VM status to failed: %v", updateErr)
				}

				// Publish error notification
				errorResp := map[string]interface{}{
					"status":     "error",
					"request_id": requestID,
					"error":      err.Error(),
				}
				errData, _ := json.Marshal(errorResp)
				m.natsClient.Publish("vm.creation.error", errData)
			}

			// Publish created VM info
			vmInfo := &VMCreationResponse{
				VMID:       vm.ID,
				ExoscaleID: vm.ExoscaleID,
				RequestID:  requestID,
				UserID:     request.UserID,
				Name:       vm.Name,
				IP:         vm.IP,
				ExpiresAt:  vm.ExpiresAt.Unix(),
				Status:     vm.Status,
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

	// Subscribe to session check queries
	_, err = m.natsClient.Subscribe("vm.check", func(msg *nats.Msg) {
		log.Println("Received VM session check request")

		// Only proceed if we have a Reply subject
		if msg.Reply == "" {
			log.Println("No reply subject for VM session check, ignoring request")
			return
		}

		var request struct {
			UserID     string `json:"userId"`
			TerminalID string `json:"terminalId"`
		}

		if err := json.Unmarshal(msg.Data, &request); err != nil {
			log.Printf("Failed to unmarshal VM session check request: %v", err)

			// Reply with error response
			errResponse := map[string]string{
				"status": "error",
				"error":  "Invalid request format",
			}
			errData, _ := json.Marshal(errResponse)
			m.natsClient.Publish(msg.Reply, errData)
			return
		}

		// Process the request in a separate goroutine
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			// Check if the user is in cooldown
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

			// Check if user has an existing VM
			vm, err := m.db.GetUserVM(ctx, request.UserID)
			if err != nil {
				log.Printf("error retrieving VM for user %s: %w", request.UserID, err)
				errResp := map[string]interface{}{
					"status": "error",
					"error":  err.Error(),
				}
				errData, _ := json.Marshal(errResp)
				m.natsClient.Publish(msg.Reply, errData)
				return
			}

			// Check status of existing VM is one is found
			// Only take into account VM with status VMStatusActive or VMStatusCreating
			if vm != nil {
				log.Printf("user %s already has a VM which status is %s", request.UserID, vm.Status)

				var response map[string]interface{}
				response = make(map[string]interface{})
				response["userId"] = request.UserID
				response["vmId"] = vm.ID
				response["message"] = "VM found for user"
				response["status"] = vm.Status

				// Set IP address if VM is active
				if vm.Status == VMStatusActive {
					response["vmIp"] = vm.IP
				}

				respData, _ := json.Marshal(response)
				m.natsClient.Publish(msg.Reply, respData)
				return
			}

			// No VM found for user
			// Indicate that the client should request a new VM
			response := map[string]interface{}{
				"status": "no_vm_for_user",
			}
			respData, _ := json.Marshal(response)
			m.natsClient.Publish(msg.Reply, respData)
		}()
	})

	if err != nil {
		return fmt.Errorf("failed to subscribe to vm.check: %w", err)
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

	log.Printf("expiredVMS: %v", expiredVMs)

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

			// Delete VM instance
			if err := m.deleteVM(ctx, vm.ExoscaleID); err != nil {
				log.Printf("Error deleting VM %s resources: %v", vm.ID, err)
				continue
			}

			// Mark VM as deleted in database
			if err := m.db.MarkVMDeleted(ctx, vm.ID); err != nil {
				log.Printf("Error marking VM as deleted in database: %v", err)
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
