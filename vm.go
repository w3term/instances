package main

import (
	"time"
)

// VM represents a virtual machine instance
type VM struct {
	ID             string      `json:"id"`
	Name           string      `json:"name"`
	IP             string      `json:"ip"`
	Busy           bool        `json:"busy"`
	UserID         interface{} `json:"userId"` // Using interface{} to handle different types
	DeletionNeeded bool        `json:"deletion_needed"`
	CreatedAt      time.Time   `json:"created_at,omitempty"`
	ExpiresAt      time.Time   `json:"expires_at,omitempty"`
	Status         string      `json:"status,omitempty"`
}

// VMRequest represents a request to manage a VM
type VMRequest struct {
	RequestID   string `json:"requestId"`
	UserID      string `json:"userId"`
	VMID        string `json:"vmId,omitempty"`
	RequestedAt int64  `json:"requestedAt,omitempty"`
}

// VMCreationResponse represents the response to a VM creation request
type VMCreationResponse struct {
	RequestID string `json:"requestId"`
	UserID    string `json:"userId"`
	VMID      string `json:"vmId"`
	Name      string `json:"name"`
	IP        string `json:"ip"`
	ExpiresAt int64  `json:"expiresAt"`
	Status    string `json:"status"`
}

// VMStatus constants
const (
	VMStatusActive          = "active"
	VMStatusBusy            = "busy"
	VMStatusCreating        = "creating"
	VMStatusPendingDeletion = "pending_deletion"
	VMStatusDeleted         = "deleted"
)
