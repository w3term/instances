package main

import (
	"time"
)

// VM represents a virtual machine instance
type VM struct {
	ID         string      `json:"id"`
	ExoscaleID string      `json:"exoscaleId"`
	Name       string      `json:"name"`
	IP         string      `json:"ip"`
	Busy       bool        `json:"busy"`
	UserID     interface{} `json:"userId"` // Using interface{} to handle different types
	CreatedAt  time.Time   `json:"created_at,omitempty"`
	ExpiresAt  time.Time   `json:"expires_at,omitempty"`
	Status     string      `json:"status,omitempty"`
}

// VMCreationResponse is the response to a VM creation request
type VMCreationResponse struct {
	VMID       string `json:"vmId"`
	ExoscaleID string `json:"exoscaleId"`
	RequestID  string `json:"requestId"`
	UserID     string `json:"userId"`
	Name       string `json:"name"`
	IP         string `json:"ip"`
	ExpiresAt  int64  `json:"expiresAt"`
	Status     string `json:"status"`
}

// VMStatus constants
const (
	VMStatusActive          = "active"
	VMStatusCreating        = "creating"
	VMStatusPendingDeletion = "pending_deletion"
	VMStatusDeleted         = "deleted"
	VMStatusFailed          = "failed"
)
