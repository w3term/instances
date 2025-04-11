package main

import (
	"math/rand"
	"time"
)

// Initialize the random seed
func init() {
	rand.Seed(time.Now().UnixNano())
}

// GenerateUniqueID generates a random string for VM name
func GenerateUniqueID(length int) string {
	const charset = "abcdefghijklmnopqrstuvwxyz0123456789"
	result := make([]byte, length)
	for i := range result {
		result[i] = charset[rand.Intn(len(charset))]
	}
	return string(result)
}

// FormatDuration formats a duration to a human-readable string
func FormatDuration(d time.Duration) string {
	d = d.Round(time.Minute)
	h := d / time.Hour
	d -= h * time.Hour
	m := d / time.Minute

	if h > 0 {
		return time.Duration(h).String() + " " + time.Duration(m*time.Minute).String()
	}
	return time.Duration(m * time.Minute).String()
}
