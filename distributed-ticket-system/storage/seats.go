// Package storage manages the local seat state for a node.
package storage

import (
	"fmt"
	"sync"
)

// SeatStore is a thread-safe map of seat IDs to their booking status.
// Status values: "available" | "booked_by_nodeX"
type SeatStore struct {
	mu    sync.RWMutex
	seats map[string]string
}

// NewSeatStore returns a SeatStore initialised with 5 available seats.
func NewSeatStore() *SeatStore {
	s := &SeatStore{seats: make(map[string]string)}
	for i := 1; i <= 5; i++ {
		s.seats[seatKey(i)] = "available"
	}
	return s
}

// seatKey uses Sprintf so keys stay correct for seat counts beyond 9.
func seatKey(n int) string {
	return fmt.Sprintf("seat%d", n)
}

// GetAll returns a snapshot copy of all seats.
func (s *SeatStore) GetAll() map[string]string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	cp := make(map[string]string, len(s.seats))
	for k, v := range s.seats {
		cp[k] = v
	}
	return cp
}

// Get returns the status of a single seat and whether it exists.
func (s *SeatStore) Get(id string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.seats[id]
	return v, ok
}

// Set updates the status of a seat.
func (s *SeatStore) Set(id, status string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seats[id] = status
}

// LoadFromMap replaces all seat data with the provided map.
func (s *SeatStore) LoadFromMap(m map[string]string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seats = make(map[string]string, len(m))
	for k, v := range m {
		s.seats[k] = v
	}
}
