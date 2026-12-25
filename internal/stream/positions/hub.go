// Package positions distributes committed positions to bounded local subscriptions.
package positions

import (
	"errors"
	"fmt"
	"sync"

	"github.com/google/uuid"

	domain "github.com/bezbayana777/trip_go/internal/domain/position"
)

// ErrSlowSubscriber indicates that a subscriber exhausted its position buffer.
var ErrSlowSubscriber = errors.New("position subscriber buffer full")

// Hub distributes positions to bounded subscriptions for each trip.
type Hub struct {
	mu          sync.Mutex
	capacity    int
	closed      bool
	subscribers map[uuid.UUID]map[*Subscription]struct{}
}

// Subscription receives positions and the terminal state of one subscription.
type Subscription struct {
	hub    *Hub
	tripID uuid.UUID
	items  chan domain.Position
	done   chan struct{}
	err    error
	closed bool
}

// New creates a hub with a positive per-subscriber buffer capacity.
func New(capacity int) (*Hub, error) {
	if capacity < 1 {
		return nil, fmt.Errorf("position subscription buffer must be positive")
	}
	return &Hub{capacity: capacity, subscribers: make(map[uuid.UUID]map[*Subscription]struct{})}, nil
}

// Subscribe registers a subscription, or returns a closed one after shutdown.
func (h *Hub) Subscribe(id uuid.UUID) *Subscription {
	h.mu.Lock()
	defer h.mu.Unlock()
	s := &Subscription{hub: h, tripID: id, items: make(chan domain.Position, h.capacity), done: make(chan struct{})}
	if h.closed {
		s.closed = true
		close(s.items)
		close(s.done)
		return s
	}
	if h.subscribers[id] == nil {
		h.subscribers[id] = make(map[*Subscription]struct{})
	}
	h.subscribers[id][s] = struct{}{}
	return s
}

// Positions returns the channel of committed positions.
func (s *Subscription) Positions() <-chan domain.Position { return s.items }

// Done returns the channel closed when the subscription ends.
func (s *Subscription) Done() <-chan struct{} { return s.done }

// Err returns the terminal subscription error, if any.
func (s *Subscription) Err() error { s.hub.mu.Lock(); defer s.hub.mu.Unlock(); return s.err }

// Close unregisters the subscription and closes its channels.
func (s *Subscription) Close() { s.hub.mu.Lock(); defer s.hub.mu.Unlock(); s.hub.remove(s, nil) }

// remove closes channels under the same mutex used by Publish. Buffered positions
// remain available for a normal finish; overflow is reported separately.
func (h *Hub) remove(s *Subscription, err error) {
	if s.closed {
		return
	}
	s.closed = true
	s.err = err
	delete(h.subscribers[s.tripID], s)
	if len(h.subscribers[s.tripID]) == 0 {
		delete(h.subscribers, s.tripID)
	}
	close(s.items)
	close(s.done)
}

// Publish delivers a position without blocking on slow subscribers.
func (h *Hub) Publish(p domain.Position) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for s := range h.subscribers[p.TripID] {
		select {
		case s.items <- p:
		default:
			h.remove(s, ErrSlowSubscriber)
		}
	}
}

// Complete closes subscriptions for a completed trip.
func (h *Hub) Complete(id uuid.UUID) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for s := range h.subscribers[id] {
		h.remove(s, nil)
	}
}

// Close closes all subscriptions and stops accepting new ones.
func (h *Hub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.closed = true
	for _, subscriptions := range h.subscribers {
		for s := range subscriptions {
			h.remove(s, nil)
		}
	}
}
