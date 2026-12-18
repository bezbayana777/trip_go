// Package positions distributes committed positions to bounded local subscriptions.
package positions

import (
	"errors"
	"fmt"
	"sync"

	"github.com/google/uuid"

	domain "github.com/bezbayana777/trip_go/internal/domain/position"
)

var ErrSlowSubscriber = errors.New("position subscriber buffer full")

type Hub struct {
	mu          sync.Mutex
	capacity    int
	closed      bool
	subscribers map[uuid.UUID]map[*Subscription]struct{}
}
type Subscription struct {
	hub    *Hub
	tripID uuid.UUID
	items  chan domain.Position
	done   chan struct{}
	err    error
	closed bool
}

func New(capacity int) (*Hub, error) {
	if capacity < 1 {
		return nil, fmt.Errorf("position subscription buffer must be positive")
	}
	return &Hub{capacity: capacity, subscribers: make(map[uuid.UUID]map[*Subscription]struct{})}, nil
}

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
func (s *Subscription) Positions() <-chan domain.Position { return s.items }
func (s *Subscription) Done() <-chan struct{}             { return s.done }
func (s *Subscription) Err() error                        { s.hub.mu.Lock(); defer s.hub.mu.Unlock(); return s.err }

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

func (h *Hub) Complete(id uuid.UUID) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for s := range h.subscribers[id] {
		h.remove(s, nil)
	}
}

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
