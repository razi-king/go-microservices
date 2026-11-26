// Package dedupe remembers which message ids were already processed, so a
// consumer can skip duplicates.
//
// WHY DUPLICATES HAPPEN: Kafka guarantees "at-least-once" delivery. If a
// consumer processes a message but crashes before committing its offset, the
// message is delivered again after restart. Sending the confirmation email
// twice is the visible result. Remembering processed ids prevents it.
//
// WHY A BOUNDED LRU AND NOT A PLAIN MAP? A map of every id ever seen grows
// forever and eventually exhausts memory. Duplicates arrive close together in
// time (a redelivery after a crash, a retried publish), so remembering only
// the most recent N ids catches practically all of them in fixed memory.
// When full, the LEAST RECENTLY seen id is forgotten.
//
// It is the same hash map + doubly linked list idea as Project 1's LRU cache,
// here built on Go's container/list to show the standard-library version.
package dedupe

import (
	"container/list"
	"sync"
)

// Set is a fixed-capacity, concurrency-safe LRU set of strings.
type Set struct {
	mu    sync.Mutex
	cap   int
	order *list.List               // front = most recent; each element's Value is the id
	index map[string]*list.Element // id → its list element: O(1) find, O(1) move/remove
}

// New returns a set that remembers at most capacity ids.
func New(capacity int) *Set {
	return &Set{cap: capacity, order: list.New(), index: make(map[string]*list.Element, capacity)}
}

// Seen reports whether id is already in the set.
func (s *Set) Seen(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.index[id]; ok {
		s.order.MoveToFront(e) // a recent duplicate makes it "fresh" again
		return true
	}
	return false
}

// Add records id. Call it only AFTER the message was processed successfully;
// otherwise a failed message would be skipped on redelivery.
func (s *Set) Add(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.index[id]; ok {
		s.order.MoveToFront(e)
		return
	}
	s.index[id] = s.order.PushFront(id)
	if s.order.Len() > s.cap {
		oldest := s.order.Back()
		s.order.Remove(oldest)
		delete(s.index, oldest.Value.(string))
	}
}

// Len returns how many ids are remembered.
func (s *Set) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.order.Len()
}
