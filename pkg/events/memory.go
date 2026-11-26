package events

import (
	"context"
	"sync"
)

// Bus is an in-memory broker for tests and single-process demos.
//
// It mimics the Kafka guarantees that matter to our code: messages are
// delivered in order, each group receives every message, and a message whose
// handler fails is delivered AGAIN (at-least-once), just as Kafka redelivers
// an uncommitted offset.
type Bus struct {
	mu     sync.Mutex
	topics map[string][]Message               // the append-only log per topic (like a Kafka partition)
	cond   *sync.Cond                         // wakes subscribers when a message arrives
	offset map[string]map[string]int          // topic → group → next index to read
	failOn func(topic string, m Message) bool // test hook: make Publish fail
}

// NewBus returns an empty bus.
func NewBus() *Bus {
	b := &Bus{topics: map[string][]Message{}, offset: map[string]map[string]int{}}
	b.cond = sync.NewCond(&b.mu)
	return b
}

// FailPublishWhen makes Publish fail while fn returns true (to test retries).
func (b *Bus) FailPublishWhen(fn func(topic string, m Message) bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.failOn = fn
}

// Publish appends messages to the topic's log.
func (b *Bus) Publish(_ context.Context, topic string, msgs ...Message) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, m := range msgs {
		if b.failOn != nil && b.failOn(topic, m) {
			return errBrokerDown
		}
	}
	for _, m := range msgs {
		m.Topic = topic
		b.topics[topic] = append(b.topics[topic], m)
	}
	b.cond.Broadcast() // wake every waiting subscriber
	return nil
}

type busError string

func (e busError) Error() string { return string(e) }

const errBrokerDown = busError("broker unavailable")

// Messages returns a copy of a topic's log (for assertions in tests).
func (b *Bus) Messages(topic string) []Message {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]Message(nil), b.topics[topic]...)
}

// Subscribe delivers messages to h. If h fails, the SAME message is retried
// (the offset only moves forward after success), like an uncommitted Kafka offset.
func (b *Bus) Subscribe(ctx context.Context, topic, group string, h Handler) error {
	// Wake the waiting loop when ctx ends, so Subscribe can return.
	stop := context.AfterFunc(ctx, func() {
		b.mu.Lock()
		b.cond.Broadcast()
		b.mu.Unlock()
	})
	defer stop()

	b.mu.Lock()
	if b.offset[topic] == nil {
		b.offset[topic] = map[string]int{}
	}
	for {
		for ctx.Err() == nil && b.offset[topic][group] >= len(b.topics[topic]) {
			b.cond.Wait() // releases the lock while sleeping, re-takes it on wake-up
		}
		if ctx.Err() != nil {
			b.mu.Unlock()
			return nil
		}
		m := b.topics[topic][b.offset[topic][group]]
		b.mu.Unlock()
		err := h(ctx, m) // never call user code while holding our lock
		b.mu.Lock()
		if err == nil {
			b.offset[topic][group]++ // "commit": move past this message
		}
	}
}
