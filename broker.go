package veritystream

import (
	"context"
	"sync"
)

// BrokerEnvelope wraps a Message with the originating Hub NodeID so clustered
// Hub nodes can avoid re-processing their own broadcasts.
type BrokerEnvelope struct {
	NodeID  string  `json:"node_id"`
	Message Message `json:"message"`
}

// Broker defines a pluggable distributed PubSub transport (e.g. Redis, NATS, Kafka, or MemoryBroker)
// allowing multiple VerityStream Hub instances to broadcast messages across nodes.
type Broker interface {
	// Publish distributes a message envelope from a node to all subscribed cluster nodes.
	Publish(ctx context.Context, env BrokerEnvelope) error
	// Subscribe registers a callback for envelopes published across the cluster until ctx is cancelled.
	Subscribe(ctx context.Context, handler func(env BrokerEnvelope)) error
	// Close releases any underlying broker connections.
	Close() error
}

// MemoryBroker is a thread-safe in-memory PubSub Broker useful for testing multi-node
// Hub clustering or bridging multiple isolated Hub instances within a single process.
type MemoryBroker struct {
	mu      sync.RWMutex
	subs    map[int]func(env BrokerEnvelope)
	nextID  int
	closed  bool
}

// NewMemoryBroker creates a new in-memory distributed Broker.
func NewMemoryBroker() *MemoryBroker {
	return &MemoryBroker{
		subs: make(map[int]func(env BrokerEnvelope)),
	}
}

// Publish dispatches the envelope to all active subscribers.
func (mb *MemoryBroker) Publish(ctx context.Context, env BrokerEnvelope) error {
	mb.mu.RLock()
	if mb.closed {
		mb.mu.RUnlock()
		return ErrHubClosed
	}
	handlers := make([]func(env BrokerEnvelope), 0, len(mb.subs))
	for _, fn := range mb.subs {
		handlers = append(handlers, fn)
	}
	mb.mu.RUnlock()

	for _, fn := range handlers {
		fn(env)
	}
	return nil
}

// Subscribe registers handler until ctx is done or the broker is closed.
func (mb *MemoryBroker) Subscribe(ctx context.Context, handler func(env BrokerEnvelope)) error {
	mb.mu.Lock()
	if mb.closed {
		mb.mu.Unlock()
		return ErrHubClosed
	}
	id := mb.nextID
	mb.nextID++
	mb.subs[id] = handler
	mb.mu.Unlock()

	<-ctx.Done()

	mb.mu.Lock()
	delete(mb.subs, id)
	mb.mu.Unlock()
	return nil
}

// Close disconnects all subscribers on the MemoryBroker.
func (mb *MemoryBroker) Close() error {
	mb.mu.Lock()
	defer mb.mu.Unlock()
	mb.closed = true
	mb.subs = make(map[int]func(env BrokerEnvelope))
	return nil
}
