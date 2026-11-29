package app

import (
	"sync"

	"github.com/ovh-buy/server/internal/types"
)

type QuotaSignals struct {
	mu        sync.Mutex
	listeners map[chan struct{}]map[string]bool
}

// Subscribe before checking quota so releases during an attempt are observed.
func (bus *QuotaSignals) Subscribe(items []types.QueueItem) (<-chan struct{}, func()) {
	groups := make(map[string]bool)
	for _, item := range items {
		if item.OrderGroup != "" {
			groups[item.OrderGroup] = true
		}
	}
	if len(groups) == 0 {
		return nil, func() {}
	}
	wake := make(chan struct{}, 1)
	bus.mu.Lock()
	if bus.listeners == nil {
		bus.listeners = make(map[chan struct{}]map[string]bool)
	}
	bus.listeners[wake] = groups
	bus.mu.Unlock()
	return wake, func() {
		bus.mu.Lock()
		delete(bus.listeners, wake)
		bus.mu.Unlock()
	}
}

func (bus *QuotaSignals) Publish(group string) {
	if group == "" {
		return
	}
	bus.mu.Lock()
	defer bus.mu.Unlock()
	for wake, groups := range bus.listeners {
		if groups[group] {
			select {
			case wake <- struct{}{}:
			default:
			}
		}
	}
}
