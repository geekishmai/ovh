package purchase

import (
	"context"
	"sync"

	"github.com/ovh-buy/server/internal/app"
	"github.com/ovh-buy/server/internal/types"
)

type quotaSignalsKey struct{}

type quotaSignals struct {
	mu        sync.Mutex
	listeners map[chan struct{}]map[string]bool
}

// Subscribe before checking quota, so a release during the attempt is also observed.
func watchQuota(ctx context.Context, items []types.QueueItem) (<-chan struct{}, func()) {
	bus, _ := ctx.Value(quotaSignalsKey{}).(*quotaSignals)
	if bus == nil {
		return nil, func() {}
	}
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
	bus.listeners[wake] = groups
	bus.mu.Unlock()
	return wake, func() {
		bus.mu.Lock()
		delete(bus.listeners, wake)
		bus.mu.Unlock()
	}
}

func releaseQueueOrder(ctx context.Context, state *app.State, item types.QueueItem) error {
	if err := state.DB.ReleaseQueueOrder(item); err != nil {
		return err
	}
	if bus, ok := ctx.Value(quotaSignalsKey{}).(*quotaSignals); ok && item.OrderGroup != "" {
		bus.mu.Lock()
		for wake, groups := range bus.listeners {
			if groups[item.OrderGroup] {
				select {
				case wake <- struct{}{}:
				default:
				}
			}
		}
		bus.mu.Unlock()
	}
	return nil
}
