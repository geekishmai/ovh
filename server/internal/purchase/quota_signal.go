package purchase

import (
	"github.com/ovh-buy/server/internal/app"
	"github.com/ovh-buy/server/internal/types"
)

func releaseQueueOrder(state *app.State, item types.QueueItem) error {
	if err := state.DB.ReleaseQueueOrder(item); err != nil {
		return err
	}
	state.QuotaSignals.Publish(item.OrderGroup)
	return nil
}
