package db

import (
	"database/sql"

	"github.com/ovh-buy/server/internal/types"
)

// ResumeQueueItem commits the status, automatic-order permission and checkout reset together.
func (db *DB) ResumeQueueItem(item types.QueueItem, blockKey string, resetCheckout bool) (bool, error) {
	tx, err := db.Beginx()
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	result, err := tx.Exec(`UPDATE queue SET status=?, updated_at=?, failure_count=?, last_check_time=?, stop_reason='' WHERE id=?`, item.Status, item.UpdatedAt, item.FailureCount, item.LastCheckTime, item.ID)
	if err != nil {
		return false, err
	}
	if count, err := result.RowsAffected(); err != nil {
		return false, err
	} else if count != 1 {
		return false, sql.ErrNoRows
	}
	if _, err = tx.Exec(`INSERT INTO kv(key,value) VALUES(?,'false') ON CONFLICT(key) DO UPDATE SET value=excluded.value`, blockKey); err != nil {
		return false, err
	}
	released := false
	if resetCheckout {
		result, err := tx.Exec(`DELETE FROM queue_order_claims WHERE task_id=? AND state!='ordered'`, item.ID)
		if err != nil {
			return false, err
		}
		count, err := result.RowsAffected()
		if err != nil {
			return false, err
		}
		released = count > 0
		if _, err = tx.Exec(`DELETE FROM kv WHERE key=?`, QueueCheckoutKey(item.ID)); err != nil {
			return false, err
		}
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return released, nil
}
