package postgres

import (
	"context"
	"encoding/json/v2"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

type nodeRecord struct {
	MachineID    string `gorm:"primaryKey"`
	InstanceID   string
	AdvertiseURL string `gorm:"column:advertise_url"`
	Sources      string `gorm:"type:jsonb"`
	Version      string
	LeaseUntil   time.Time
	UpdatedAt    time.Time
}

func (nodeRecord) TableName() string { return "agent_nodes" }

// RenewNode registers or refreshes an agent lease. A restarted agent with a new
// instance ID replaces the old row in place.
func (r *Repository) RenewNode(ctx context.Context, node strata.NodeLease, ttl time.Duration) error {
	sources, err := json.Marshal(node.Sources)
	if err != nil {
		return err
	}
	return r.db.WithContext(ctx).Exec(`
INSERT INTO agent_nodes (machine_id, instance_id, advertise_url, sources, version, lease_until, updated_at)
VALUES (?, ?, ?, ?::jsonb, ?, clock_timestamp() + (? * interval '1 millisecond'), clock_timestamp())
ON CONFLICT (machine_id) DO UPDATE SET
    instance_id = EXCLUDED.instance_id,
    advertise_url = EXCLUDED.advertise_url,
    sources = EXCLUDED.sources,
    version = EXCLUDED.version,
    lease_until = EXCLUDED.lease_until,
    updated_at = EXCLUDED.updated_at`,
		node.MachineID, node.InstanceID, node.AdvertiseURL, string(sources), node.Version, ttl.Milliseconds()).Error
}

// ReleaseNode deletes the lease only if it still belongs to this instance, so a
// late shutdown of an old process never removes its restarted successor.
func (r *Repository) ReleaseNode(ctx context.Context, machineID, instanceID string) error {
	return r.db.WithContext(ctx).Exec(
		"DELETE FROM agent_nodes WHERE machine_id = ? AND instance_id = ?", machineID, instanceID).Error
}

// ListActiveNodes returns agents whose lease has not expired.
func (r *Repository) ListActiveNodes(ctx context.Context) ([]strata.NodeLease, error) {
	var rows []nodeRecord
	if err := r.db.WithContext(ctx).Where("lease_until > clock_timestamp()").
		Order("machine_id").Find(&rows).Error; err != nil {
		return nil, queryError(ctx, err)
	}
	nodes := make([]strata.NodeLease, 0, len(rows))
	for _, row := range rows {
		node := strata.NodeLease{
			MachineID: row.MachineID, InstanceID: row.InstanceID, AdvertiseURL: row.AdvertiseURL,
			Version: row.Version, LeaseUntil: row.LeaseUntil, UpdatedAt: row.UpdatedAt, Sources: []string{},
		}
		if err := json.Unmarshal([]byte(row.Sources), &node.Sources); err != nil {
			return nil, err
		}
		nodes = append(nodes, node)
	}
	return nodes, nil
}

// PruneExpiredNodes removes agents whose lease expired more than `after` ago.
func (r *Repository) PruneExpiredNodes(ctx context.Context, after time.Duration) (int64, error) {
	result := r.db.WithContext(ctx).Exec(
		"DELETE FROM agent_nodes WHERE lease_until < clock_timestamp() - (? * interval '1 millisecond')", after.Milliseconds())
	return result.RowsAffected, result.Error
}
