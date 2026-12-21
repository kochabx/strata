package postgres

import (
	"context"
	"encoding/json/v2"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

// RenewNode registers or refreshes an agent lease. A restarted agent with a new
// instance ID replaces the old row in place.
func (r *Repository) RenewNode(ctx context.Context, node strata.NodeLease, ttl time.Duration) error {
	sources, err := json.Marshal(node.Sources)
	if err != nil {
		return err
	}
	_, err = r.pool.Exec(ctx, `
INSERT INTO agent_nodes (machine_id, instance_id, advertise_url, sources, version, lease_until, updated_at)
VALUES ($1, $2, $3, $4::jsonb, $5, clock_timestamp() + ($6 * interval '1 millisecond'), clock_timestamp())
ON CONFLICT (machine_id) DO UPDATE SET
    instance_id = EXCLUDED.instance_id,
    advertise_url = EXCLUDED.advertise_url,
    sources = EXCLUDED.sources,
    version = EXCLUDED.version,
    lease_until = EXCLUDED.lease_until,
    updated_at = EXCLUDED.updated_at`,
		node.MachineID, node.InstanceID, node.AdvertiseURL, string(sources), node.Version, ttl.Milliseconds(),
	)
	return queryError(ctx, err)
}

// ReleaseNode deletes the lease only if it still belongs to this instance, so a
// late shutdown of an old process never removes its restarted successor.
func (r *Repository) ReleaseNode(ctx context.Context, machineID, instanceID string) error {
	_, err := r.pool.Exec(ctx,
		"DELETE FROM agent_nodes WHERE machine_id = $1 AND instance_id = $2",
		machineID, instanceID,
	)
	return queryError(ctx, err)
}

// ListActiveNodes returns agents whose lease has not expired.
func (r *Repository) ListActiveNodes(ctx context.Context) ([]strata.NodeLease, error) {
	rows, err := r.pool.Query(ctx, `
SELECT machine_id, instance_id, advertise_url, sources, version, lease_until, updated_at
FROM agent_nodes
WHERE lease_until > clock_timestamp()
ORDER BY machine_id`)
	if err != nil {
		return nil, queryError(ctx, err)
	}
	defer rows.Close()

	var nodes []strata.NodeLease
	for rows.Next() {
		var (
			node    strata.NodeLease
			sources []byte
		)
		if err := rows.Scan(&node.MachineID, &node.InstanceID, &node.AdvertiseURL, &sources, &node.Version, &node.LeaseUntil, &node.UpdatedAt); err != nil {
			return nil, queryError(ctx, err)
		}
		node.Sources = []string{}
		if err := json.Unmarshal(sources, &node.Sources); err != nil {
			return nil, err
		}
		nodes = append(nodes, node)
	}
	if err := rows.Err(); err != nil {
		return nil, queryError(ctx, err)
	}
	return nodes, nil
}

// PruneExpiredNodes removes agents whose lease expired more than `after` ago.
func (r *Repository) PruneExpiredNodes(ctx context.Context, after time.Duration) (int64, error) {
	tag, err := r.pool.Exec(ctx,
		"DELETE FROM agent_nodes WHERE lease_until < clock_timestamp() - ($1 * interval '1 millisecond')",
		after.Milliseconds(),
	)
	if err != nil {
		return 0, queryError(ctx, err)
	}
	return tag.RowsAffected(), nil
}
