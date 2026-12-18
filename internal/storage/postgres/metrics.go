package postgres

import "context"

const runtimeCountsSQL = `
SELECT /* strata_runtime_counts */
    count(*) FILTER (WHERE state = 'pending') AS pending,
    count(*) FILTER (WHERE state = 'uploaded') AS uploaded,
    count(*) FILTER (WHERE lease_until <= clock_timestamp()) AS expired_leases,
    (
        SELECT count(*)
        FROM reclaim_records
        WHERE ` + retryableReclaimSQL + `
    ) AS reclaim
FROM archives
WHERE state <> 'committed'
`

// RuntimeGauges reads current database counts in one SQL statement. Periodic
// collection and last-success snapshots are owned by the application sampler.
func (r *Repository) RuntimeGauges(ctx context.Context) (map[string]float64, error) {
	var stats struct {
		Pending       int64
		Uploaded      int64
		ExpiredLeases int64
		Reclaim       int64
	}
	if err := r.db.WithContext(ctx).Raw(runtimeCountsSQL).Scan(&stats).Error; err != nil {
		return nil, err
	}
	return map[string]float64{
		"strata_pending_archives":              float64(stats.Pending),
		"strata_uploaded_uncommitted_archives": float64(stats.Uploaded),
		"strata_expired_archive_leases":        float64(stats.ExpiredLeases),
		"strata_reclaim_backlog":               float64(stats.Reclaim),
	}, nil
}
