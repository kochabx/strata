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
	var pending, uploaded, expiredLeases, reclaim int64
	if err := r.pool.QueryRow(ctx, runtimeCountsSQL).Scan(&pending, &uploaded, &expiredLeases, &reclaim); err != nil {
		return nil, queryError(ctx, err)
	}
	return map[string]float64{
		"strata_pending_archives":              float64(pending),
		"strata_uploaded_uncommitted_archives": float64(uploaded),
		"strata_expired_archive_leases":        float64(expiredLeases),
		"strata_reclaim_backlog":               float64(reclaim),
	}, nil
}
