CREATE EXTENSION IF NOT EXISTS pg_trgm WITH SCHEMA public;

CREATE TABLE IF NOT EXISTS archives (
    id bigserial PRIMARY KEY,
    machine_id text NOT NULL,
    source_name text NOT NULL,
    display_group text NOT NULL DEFAULT '',
    name text NOT NULL,
    fingerprint varchar(64) NOT NULL,
    meta_size bigint NOT NULL,
    meta_birth_time bigint NOT NULL,
    meta_modify_time bigint NOT NULL DEFAULT 0,
    meta_change_time bigint NOT NULL,
    meta_access_time bigint NOT NULL,
    object_key text NOT NULL,
    object_size bigint NOT NULL,
    object_compressed boolean NOT NULL DEFAULT false,
    bloom bytea,
    object_availability text NOT NULL DEFAULT 'unknown'
        CHECK (object_availability IN ('unknown','available','missing','expired')),
    object_checked_at timestamptz,
    object_expires_at timestamptz,
    state text NOT NULL DEFAULT 'pending',
    lease_token text NOT NULL DEFAULT '',
    lease_until timestamptz,
    created_at bigint NOT NULL,
    updated_at bigint NOT NULL,
    CONSTRAINT archives_state_check CHECK (state IN ('pending','uploaded','committed'))
);

-- High-entropy 4 KiB Bloom filters do not compress well; EXTERNAL lets
-- PostgreSQL serve byte offsets directly without decompressing TOAST pages.
ALTER TABLE archives ALTER COLUMN bloom SET STORAGE EXTERNAL;

CREATE UNIQUE INDEX IF NOT EXISTS idx_archives_identity ON archives(machine_id,source_name,name,fingerprint);
CREATE INDEX IF NOT EXISTS idx_archives_machine_birth_id ON archives(machine_id,meta_birth_time DESC,id DESC) WHERE state='committed';
CREATE INDEX IF NOT EXISTS idx_archives_source_birth_id ON archives(source_name,meta_birth_time DESC,id DESC) WHERE state='committed';
CREATE INDEX IF NOT EXISTS idx_archives_birth_id ON archives(meta_birth_time DESC,id DESC) WHERE state='committed';
CREATE INDEX IF NOT EXISTS idx_archives_name_birth_id ON archives(name,meta_birth_time DESC,id DESC) WHERE state='committed';
CREATE INDEX IF NOT EXISTS idx_archives_fingerprint_birth_id ON archives(fingerprint,meta_birth_time DESC,id DESC) WHERE state='committed';
CREATE INDEX IF NOT EXISTS idx_archives_display_group_birth_id ON archives(display_group,meta_birth_time DESC,id DESC) WHERE state='committed';
CREATE INDEX IF NOT EXISTS idx_archives_restore ON archives(source_name,name,meta_birth_time,id) WHERE state='committed';
CREATE INDEX IF NOT EXISTS idx_archives_latest ON archives(source_name,name,id DESC) WHERE state='committed';
CREATE INDEX IF NOT EXISTS idx_archives_latest_size ON archives(machine_id,source_name,name,meta_birth_time DESC,id DESC) WHERE state='committed';
CREATE INDEX IF NOT EXISTS idx_archives_object_key ON archives(object_key COLLATE "C",id);
CREATE INDEX IF NOT EXISTS idx_archives_name_trgm ON archives USING gin (name gin_trgm_ops) WHERE state='committed';
CREATE INDEX IF NOT EXISTS idx_archives_runtime ON archives(state,lease_until) WHERE state<>'committed';
CREATE INDEX IF NOT EXISTS archives_committed_source_window ON archives(source_name,GREATEST(meta_modify_time,meta_birth_time) DESC,meta_birth_time DESC,id DESC) WHERE state='committed';
CREATE INDEX IF NOT EXISTS archives_committed_window ON archives(GREATEST(meta_modify_time,meta_birth_time) DESC,meta_birth_time DESC,id DESC) WHERE state='committed';

CREATE TABLE IF NOT EXISTS archive_jobs (
    id text PRIMARY KEY,
    machine_id text NOT NULL,
    status text NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    payload jsonb NOT NULL,
    CONSTRAINT archive_jobs_status_check CHECK (status IN ('pending','running','complete','failed','canceled'))
);
CREATE INDEX IF NOT EXISTS archive_jobs_machine_updated ON archive_jobs(machine_id,updated_at DESC,id);
CREATE INDEX IF NOT EXISTS archive_jobs_updated ON archive_jobs(updated_at DESC,id);
CREATE INDEX IF NOT EXISTS archive_jobs_prune ON archive_jobs(updated_at,id) WHERE status IN ('complete','failed','canceled');

CREATE TABLE IF NOT EXISTS reclaim_records (
    id text PRIMARY KEY,
    task_id text NOT NULL,
    phase text NOT NULL DEFAULT 'archived',
    machine_id text NOT NULL,
    source_name text NOT NULL,
    name text NOT NULL,
    path text NOT NULL,
    fingerprint text NOT NULL,
    object_key text NOT NULL,
    outcome text NOT NULL DEFAULT 'pending',
    reason text NOT NULL DEFAULT '',
    error text NOT NULL DEFAULT '',
    attempts integer NOT NULL DEFAULT 1,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    next_attempt_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    lease_token text NOT NULL DEFAULT '',
    lease_until timestamptz,
    CONSTRAINT reclaim_records_phase_check CHECK (phase IN ('archived','excluded'))
);
CREATE INDEX IF NOT EXISTS reclaim_records_retry ON reclaim_records(machine_id,next_attempt_at,id)
    WHERE phase='archived' AND outcome IN ('pending','failed','canceled');
CREATE INDEX IF NOT EXISTS reclaim_records_due ON reclaim_records(next_attempt_at,id)
    WHERE phase='archived' AND outcome IN ('pending','failed','canceled');
CREATE INDEX IF NOT EXISTS reclaim_records_prune ON reclaim_records(updated_at,id)
    WHERE phase='excluded' OR outcome IN ('deleted','missing','changed','retained');

-- Cluster membership: agents renew a short lease; the server reads live rows only.
CREATE TABLE IF NOT EXISTS agent_nodes (
    machine_id    text PRIMARY KEY,
    instance_id   text NOT NULL,
    advertise_url text NOT NULL,
    sources       jsonb NOT NULL DEFAULT '[]'::jsonb,
    version       text NOT NULL DEFAULT '',
    lease_until   timestamptz NOT NULL,
    updated_at    timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS agent_nodes_lease ON agent_nodes(lease_until DESC);
