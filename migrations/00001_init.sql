-- +goose Up
create table blobs (
    hash         text primary key,
    size         bigint not null check (size >= 0),
    backend      text not null,
    location     text not null,
    status       text not null default 'verified' check (status in ('pending', 'verifying', 'verified')),
    created_at   timestamptz not null default now(),
    verified_at  timestamptz,
    -- Set when a verifier claims this blob (status -> 'verifying'); lets a
    -- stuck claim (verifier crashed mid-run) be reclaimed after a timeout
    -- instead of being stuck forever.
    claimed_at   timestamptz,
    -- Set when the ref count for this blob transitions to zero, cleared when
    -- a ref is (re)attached. GC grace period is measured from this timestamp,
    -- not from created_at, so a long-lived blob that just lost its last ref
    -- still gets the full grace period.
    orphaned_at  timestamptz
);

create table refs (
    id          bigserial primary key,
    namespace   text not null,
    object_id   text not null,
    blob_hash   text not null references blobs(hash),
    created_at  timestamptz not null default now(),
    unique (namespace, object_id)
);

create index refs_blob_hash_idx on refs(blob_hash);

create table namespace_usage (
    namespace   text primary key,
    bytes_used  bigint not null default 0,
    blob_count  bigint not null default 0
);

-- One row per presigned direct upload. claimed_hash/status track it through
-- staged -> verifying -> verified|failed as the async verifier processes the
-- blobs row it points at.
create table pending_uploads (
    upload_id     uuid primary key,
    staging_key   text not null,
    backend       text not null,
    namespace     text not null,
    object_id     text not null,
    claimed_size  bigint not null check (claimed_size >= 0),
    claimed_hash  text,
    status        text not null default 'staged' check (status in ('staged', 'verifying', 'verified', 'failed')),
    created_at    timestamptz not null default now(),
    expires_at    timestamptz not null,
    -- Set when status moves to 'verified' or 'failed'. The staging sweep's
    -- retention for terminal rows is measured from here, not from
    -- expires_at (verification can finish well after the original upload
    -- deadline, and a client polling for the outcome needs a window to
    -- observe it before the row is reaped).
    resolved_at   timestamptz
);

create index pending_uploads_expires_at_idx on pending_uploads(expires_at);
create index pending_uploads_claimed_hash_idx on pending_uploads(claimed_hash) where claimed_hash is not null;

-- +goose Down
drop index pending_uploads_claimed_hash_idx;
drop index pending_uploads_expires_at_idx;
drop table pending_uploads;
drop table namespace_usage;
drop index refs_blob_hash_idx;
drop table refs;
drop table blobs;
