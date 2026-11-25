
CREATE TABLE IF NOT EXISTS collections (
    id text PRIMARY KEY,
    title text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    tail bigint NOT NULL DEFAULT 0 CHECK (tail >= 0),
    source text NOT NULL DEFAULT 'legacy' CHECK (source IN ('legacy', 'projection')),
    epoch bigint NOT NULL DEFAULT 1 CHECK (epoch >= 1),
    mirror_after bigint CHECK (mirror_after >= 0 AND mirror_after <= tail)
);

CREATE TABLE IF NOT EXISTS artifacts (
    collection text NOT NULL REFERENCES collections(id),
    artifact text NOT NULL,
    description text NOT NULL,
    registered_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (collection, artifact)
);

CREATE TABLE IF NOT EXISTS revisions (
    collection text NOT NULL,
    seq bigint NOT NULL,
    artifact text NOT NULL,
    label text NOT NULL,
    version bigint NOT NULL CHECK (version > 0),
    value text NOT NULL,
    deleted boolean NOT NULL,
    author text NOT NULL,
    category text NOT NULL CHECK (category IN ('current', 'historical')),
    previous bigint NOT NULL CHECK (previous >= 0 AND previous < seq),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (collection, seq),
    FOREIGN KEY (collection, artifact) REFERENCES artifacts(collection, artifact),
    CHECK (NOT deleted OR value = '')
);

CREATE INDEX IF NOT EXISTS revisions_exact ON revisions
    (collection, artifact, label, version, seq DESC);
CREATE INDEX IF NOT EXISTS revisions_head ON revisions
    (collection, artifact, label, version DESC, seq DESC);
CREATE INDEX IF NOT EXISTS revisions_artifact_scan ON revisions (collection, artifact, seq);

CREATE TABLE IF NOT EXISTS heads (
    collection text NOT NULL,
    artifact text NOT NULL,
    label text NOT NULL,
    version bigint NOT NULL,
    seq bigint NOT NULL,
    PRIMARY KEY (collection, artifact, label),
    FOREIGN KEY (collection, seq) REFERENCES revisions(collection, seq)
);
CREATE TABLE IF NOT EXISTS version_heads (
    collection text NOT NULL,
    artifact text NOT NULL,
    label text NOT NULL,
    version bigint NOT NULL,
    seq bigint NOT NULL,
    PRIMARY KEY (collection, artifact, label, version),
    FOREIGN KEY (collection, seq) REFERENCES revisions(collection, seq)
);

CREATE TABLE IF NOT EXISTS write_requests (
    collection text NOT NULL REFERENCES collections(id),
    id text NOT NULL,
    fingerprint text NOT NULL,
    first_seq bigint NOT NULL,
    last_seq bigint NOT NULL CHECK (last_seq >= first_seq),
    PRIMARY KEY(collection, id),
    FOREIGN KEY (collection, first_seq) REFERENCES revisions(collection, seq),
    FOREIGN KEY (collection, last_seq) REFERENCES revisions(collection, seq)
);

CREATE TABLE IF NOT EXISTS shadow_revisions (
    collection text NOT NULL REFERENCES collections(id),
    seq bigint NOT NULL,
    artifact text NOT NULL,
    label text NOT NULL,
    version bigint NOT NULL CHECK (version > 0),
    value text NOT NULL,
    deleted boolean NOT NULL,
    author text NOT NULL,
    category text NOT NULL CHECK (category IN ('current', 'historical')),
    previous bigint NOT NULL CHECK (previous >= 0 AND previous < seq),
    recorded_at timestamptz NOT NULL,
    PRIMARY KEY(collection, seq),
    CHECK (NOT deleted OR value = '')
);
CREATE INDEX IF NOT EXISTS shadow_exact ON shadow_revisions
    (collection, artifact, label, version, seq DESC);
CREATE INDEX IF NOT EXISTS shadow_head ON shadow_revisions
    (collection, artifact, label, version DESC, seq DESC);
CREATE INDEX IF NOT EXISTS shadow_artifact_scan ON shadow_revisions (collection, artifact, seq);

CREATE TABLE IF NOT EXISTS shadow_heads (
    collection text NOT NULL,
    artifact text NOT NULL,
    label text NOT NULL,
    version bigint NOT NULL,
    seq bigint NOT NULL,
    PRIMARY KEY (collection, artifact, label),
    FOREIGN KEY (collection, seq) REFERENCES shadow_revisions(collection, seq)
);
CREATE TABLE IF NOT EXISTS shadow_version_heads (
    collection text NOT NULL,
    artifact text NOT NULL,
    label text NOT NULL,
    version bigint NOT NULL,
    seq bigint NOT NULL,
    PRIMARY KEY (collection, artifact, label, version),
    FOREIGN KEY (collection, seq) REFERENCES shadow_revisions(collection, seq)
);

CREATE TABLE IF NOT EXISTS jobs (
    collection text PRIMARY KEY REFERENCES collections(id),
    through bigint NOT NULL CHECK (through >= 0),
    cursor bigint NOT NULL DEFAULT 0 CHECK (cursor >= 0 AND cursor <= through),
    state text NOT NULL CHECK (state IN ('running', 'paused', 'complete', 'failed')),
    page_size integer NOT NULL CHECK (page_size BETWEEN 1 AND 500),
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    failures integer NOT NULL DEFAULT 0 CHECK (failures >= 0),
    pages bigint NOT NULL DEFAULT 0 CHECK (pages >= 0),
    seen bigint NOT NULL DEFAULT 0 CHECK (seen >= 0),
    last_error text NOT NULL DEFAULT '',
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    finished_at timestamptz
);
CREATE INDEX IF NOT EXISTS runnable_jobs ON jobs (updated_at, collection) WHERE state = 'running';

CREATE TABLE IF NOT EXISTS witnesses (
    collection text NOT NULL REFERENCES jobs(collection),
    page bigint NOT NULL CHECK (page > 0),
    first_seq bigint NOT NULL CHECK (first_seq > 0),
    last_seq bigint NOT NULL CHECK (last_seq >= first_seq),
    copied integer NOT NULL CHECK (copied > 0 AND copied = last_seq - first_seq + 1),
    fingerprint text NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(collection, page),
    UNIQUE(collection, first_seq)
);

CREATE TABLE IF NOT EXISTS proposals (
    collection text NOT NULL REFERENCES collections(id),
    id text NOT NULL,
    expected_epoch bigint NOT NULL,
    destination text NOT NULL CHECK (destination IN ('legacy', 'projection')),
    requester text NOT NULL,
    reason text NOT NULL,
    requires_through bigint NOT NULL,
    state text NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'applied', 'withdrawn')),
    decided_by text NOT NULL DEFAULT '',
    resulting_epoch bigint,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    decided_at timestamptz,
    PRIMARY KEY(collection, id)
);

CREATE TABLE IF NOT EXISTS route_history (
    collection text NOT NULL REFERENCES collections(id),
    epoch bigint NOT NULL,
    source text NOT NULL CHECK (source IN ('legacy', 'projection')),
    request text NOT NULL,
    actor text NOT NULL,
    through bigint NOT NULL,
    changed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(collection, epoch)
);

CREATE TABLE IF NOT EXISTS delivery_state (
    collection text PRIMARY KEY REFERENCES collections(id),
    published bigint NOT NULL DEFAULT 0 CHECK (published >= 0),
    received bigint NOT NULL DEFAULT 0 CHECK (received >= 0),
    published_at timestamptz,
    received_at timestamptz
);

CREATE TABLE IF NOT EXISTS outbox (
    collection text NOT NULL,
    seq bigint NOT NULL,
    event_id text NOT NULL UNIQUE,
    envelope jsonb NOT NULL,
    inserted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    sent_at timestamptz,
    PRIMARY KEY(collection, seq),
    FOREIGN KEY(collection, seq) REFERENCES revisions(collection, seq)
);
CREATE INDEX IF NOT EXISTS unsent_outbox ON outbox (collection, seq) WHERE sent_at IS NULL;

CREATE TABLE IF NOT EXISTS inbox (
    collection text NOT NULL REFERENCES collections(id),
    seq bigint NOT NULL,
    event_id text NOT NULL UNIQUE,
    envelope jsonb NOT NULL,
    received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(collection, seq)
);

CREATE TABLE IF NOT EXISTS subscriptions (
    collection text NOT NULL REFERENCES collections(id),
    id text NOT NULL,
    artifact_prefix text NOT NULL,
    label text NOT NULL,
    mode text NOT NULL CHECK (mode IN ('all', 'current')),
    start_after bigint NOT NULL CHECK (start_after >= 0),
    through bigint NOT NULL CHECK (through >= start_after),
    status text NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'paused')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(collection, id)
);

CREATE TABLE IF NOT EXISTS receipts (
    collection text NOT NULL,
    subscription text NOT NULL,
    seq bigint NOT NULL,
    event_id text NOT NULL,
    delivered_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(collection, subscription, seq),
    UNIQUE(collection, subscription, event_id),
    FOREIGN KEY(collection, subscription) REFERENCES subscriptions(collection, id),
    FOREIGN KEY(collection, seq) REFERENCES inbox(collection, seq)
);
CREATE INDEX IF NOT EXISTS receipts_by_event ON receipts (collection, seq, subscription);
