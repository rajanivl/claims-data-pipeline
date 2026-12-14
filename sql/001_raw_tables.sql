-- Raw (bronze) tables: data exactly as it arrives.
-- Runs automatically the first time the Postgres container creates the database.

-- Streaming path: one row per claim lifecycle event from Kafka.
-- event_id is the primary key, so a redelivered event can't create a duplicate (idempotency).
CREATE TABLE IF NOT EXISTS raw_claim_events (
    event_id      TEXT PRIMARY KEY,
    claim_id      TEXT        NOT NULL,
    policy_number TEXT,
    claim_type    TEXT,
    status        TEXT        NOT NULL,
    amount        NUMERIC(12,2),
    event_time    TIMESTAMPTZ NOT NULL,
    kafka_partition INT,
    kafka_offset    BIGINT,
    received_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Batch path: one row per policy per daily load (filled on Tuesday).
CREATE TABLE IF NOT EXISTS raw_policies (
    policy_number TEXT NOT NULL,
    policy_type   TEXT,
    state         TEXT,
    deductible    INT,
    effective_date DATE,
    load_date     DATE NOT NULL,
    loaded_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (policy_number, load_date)
);

-- Watermark: remembers how far each batch source has been loaded.
CREATE TABLE IF NOT EXISTS load_watermarks (
    source        TEXT PRIMARY KEY,
    last_loaded   DATE NOT NULL,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
