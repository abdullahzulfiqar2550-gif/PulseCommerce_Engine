CREATE TABLE IF NOT EXISTS batches (
    batch_id UUID PRIMARY KEY,
    source TEXT NOT NULL,
    source_ref TEXT,
    staged_path TEXT NOT NULL,
    sha256 CHAR(64) NOT NULL,
    row_count_hint INTEGER,
    status TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'queued', 'processing', 'done', 'failed', 'dead_letter')),
    attempt_count INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    processing_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    last_error TEXT,
    worker_id TEXT,
    redis_entry_id TEXT
);

CREATE TABLE IF NOT EXISTS ingestion_checkpoints (
    source_ref TEXT PRIMARY KEY,
    completed_through TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS orders (
    id UUID PRIMARY KEY,
    source TEXT NOT NULL,
    source_order_id TEXT NOT NULL,
    customer_ref TEXT,
    order_time_utc TIMESTAMPTZ NOT NULL,
    currency CHAR(3) NOT NULL,
    subtotal NUMERIC(18, 2) NOT NULL,
    discount_total NUMERIC(18, 2) NOT NULL DEFAULT 0,
    tax_total NUMERIC(18, 2),
    shipping_total NUMERIC(18, 2),
    grand_total NUMERIC(18, 2) NOT NULL,
    status TEXT NOT NULL,
    batch_id UUID NOT NULL REFERENCES batches(batch_id),
    raw_checksum CHAR(64) NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (source, source_order_id)
);

CREATE TABLE IF NOT EXISTS order_items (
    id BIGSERIAL PRIMARY KEY,
    order_id UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    source_line_id TEXT NOT NULL,
    product_ref TEXT,
    sku TEXT,
    product_name TEXT NOT NULL,
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    unit_price NUMERIC(18, 2) NOT NULL CHECK (unit_price >= 0),
    discount_amount NUMERIC(18, 2) NOT NULL DEFAULT 0,
    line_total NUMERIC(18, 2) NOT NULL CHECK (line_total >= 0),
    UNIQUE (order_id, source_line_id)
);

ALTER TABLE orders
    ADD COLUMN IF NOT EXISTS tax_total NUMERIC(18, 2),
    ADD COLUMN IF NOT EXISTS shipping_total NUMERIC(18, 2);

ALTER TABLE order_items
    ADD COLUMN IF NOT EXISTS sku TEXT;

CREATE TABLE IF NOT EXISTS pipeline_metrics (
    metric_id BIGSERIAL PRIMARY KEY,
    batch_id UUID NOT NULL REFERENCES batches(batch_id),
    worker_id TEXT NOT NULL,
    rows_processed INTEGER NOT NULL,
    processing_time_ms DOUBLE PRECISION NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE pipeline_metrics
    ADD COLUMN IF NOT EXISTS batch_id UUID REFERENCES batches(batch_id),
    ADD COLUMN IF NOT EXISTS commit_observed_ms DOUBLE PRECISION;

CREATE INDEX IF NOT EXISTS idx_batches_status_created
    ON batches(status, created_at);
CREATE INDEX IF NOT EXISTS idx_batches_source_payload
    ON batches(source, source_ref, sha256);
CREATE INDEX IF NOT EXISTS idx_orders_time
    ON orders(order_time_utc);
CREATE INDEX IF NOT EXISTS idx_orders_source
    ON orders(source);
CREATE INDEX IF NOT EXISTS idx_pipeline_metrics_recorded
    ON pipeline_metrics(recorded_at);
CREATE INDEX IF NOT EXISTS idx_pipeline_metrics_batch
    ON pipeline_metrics(batch_id);
CREATE INDEX IF NOT EXISTS idx_batches_source_ref
    ON batches(source_ref);
CREATE INDEX IF NOT EXISTS idx_batches_recent
    ON batches(created_at DESC, batch_id DESC);
CREATE INDEX IF NOT EXISTS idx_orders_ingested
    ON orders(ingested_at DESC);
