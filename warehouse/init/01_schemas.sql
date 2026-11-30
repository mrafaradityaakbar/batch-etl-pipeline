-- Runs once, when the warehouse container is created for the first time.

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS clean;
CREATE SCHEMA IF NOT EXISTS audit;

-- raw: everything lands as text, exactly as the source sent it.
-- Each load replaces its own batch_date partition, so reloading a day is safe.
CREATE TABLE IF NOT EXISTS raw.customers (
    customer_id text, full_name text, email text, city text, signup_date text,
    batch_date date NOT NULL, loaded_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS raw.products (
    product_id text, product_name text, category text, list_price text,
    batch_date date NOT NULL, loaded_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS raw.orders (
    order_id text, customer_id text, order_ts text, status text,
    payment_method text, city text, updated_at text,
    batch_date date NOT NULL, loaded_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS raw.order_items (
    order_id text, line_no text, product_id text, quantity text, unit_price text,
    batch_date date NOT NULL, loaded_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_raw_customers_batch ON raw.customers (batch_date);
CREATE INDEX IF NOT EXISTS ix_raw_products_batch ON raw.products (batch_date);
CREATE INDEX IF NOT EXISTS ix_raw_orders_batch ON raw.orders (batch_date);
CREATE INDEX IF NOT EXISTS ix_raw_order_items_batch ON raw.order_items (batch_date);

-- clean: typed, deduplicated, constrained. Upserts keep it idempotent.
CREATE TABLE IF NOT EXISTS clean.customers (
    customer_id  text PRIMARY KEY,
    full_name    text NOT NULL,
    email        text NOT NULL,
    city         text NOT NULL,
    signup_date  date NOT NULL,
    updated_batch date NOT NULL
);
CREATE TABLE IF NOT EXISTS clean.products (
    product_id   text PRIMARY KEY,
    product_name text NOT NULL,
    category     text NOT NULL,
    list_price   numeric(14,2) NOT NULL CHECK (list_price >= 0),
    updated_batch date NOT NULL
);
CREATE TABLE IF NOT EXISTS clean.orders (
    order_id       text PRIMARY KEY,
    customer_id    text NOT NULL REFERENCES clean.customers,
    order_ts       timestamp NOT NULL,
    order_date     date GENERATED ALWAYS AS (order_ts::date) STORED,
    status         text NOT NULL CHECK (status IN ('created','paid','shipped','delivered','cancelled')),
    payment_method text NOT NULL,
    city           text NOT NULL,
    updated_at     timestamp NOT NULL,
    updated_batch  date NOT NULL
);
CREATE TABLE IF NOT EXISTS clean.order_items (
    order_id   text NOT NULL REFERENCES clean.orders,
    line_no    int  NOT NULL,
    product_id text NOT NULL REFERENCES clean.products,
    quantity   int  NOT NULL CHECK (quantity > 0),
    unit_price numeric(14,2) NOT NULL CHECK (unit_price >= 0),
    line_total numeric(16,2) GENERATED ALWAYS AS (quantity * unit_price) STORED,
    updated_batch date NOT NULL,
    PRIMARY KEY (order_id, line_no)
);
CREATE INDEX IF NOT EXISTS ix_clean_orders_date ON clean.orders (order_date);

-- audit: what got rejected, what failed, and a summary of every run.
CREATE TABLE IF NOT EXISTS audit.rejected_rows (
    id           bigserial PRIMARY KEY,
    batch_date   date NOT NULL,
    source_table text NOT NULL,
    reason       text NOT NULL,
    record       jsonb NOT NULL,
    rejected_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_rejected_batch ON audit.rejected_rows (batch_date);

CREATE TABLE IF NOT EXISTS audit.task_failures (
    id           bigserial PRIMARY KEY,
    dag_id       text NOT NULL,
    task_id      text NOT NULL,
    run_id       text NOT NULL,
    batch_date   date,
    try_number   int,
    will_retry   boolean NOT NULL,
    error        text,
    failed_at    timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS audit.pipeline_runs (
    batch_date     date PRIMARY KEY,
    run_id         text NOT NULL,
    raw_rows       jsonb NOT NULL,
    rejected_rows  int NOT NULL,
    clean_orders   int NOT NULL,
    clean_items    int NOT NULL,
    finished_at    timestamptz NOT NULL DEFAULT now()
);
