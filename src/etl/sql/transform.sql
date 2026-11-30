-- raw -> clean for one batch_date. Runs inside a single transaction.
-- Bad rows go to audit.rejected_rows with a reason; good rows are upserted.
-- Re-running the same batch_date gives the same result (idempotent):
--   * rejects for the batch are deleted first, then re-inserted
--   * upserts never move a record backwards in time (updated_at guard)

DELETE FROM audit.rejected_rows WHERE batch_date = %(batch_date)s;

-- customers ------------------------------------------------------------
CREATE TEMP TABLE stg_customers ON COMMIT DROP AS
SELECT r.customer_id, r.full_name, r.email, r.city, r.signup_date,
       row_number() OVER (PARTITION BY r.customer_id ORDER BY r.loaded_at DESC) AS rn,
       CASE
         WHEN nullif(r.customer_id, '') IS NULL THEN 'missing_customer_id'
         WHEN nullif(r.full_name, '') IS NULL OR nullif(r.email, '') IS NULL THEN 'missing_required_field'
         WHEN NOT pg_input_is_valid(r.signup_date, 'date') THEN 'invalid_signup_date'
       END AS reject_reason
FROM raw.customers r
WHERE r.batch_date = %(batch_date)s;

-- products -------------------------------------------------------------
CREATE TEMP TABLE stg_products ON COMMIT DROP AS
SELECT r.product_id, r.product_name, r.category, r.list_price,
       row_number() OVER (PARTITION BY r.product_id ORDER BY r.loaded_at DESC) AS rn,
       CASE
         WHEN nullif(r.product_id, '') IS NULL THEN 'missing_product_id'
         WHEN NOT pg_input_is_valid(r.list_price, 'numeric') THEN 'invalid_list_price'
         WHEN r.list_price::numeric < 0 THEN 'negative_list_price'
       END AS reject_reason
FROM raw.products r
WHERE r.batch_date = %(batch_date)s;

INSERT INTO audit.rejected_rows (batch_date, source_table, reason, record)
SELECT %(batch_date)s, 'customers', coalesce(reject_reason, 'duplicate_in_batch'),
       to_jsonb(s) - 'rn' - 'reject_reason'
FROM stg_customers s WHERE reject_reason IS NOT NULL OR rn > 1
UNION ALL
SELECT %(batch_date)s, 'products', coalesce(reject_reason, 'duplicate_in_batch'),
       to_jsonb(s) - 'rn' - 'reject_reason'
FROM stg_products s WHERE reject_reason IS NOT NULL OR rn > 1;

INSERT INTO clean.customers (customer_id, full_name, email, city, signup_date, updated_batch)
SELECT customer_id, full_name, email, city, signup_date::date, %(batch_date)s
FROM stg_customers WHERE reject_reason IS NULL AND rn = 1
ON CONFLICT (customer_id) DO UPDATE
SET full_name = EXCLUDED.full_name, email = EXCLUDED.email, city = EXCLUDED.city,
    signup_date = EXCLUDED.signup_date, updated_batch = EXCLUDED.updated_batch
WHERE clean.customers.updated_batch <= EXCLUDED.updated_batch;

INSERT INTO clean.products (product_id, product_name, category, list_price, updated_batch)
SELECT product_id, product_name, category, list_price::numeric, %(batch_date)s
FROM stg_products WHERE reject_reason IS NULL AND rn = 1
ON CONFLICT (product_id) DO UPDATE
SET product_name = EXCLUDED.product_name, category = EXCLUDED.category,
    list_price = EXCLUDED.list_price, updated_batch = EXCLUDED.updated_batch
WHERE clean.products.updated_batch <= EXCLUDED.updated_batch;

-- orders ---------------------------------------------------------------
CREATE TEMP TABLE stg_orders ON COMMIT DROP AS
SELECT r.order_id, r.customer_id, r.order_ts, r.status, r.payment_method, r.city, r.updated_at,
       row_number() OVER (PARTITION BY r.order_id ORDER BY r.updated_at DESC) AS rn,
       CASE
         WHEN nullif(r.order_id, '') IS NULL THEN 'missing_order_id'
         WHEN nullif(r.customer_id, '') IS NULL THEN 'missing_customer_id'
         WHEN NOT pg_input_is_valid(r.order_ts, 'timestamp') THEN 'invalid_order_ts'
         WHEN NOT pg_input_is_valid(r.updated_at, 'timestamp') THEN 'invalid_updated_at'
         WHEN r.status IS NULL
           OR r.status NOT IN ('created','paid','shipped','delivered','cancelled') THEN 'invalid_status'
         WHEN NOT EXISTS (SELECT 1 FROM clean.customers c WHERE c.customer_id = r.customer_id)
           THEN 'unknown_customer'
       END AS reject_reason
FROM raw.orders r
WHERE r.batch_date = %(batch_date)s;

INSERT INTO audit.rejected_rows (batch_date, source_table, reason, record)
SELECT %(batch_date)s, 'orders', coalesce(reject_reason, 'duplicate_in_batch'),
       to_jsonb(s) - 'rn' - 'reject_reason'
FROM stg_orders s WHERE reject_reason IS NOT NULL OR rn > 1;

INSERT INTO clean.orders (order_id, customer_id, order_ts, status, payment_method, city,
                          updated_at, updated_batch)
SELECT order_id, customer_id, order_ts::timestamp, status, payment_method, city,
       updated_at::timestamp, %(batch_date)s
FROM stg_orders WHERE reject_reason IS NULL AND rn = 1
ON CONFLICT (order_id) DO UPDATE
SET customer_id = EXCLUDED.customer_id, order_ts = EXCLUDED.order_ts,
    status = EXCLUDED.status, payment_method = EXCLUDED.payment_method,
    city = EXCLUDED.city, updated_at = EXCLUDED.updated_at,
    updated_batch = EXCLUDED.updated_batch
WHERE clean.orders.updated_at <= EXCLUDED.updated_at;  -- never go back in time

-- order items ----------------------------------------------------------
CREATE TEMP TABLE stg_items ON COMMIT DROP AS
SELECT r.order_id, r.line_no, r.product_id, r.quantity, r.unit_price,
       row_number() OVER (PARTITION BY r.order_id, r.line_no ORDER BY r.loaded_at DESC) AS rn,
       CASE
         WHEN nullif(r.order_id, '') IS NULL THEN 'missing_order_id'
         WHEN NOT pg_input_is_valid(r.line_no, 'integer') THEN 'invalid_line_no'
         WHEN NOT pg_input_is_valid(r.quantity, 'integer') THEN 'invalid_quantity'
         WHEN r.quantity::int <= 0 THEN 'non_positive_quantity'
         WHEN NOT pg_input_is_valid(r.unit_price, 'numeric') THEN 'invalid_unit_price'
         WHEN r.unit_price::numeric < 0 THEN 'negative_unit_price'
         WHEN NOT EXISTS (SELECT 1 FROM clean.products p WHERE p.product_id = r.product_id)
           THEN 'unknown_product'
         WHEN NOT EXISTS (SELECT 1 FROM clean.orders o WHERE o.order_id = r.order_id)
           THEN 'orphan_order'
       END AS reject_reason
FROM raw.order_items r
WHERE r.batch_date = %(batch_date)s;

INSERT INTO audit.rejected_rows (batch_date, source_table, reason, record)
SELECT %(batch_date)s, 'order_items', coalesce(reject_reason, 'duplicate_in_batch'),
       to_jsonb(s) - 'rn' - 'reject_reason'
FROM stg_items s WHERE reject_reason IS NOT NULL OR rn > 1;

INSERT INTO clean.order_items (order_id, line_no, product_id, quantity, unit_price, updated_batch)
SELECT order_id, line_no::int, product_id, quantity::int, unit_price::numeric, %(batch_date)s
FROM stg_items WHERE reject_reason IS NULL AND rn = 1
ON CONFLICT (order_id, line_no) DO UPDATE
SET product_id = EXCLUDED.product_id, quantity = EXCLUDED.quantity,
    unit_price = EXCLUDED.unit_price, updated_batch = EXCLUDED.updated_batch
WHERE clean.order_items.updated_batch <= EXCLUDED.updated_batch;
