-- Incremental daily orders summary transformation
-- Pattern: Watermark -> Affected Partitions -> Full Partition Rebuild -> Deduplicate -> Aggregate

-- 1. Get the last processed timestamp (watermark); default to 2000-01-01 on first run
WITH current_watermark AS (
    SELECT
        COALESCE(
            MAX(watermark_value),
            TIMESTAMP '2000-01-01 00:00:00'
        ) AS loaded_until
    FROM pipeline_watermarks
    WHERE pipeline_name = 'orders_daily_summary'
),
-- 2. Filter only new or updated raw rows ingested after the last watermark
changed_source_rows AS (
    SELECT
        id,
        run_date,
        CAST(ingested_at AS TIMESTAMP) AS ingested_at
    FROM raw_orders
    WHERE CAST(ingested_at AS TIMESTAMP) > (
        SELECT loaded_until
        FROM current_watermark
    )
),
-- 3. Identify distinct order dates impacted by the changed rows
affected_dates AS (
    SELECT DISTINCT run_date AS order_date
    FROM changed_source_rows
),
-- 4. Pull ALL raw rows for affected dates to safely rebuild full daily partitions
source_rows_to_rebuild AS (
    SELECT
        r.id,
        r.userId,
        r.run_date AS order_date,
        CAST(r.total AS DECIMAL(18, 2)) AS total,
        CAST(r.discountedTotal AS DECIMAL(18, 2)) AS discounted_total,
        r.totalQuantity AS total_quantity,
        CAST(r.ingested_at AS TIMESTAMP) AS ingested_at
    FROM raw_orders r
    INNER JOIN affected_dates d --old rows + new rows
        ON r.run_date = d.order_date
),
-- 5. Deduplicate by (order_date, id), keeping only the latest ingested version
deduped_orders AS (
    SELECT
        id,
        userId,
        order_date,
        total,
        discounted_total,
        total_quantity,
        ingested_at
    FROM (
        SELECT
            *,
            ROW_NUMBER() OVER (
                PARTITION BY order_date, id --same id same date
                ORDER BY ingested_at DESC
            ) AS rn
        FROM source_rows_to_rebuild
    ) ranked
    WHERE rn = 1 --select the latest row
),
-- 6. Aggregate daily order count, revenue, and item metrics per affected date
daily_summary AS (
    SELECT
        order_date,
        COUNT(*) AS order_count,
        SUM(total) AS gross_revenue,
        SUM(discounted_total) AS net_revenue,
        SUM(total_quantity) AS total_items_sold,
        MAX(ingested_at) AS max_ingested_at
    FROM deduped_orders
    GROUP BY order_date
)
-- Return final summary rows for affected partitions (materialized by transform_orders.py)
SELECT
    order_date,
    order_count,
    gross_revenue,
    net_revenue,
    total_items_sold,
    max_ingested_at
FROM daily_summary
ORDER BY order_date;

