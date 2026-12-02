create table if not exists pipeline_watermarks (
    pipeline_name varchar primary key,
    watermark_value timestamp not null,
    updated_at timestamp not null
);

create table if not exists orders_daily_summary (
    order_date date primary key,
    order_count bigint, 
    gross_revenue decimal(18, 2),
    net_revenue decimal(18, 2),
    total_items_sold bigint,
    max_ingested_at timestamp
);