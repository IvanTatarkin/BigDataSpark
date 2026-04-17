CREATE TABLE IF NOT EXISTS marts.sales_by_products
(
    report_section Nullable(String)
  , product_id Nullable(Int64)
  , product_name Nullable(String)
  , product_category Nullable(String)
  , metric_rank Nullable(Int32)
  , revenue Nullable(Float64)
  , total_sales_qty Nullable(Int64)
  , order_count Nullable(Int64)
  , avg_rating Nullable(Float64)
  , reviews_count Nullable(Int64)
)
ENGINE = MergeTree
ORDER BY tuple();

CREATE TABLE IF NOT EXISTS marts.sales_by_customers
(
    report_section Nullable(String)
  , customer_id Nullable(Int64)
  , customer_full_name Nullable(String)
  , customer_country Nullable(String)
  , customer_email Nullable(String)
  , metric_rank Nullable(Int32)
  , total_revenue Nullable(Float64)
  , order_count Nullable(Int64)
  , avg_check Nullable(Float64)
  , customers_in_country Nullable(Int64)
)
ENGINE = MergeTree
ORDER BY tuple();

CREATE TABLE IF NOT EXISTS marts.sales_by_time
(
    report_section Nullable(String)
  , year_number Nullable(Int32)
  , month_number Nullable(Int32)
  , month_name Nullable(String)
  , period_label Nullable(String)
  , total_revenue Nullable(Float64)
  , order_count Nullable(Int64)
  , avg_order_size Nullable(Float64)
)
ENGINE = MergeTree
ORDER BY tuple();

CREATE TABLE IF NOT EXISTS marts.sales_by_stores
(
    report_section Nullable(String)
  , store_id Nullable(Int64)
  , store_name Nullable(String)
  , store_city Nullable(String)
  , store_country Nullable(String)
  , metric_rank Nullable(Int32)
  , total_revenue Nullable(Float64)
  , order_count Nullable(Int64)
  , avg_check Nullable(Float64)
  , sales_share_qty Nullable(Int64)
)
ENGINE = MergeTree
ORDER BY tuple();

CREATE TABLE IF NOT EXISTS marts.sales_by_suppliers
(
    report_section Nullable(String)
  , supplier_id Nullable(Int64)
  , supplier_name Nullable(String)
  , supplier_country Nullable(String)
  , metric_rank Nullable(Int32)
  , total_revenue Nullable(Float64)
  , avg_product_price Nullable(Float64)
  , order_count Nullable(Int64)
  , sales_share_qty Nullable(Int64)
)
ENGINE = MergeTree
ORDER BY tuple();

CREATE TABLE IF NOT EXISTS marts.product_quality
(
    report_section Nullable(String)
  , product_id Nullable(Int64)
  , product_name Nullable(String)
  , product_category Nullable(String)
  , metric_rank Nullable(Int32)
  , product_rating Nullable(Float64)
  , reviews_count Nullable(Int64)
  , total_sales_qty Nullable(Int64)
  , revenue Nullable(Float64)
  , rating_sales_correlation Nullable(Float64)
  , note Nullable(String)
)
ENGINE = MergeTree
ORDER BY tuple();
