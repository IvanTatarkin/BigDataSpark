from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common import (
    CLICKHOUSE_CONNECTION_PROPERTIES,
    CLICKHOUSE_JDBC_URL,
    POSTGRES_CONNECTION_PROPERTIES,
    POSTGRES_JDBC_URL,
    create_spark_session,
)


def load_star_schema(spark):
    fact_sales = spark.read.jdbc(
        url=POSTGRES_JDBC_URL,
        table="dwh.fact_sales",
        properties=POSTGRES_CONNECTION_PROPERTIES,
    )
    dim_products = spark.read.jdbc(
        url=POSTGRES_JDBC_URL,
        table="dwh.dim_products",
        properties=POSTGRES_CONNECTION_PROPERTIES,
    )
    dim_customers = spark.read.jdbc(
        url=POSTGRES_JDBC_URL,
        table="dwh.dim_customers",
        properties=POSTGRES_CONNECTION_PROPERTIES,
    )
    dim_stores = spark.read.jdbc(
        url=POSTGRES_JDBC_URL,
        table="dwh.dim_stores",
        properties=POSTGRES_CONNECTION_PROPERTIES,
    )
    dim_suppliers = spark.read.jdbc(
        url=POSTGRES_JDBC_URL,
        table="dwh.dim_suppliers",
        properties=POSTGRES_CONNECTION_PROPERTIES,
    )
    dim_dates = spark.read.jdbc(
        url=POSTGRES_JDBC_URL,
        table="dwh.dim_dates",
        properties=POSTGRES_CONNECTION_PROPERTIES,
    )

    sales_enriched = (
        fact_sales.alias("f")
        .join(dim_products.alias("p"), "product_id", "left")
        .join(dim_customers.alias("c"), "customer_id", "left")
        .join(dim_stores.alias("st"), "store_id", "left")
        .join(dim_dates.alias("d"), "date_id", "left")
        .join(dim_suppliers.alias("sup"), F.col("p.supplier_nk") == F.col("sup.supplier_nk"), "left")
        .select(
            F.col("f.sale_id").alias("sale_id"),
            F.col("f.date_id").alias("date_id"),
            F.col("f.customer_id").alias("customer_id"),
            F.col("f.product_id").alias("product_id"),
            F.col("f.store_id").alias("store_id"),
            F.col("f.sale_quantity").alias("sale_quantity"),
            F.col("f.sale_total_price").alias("sale_total_price"),
            F.col("f.sale_unit_price").alias("sale_unit_price"),
            F.col("f.sale_date").alias("sale_date"),
            F.col("p.product_name").alias("product_name"),
            F.col("p.product_category").alias("product_category"),
            F.col("p.product_price").alias("product_price"),
            F.col("p.product_rating").alias("product_rating"),
            F.col("p.product_reviews").alias("product_reviews"),
            F.col("p.supplier_nk").alias("supplier_nk"),
            F.concat_ws(" ", "c.customer_first_name", "c.customer_last_name").alias("customer_full_name"),
            F.col("c.customer_country").alias("customer_country"),
            F.col("c.customer_email").alias("customer_email"),
            F.col("st.store_name").alias("store_name"),
            F.col("st.store_city").alias("store_city"),
            F.col("st.store_country").alias("store_country"),
            F.col("d.year_number").alias("year_number"),
            F.col("d.month_number").alias("month_number"),
            F.col("d.month_name").alias("month_name"),
            F.col("sup.supplier_id").alias("supplier_id"),
            F.col("sup.supplier_name").alias("supplier_name"),
            F.col("sup.supplier_country").alias("supplier_country"),
        )
    )

    return sales_enriched


def save_to_clickhouse(df, table_name):
    (
        df.write.mode("append")
        .jdbc(
            url=CLICKHOUSE_JDBC_URL,
            table=table_name,
            properties=CLICKHOUSE_CONNECTION_PROPERTIES,
        )
    )


def build_sales_by_products(df):
    product_window = Window.orderBy(F.desc("revenue"), F.asc("product_name"))

    top_products = (
        df.groupBy("product_id", "product_name", "product_category")
        .agg(
            F.round(F.sum("sale_total_price"), 2).alias("revenue"),
            F.sum("sale_quantity").alias("total_sales_qty"),
            F.countDistinct("sale_id").alias("order_count"),
            F.round(F.avg("product_rating"), 2).alias("avg_rating"),
            F.max("product_reviews").alias("reviews_count"),
        )
        .withColumn("metric_rank", F.row_number().over(product_window))
        .where(F.col("metric_rank") <= 10)
        .withColumn("report_section", F.lit("top_10_products"))
    )

    category_revenue = (
        df.groupBy("product_category")
        .agg(
            F.round(F.sum("sale_total_price"), 2).alias("revenue"),
            F.sum("sale_quantity").alias("total_sales_qty"),
            F.countDistinct("sale_id").alias("order_count"),
        )
        .withColumn("report_section", F.lit("revenue_by_category"))
        .withColumn("product_id", F.lit(None).cast("bigint"))
        .withColumn("product_name", F.lit(None).cast("string"))
        .withColumn("metric_rank", F.lit(None).cast("int"))
        .withColumn("avg_rating", F.lit(None).cast("double"))
        .withColumn("reviews_count", F.lit(None).cast("bigint"))
    )

    product_feedback = (
        df.groupBy("product_id", "product_name", "product_category")
        .agg(
            F.round(F.avg("product_rating"), 2).alias("avg_rating"),
            F.max("product_reviews").alias("reviews_count"),
        )
        .withColumn("report_section", F.lit("rating_and_reviews"))
        .withColumn("metric_rank", F.lit(None).cast("int"))
        .withColumn("revenue", F.lit(None).cast("double"))
        .withColumn("total_sales_qty", F.lit(None).cast("bigint"))
        .withColumn("order_count", F.lit(None).cast("bigint"))
    )

    return (
        top_products.select(
            "report_section",
            "product_id",
            "product_name",
            "product_category",
            "metric_rank",
            "revenue",
            "total_sales_qty",
            "order_count",
            "avg_rating",
            "reviews_count",
        )
        .unionByName(
            category_revenue.select(
                "report_section",
                "product_id",
                "product_name",
                "product_category",
                "metric_rank",
                "revenue",
                "total_sales_qty",
                "order_count",
                "avg_rating",
                "reviews_count",
            )
        )
        .unionByName(
            product_feedback.select(
                "report_section",
                "product_id",
                "product_name",
                "product_category",
                "metric_rank",
                "revenue",
                "total_sales_qty",
                "order_count",
                "avg_rating",
                "reviews_count",
            )
        )
    )


def build_sales_by_customers(df):
    customer_window = Window.orderBy(F.desc("total_revenue"), F.asc("customer_full_name"))

    top_customers = (
        df.groupBy("customer_id", "customer_full_name", "customer_country", "customer_email")
        .agg(
            F.round(F.sum("sale_total_price"), 2).alias("total_revenue"),
            F.countDistinct("sale_id").alias("order_count"),
            F.round(F.avg("sale_total_price"), 2).alias("avg_check"),
        )
        .withColumn("metric_rank", F.row_number().over(customer_window))
        .where(F.col("metric_rank") <= 10)
        .withColumn("report_section", F.lit("top_10_customers"))
        .withColumn("customers_in_country", F.lit(None).cast("bigint"))
    )

    customers_by_country = (
        df.select("customer_id", "customer_country")
        .dropDuplicates(["customer_id"])
        .groupBy("customer_country")
        .agg(F.count("customer_id").alias("customers_in_country"))
        .withColumn("report_section", F.lit("customers_by_country"))
        .withColumn("customer_id", F.lit(None).cast("bigint"))
        .withColumn("customer_full_name", F.lit(None).cast("string"))
        .withColumn("customer_email", F.lit(None).cast("string"))
        .withColumn("metric_rank", F.lit(None).cast("int"))
        .withColumn("total_revenue", F.lit(None).cast("double"))
        .withColumn("order_count", F.lit(None).cast("bigint"))
        .withColumn("avg_check", F.lit(None).cast("double"))
    )

    avg_check_by_customer = (
        df.groupBy("customer_id", "customer_full_name", "customer_country", "customer_email")
        .agg(F.round(F.avg("sale_total_price"), 2).alias("avg_check"))
        .withColumn("report_section", F.lit("avg_check_by_customer"))
        .withColumn("metric_rank", F.lit(None).cast("int"))
        .withColumn("total_revenue", F.lit(None).cast("double"))
        .withColumn("order_count", F.lit(None).cast("bigint"))
        .withColumn("customers_in_country", F.lit(None).cast("bigint"))
    )

    return (
        top_customers.select(
            "report_section",
            "customer_id",
            "customer_full_name",
            "customer_country",
            "customer_email",
            "metric_rank",
            "total_revenue",
            "order_count",
            "avg_check",
            "customers_in_country",
        )
        .unionByName(
            customers_by_country.select(
                "report_section",
                "customer_id",
                "customer_full_name",
                "customer_country",
                "customer_email",
                "metric_rank",
                "total_revenue",
                "order_count",
                "avg_check",
                "customers_in_country",
            )
        )
        .unionByName(
            avg_check_by_customer.select(
                "report_section",
                "customer_id",
                "customer_full_name",
                "customer_country",
                "customer_email",
                "metric_rank",
                "total_revenue",
                "order_count",
                "avg_check",
                "customers_in_country",
            )
        )
    )


def build_sales_by_time(df):
    monthly_trend = (
        df.groupBy("year_number", "month_number", "month_name")
        .agg(
            F.round(F.sum("sale_total_price"), 2).alias("total_revenue"),
            F.countDistinct("sale_id").alias("order_count"),
            F.round(F.avg("sale_total_price"), 2).alias("avg_order_size"),
        )
        .withColumn("report_section", F.lit("monthly_trend"))
        .withColumn("period_label", F.concat_ws("-", F.col("year_number"), F.lpad(F.col("month_number").cast("string"), 2, "0")))
    )

    yearly_trend = (
        df.groupBy("year_number")
        .agg(
            F.round(F.sum("sale_total_price"), 2).alias("total_revenue"),
            F.countDistinct("sale_id").alias("order_count"),
            F.round(F.avg("sale_total_price"), 2).alias("avg_order_size"),
        )
        .withColumn("report_section", F.lit("yearly_trend"))
        .withColumn("month_number", F.lit(None).cast("int"))
        .withColumn("month_name", F.lit(None).cast("string"))
        .withColumn("period_label", F.col("year_number").cast("string"))
    )

    revenue_comparison = (
        df.groupBy("year_number")
        .agg(F.round(F.sum("sale_total_price"), 2).alias("total_revenue"))
        .withColumn(
            "total_revenue",
            F.round(
                F.col("total_revenue")
                - F.lag("total_revenue").over(Window.orderBy("year_number")),
                2,
            ),
        )
        .withColumn("report_section", F.lit("year_to_year_delta"))
        .withColumn("month_number", F.lit(None).cast("int"))
        .withColumn("month_name", F.lit(None).cast("string"))
        .withColumn("period_label", F.col("year_number").cast("string"))
        .withColumn("order_count", F.lit(None).cast("bigint"))
        .withColumn("avg_order_size", F.lit(None).cast("double"))
    )

    return (
        monthly_trend.select(
            "report_section",
            "year_number",
            "month_number",
            "month_name",
            "period_label",
            "total_revenue",
            "order_count",
            "avg_order_size",
        )
        .unionByName(
            yearly_trend.select(
                "report_section",
                "year_number",
                "month_number",
                "month_name",
                "period_label",
                "total_revenue",
                "order_count",
                "avg_order_size",
            )
        )
        .unionByName(
            revenue_comparison.select(
                "report_section",
                "year_number",
                "month_number",
                "month_name",
                "period_label",
                "total_revenue",
                "order_count",
                "avg_order_size",
            )
        )
    )


def build_sales_by_stores(df):
    store_window = Window.orderBy(F.desc("total_revenue"), F.asc("store_name"))

    top_stores = (
        df.groupBy("store_id", "store_name", "store_city", "store_country")
        .agg(
            F.round(F.sum("sale_total_price"), 2).alias("total_revenue"),
            F.countDistinct("sale_id").alias("order_count"),
            F.round(F.avg("sale_total_price"), 2).alias("avg_check"),
        )
        .withColumn("metric_rank", F.row_number().over(store_window))
        .where(F.col("metric_rank") <= 5)
        .withColumn("report_section", F.lit("top_5_stores"))
        .withColumn("sales_share_qty", F.lit(None).cast("bigint"))
    )

    sales_by_geography = (
        df.groupBy("store_city", "store_country")
        .agg(
            F.sum("sale_quantity").alias("sales_share_qty"),
            F.round(F.sum("sale_total_price"), 2).alias("total_revenue"),
        )
        .withColumn("report_section", F.lit("sales_by_city_country"))
        .withColumn("store_id", F.lit(None).cast("bigint"))
        .withColumn("store_name", F.lit(None).cast("string"))
        .withColumn("metric_rank", F.lit(None).cast("int"))
        .withColumn("order_count", F.lit(None).cast("bigint"))
        .withColumn("avg_check", F.lit(None).cast("double"))
    )

    avg_check_by_store = (
        df.groupBy("store_id", "store_name", "store_city", "store_country")
        .agg(F.round(F.avg("sale_total_price"), 2).alias("avg_check"))
        .withColumn("report_section", F.lit("avg_check_by_store"))
        .withColumn("metric_rank", F.lit(None).cast("int"))
        .withColumn("total_revenue", F.lit(None).cast("double"))
        .withColumn("order_count", F.lit(None).cast("bigint"))
        .withColumn("sales_share_qty", F.lit(None).cast("bigint"))
    )

    return (
        top_stores.select(
            "report_section",
            "store_id",
            "store_name",
            "store_city",
            "store_country",
            "metric_rank",
            "total_revenue",
            "order_count",
            "avg_check",
            "sales_share_qty",
        )
        .unionByName(
            sales_by_geography.select(
                "report_section",
                "store_id",
                "store_name",
                "store_city",
                "store_country",
                "metric_rank",
                "total_revenue",
                "order_count",
                "avg_check",
                "sales_share_qty",
            )
        )
        .unionByName(
            avg_check_by_store.select(
                "report_section",
                "store_id",
                "store_name",
                "store_city",
                "store_country",
                "metric_rank",
                "total_revenue",
                "order_count",
                "avg_check",
                "sales_share_qty",
            )
        )
    )


def build_sales_by_suppliers(df):
    supplier_window = Window.orderBy(F.desc("total_revenue"), F.asc("supplier_name"))

    top_suppliers = (
        df.groupBy("supplier_id", "supplier_name", "supplier_country")
        .agg(
            F.round(F.sum("sale_total_price"), 2).alias("total_revenue"),
            F.countDistinct("sale_id").alias("order_count"),
            F.round(F.avg("product_price"), 2).alias("avg_product_price"),
        )
        .withColumn("metric_rank", F.row_number().over(supplier_window))
        .where(F.col("metric_rank") <= 5)
        .withColumn("report_section", F.lit("top_5_suppliers"))
        .withColumn("sales_share_qty", F.lit(None).cast("bigint"))
    )

    avg_price_by_supplier = (
        df.groupBy("supplier_id", "supplier_name", "supplier_country")
        .agg(F.round(F.avg("product_price"), 2).alias("avg_product_price"))
        .withColumn("report_section", F.lit("avg_price_by_supplier"))
        .withColumn("metric_rank", F.lit(None).cast("int"))
        .withColumn("total_revenue", F.lit(None).cast("double"))
        .withColumn("order_count", F.lit(None).cast("bigint"))
        .withColumn("sales_share_qty", F.lit(None).cast("bigint"))
    )

    sales_by_supplier_country = (
        df.groupBy("supplier_country")
        .agg(F.sum("sale_quantity").alias("sales_share_qty"))
        .withColumn("report_section", F.lit("sales_by_supplier_country"))
        .withColumn("supplier_id", F.lit(None).cast("bigint"))
        .withColumn("supplier_name", F.lit(None).cast("string"))
        .withColumn("metric_rank", F.lit(None).cast("int"))
        .withColumn("total_revenue", F.lit(None).cast("double"))
        .withColumn("avg_product_price", F.lit(None).cast("double"))
        .withColumn("order_count", F.lit(None).cast("bigint"))
    )

    return (
        top_suppliers.select(
            "report_section",
            "supplier_id",
            "supplier_name",
            "supplier_country",
            "metric_rank",
            "total_revenue",
            "avg_product_price",
            "order_count",
            "sales_share_qty",
        )
        .unionByName(
            avg_price_by_supplier.select(
                "report_section",
                "supplier_id",
                "supplier_name",
                "supplier_country",
                "metric_rank",
                "total_revenue",
                "avg_product_price",
                "order_count",
                "sales_share_qty",
            )
        )
        .unionByName(
            sales_by_supplier_country.select(
                "report_section",
                "supplier_id",
                "supplier_name",
                "supplier_country",
                "metric_rank",
                "total_revenue",
                "avg_product_price",
                "order_count",
                "sales_share_qty",
            )
        )
    )


def build_product_quality(df):
    top_rating_window = Window.orderBy(F.desc("product_rating"), F.desc("reviews_count"), F.asc("product_name"))
    low_rating_window = Window.orderBy(F.asc("product_rating"), F.desc("reviews_count"), F.asc("product_name"))
    reviews_window = Window.orderBy(F.desc("reviews_count"), F.asc("product_name"))

    product_stats = (
        df.groupBy("product_id", "product_name", "product_category")
        .agg(
            F.round(F.avg("product_rating"), 2).alias("product_rating"),
            F.max("product_reviews").alias("reviews_count"),
            F.sum("sale_quantity").alias("total_sales_qty"),
            F.round(F.sum("sale_total_price"), 2).alias("revenue"),
        )
    )

    highest_rated = (
        product_stats
        .withColumn("metric_rank", F.row_number().over(top_rating_window))
        .where(F.col("metric_rank") <= 10)
        .withColumn("report_section", F.lit("highest_rated_products"))
        .withColumn("rating_sales_correlation", F.lit(None).cast("double"))
        .withColumn("note", F.lit("Топ товаров по рейтингу"))
    )

    lowest_rated = (
        product_stats
        .withColumn("metric_rank", F.row_number().over(low_rating_window))
        .where(F.col("metric_rank") <= 10)
        .withColumn("report_section", F.lit("lowest_rated_products"))
        .withColumn("rating_sales_correlation", F.lit(None).cast("double"))
        .withColumn("note", F.lit("Товары с самым низким рейтингом"))
    )

    most_reviewed = (
        product_stats
        .withColumn("metric_rank", F.row_number().over(reviews_window))
        .where(F.col("metric_rank") <= 10)
        .withColumn("report_section", F.lit("most_reviewed_products"))
        .withColumn("rating_sales_correlation", F.lit(None).cast("double"))
        .withColumn("note", F.lit("Топ товаров по числу отзывов"))
    )

    correlation_value = (
        product_stats
        .agg(F.corr("product_rating", "total_sales_qty").alias("rating_sales_correlation"))
        .withColumn("report_section", F.lit("rating_sales_correlation"))
        .withColumn("product_id", F.lit(None).cast("bigint"))
        .withColumn("product_name", F.lit(None).cast("string"))
        .withColumn("product_category", F.lit(None).cast("string"))
        .withColumn("metric_rank", F.lit(None).cast("int"))
        .withColumn("product_rating", F.lit(None).cast("double"))
        .withColumn("reviews_count", F.lit(None).cast("bigint"))
        .withColumn("total_sales_qty", F.lit(None).cast("bigint"))
        .withColumn("revenue", F.lit(None).cast("double"))
        .withColumn("note", F.lit("Корреляция между рейтингом и количеством продаж"))
    )

    return (
        highest_rated.select(
            "report_section",
            "product_id",
            "product_name",
            "product_category",
            "metric_rank",
            "product_rating",
            "reviews_count",
            "total_sales_qty",
            "revenue",
            "rating_sales_correlation",
            "note",
        )
        .unionByName(
            lowest_rated.select(
                "report_section",
                "product_id",
                "product_name",
                "product_category",
                "metric_rank",
                "product_rating",
                "reviews_count",
                "total_sales_qty",
                "revenue",
                "rating_sales_correlation",
                "note",
            )
        )
        .unionByName(
            most_reviewed.select(
                "report_section",
                "product_id",
                "product_name",
                "product_category",
                "metric_rank",
                "product_rating",
                "reviews_count",
                "total_sales_qty",
                "revenue",
                "rating_sales_correlation",
                "note",
            )
        )
        .unionByName(
            correlation_value.select(
                "report_section",
                "product_id",
                "product_name",
                "product_category",
                "metric_rank",
                "product_rating",
                "reviews_count",
                "total_sales_qty",
                "revenue",
                "rating_sales_correlation",
                "note",
            )
        )
    )


def main():
    spark = create_spark_session("etl-postgres-star-to-clickhouse-marts")
    sales_enriched = load_star_schema(spark)

    save_to_clickhouse(build_sales_by_products(sales_enriched), "marts.sales_by_products")
    save_to_clickhouse(build_sales_by_customers(sales_enriched), "marts.sales_by_customers")
    save_to_clickhouse(build_sales_by_time(sales_enriched), "marts.sales_by_time")
    save_to_clickhouse(build_sales_by_stores(sales_enriched), "marts.sales_by_stores")
    save_to_clickhouse(build_sales_by_suppliers(sales_enriched), "marts.sales_by_suppliers")
    save_to_clickhouse(build_product_quality(sales_enriched), "marts.product_quality")

    spark.stop()


if __name__ == "__main__":
    main()
