from pyspark.sql import Window
from pyspark.sql import functions as F

from common import (
    POSTGRES_CONNECTION_PROPERTIES,
    POSTGRES_JDBC_URL,
    create_spark_session,
)


def with_surrogate_key(df, key_column):
    ordering = key_column if isinstance(key_column, list) else [key_column]
    window = Window.orderBy(*ordering)
    return df.withColumn("sk_id", F.row_number().over(window))


def main():
    spark = create_spark_session("etl-raw-to-postgres-star")

    raw_df = (
        spark.read.jdbc(
            url=POSTGRES_JDBC_URL,
            table="raw.mock_data",
            properties=POSTGRES_CONNECTION_PROPERTIES,
        )
        .withColumn("sale_date_parsed", F.to_date("sale_date", "M/d/yyyy"))
        .withColumn("product_release_date_parsed", F.to_date("product_release_date", "M/d/yyyy"))
        .withColumn("product_expiry_date_parsed", F.to_date("product_expiry_date", "M/d/yyyy"))
        .withColumn("store_nk", F.sha2(F.concat_ws("||", "store_name", "store_location", "store_city", "store_country", "store_email"), 256))
        .withColumn("supplier_nk", F.sha2(F.concat_ws("||", "supplier_name", "supplier_email", "supplier_phone", "supplier_country"), 256))
    )

    dim_customers = (
        raw_df.select(
            F.col("sale_customer_id").alias("customer_nk"),
            "customer_first_name",
            "customer_last_name",
            "customer_age",
            "customer_email",
            "customer_country",
            "customer_postal_code",
            "customer_pet_type",
            "customer_pet_name",
            "customer_pet_breed",
        )
        .dropDuplicates(["customer_nk"])
        .transform(lambda df: with_surrogate_key(df, "customer_nk"))
        .select(
            F.col("sk_id").alias("customer_id"),
            "customer_nk",
            "customer_first_name",
            "customer_last_name",
            "customer_age",
            "customer_email",
            "customer_country",
            "customer_postal_code",
            "customer_pet_type",
            "customer_pet_name",
            "customer_pet_breed",
        )
    )

    dim_sellers = (
        raw_df.select(
            F.col("sale_seller_id").alias("seller_nk"),
            "seller_first_name",
            "seller_last_name",
            "seller_email",
            "seller_country",
            "seller_postal_code",
        )
        .dropDuplicates(["seller_nk"])
        .transform(lambda df: with_surrogate_key(df, "seller_nk"))
        .select(
            F.col("sk_id").alias("seller_id"),
            "seller_nk",
            "seller_first_name",
            "seller_last_name",
            "seller_email",
            "seller_country",
            "seller_postal_code",
        )
    )

    dim_stores = (
        raw_df.select(
            "store_nk",
            "store_name",
            "store_location",
            "store_city",
            "store_state",
            "store_country",
            "store_phone",
            "store_email",
        )
        .dropDuplicates(["store_nk"])
        .transform(lambda df: with_surrogate_key(df, "store_nk"))
        .select(
            F.col("sk_id").alias("store_id"),
            "store_nk",
            "store_name",
            "store_location",
            "store_city",
            "store_state",
            "store_country",
            "store_phone",
            "store_email",
        )
    )

    dim_suppliers = (
        raw_df.select(
            "supplier_nk",
            "supplier_name",
            "supplier_contact",
            "supplier_email",
            "supplier_phone",
            "supplier_address",
            "supplier_city",
            "supplier_country",
        )
        .dropDuplicates(["supplier_nk"])
        .transform(lambda df: with_surrogate_key(df, "supplier_nk"))
        .select(
            F.col("sk_id").alias("supplier_id"),
            "supplier_nk",
            "supplier_name",
            "supplier_contact",
            "supplier_email",
            "supplier_phone",
            "supplier_address",
            "supplier_city",
            "supplier_country",
        )
    )

    dim_products = (
        raw_df.select(
            F.col("sale_product_id").alias("product_nk"),
            "product_name",
            "product_category",
            F.col("product_price").cast("double").alias("product_price"),
            F.col("product_quantity").cast("int").alias("product_quantity"),
            "pet_category",
            F.col("product_weight").cast("double").alias("product_weight"),
            "product_color",
            "product_size",
            "product_brand",
            "product_material",
            "product_description",
            F.col("product_rating").cast("double").alias("product_rating"),
            F.col("product_reviews").cast("int").alias("product_reviews"),
            F.col("product_release_date_parsed").alias("product_release_date"),
            F.col("product_expiry_date_parsed").alias("product_expiry_date"),
            "supplier_nk",
        )
        .dropDuplicates(["product_nk"])
        .transform(lambda df: with_surrogate_key(df, "product_nk"))
        .select(
            F.col("sk_id").alias("product_id"),
            "product_nk",
            "product_name",
            "product_category",
            "product_price",
            "product_quantity",
            "pet_category",
            "product_weight",
            "product_color",
            "product_size",
            "product_brand",
            "product_material",
            "product_description",
            "product_rating",
            "product_reviews",
            "product_release_date",
            "product_expiry_date",
            "supplier_nk",
        )
    )

    dim_dates = (
        raw_df.select(F.col("sale_date_parsed").alias("date_value"))
        .where(F.col("date_value").isNotNull())
        .dropDuplicates(["date_value"])
        .withColumn("date_id", F.date_format("date_value", "yyyyMMdd").cast("int"))
        .withColumn("day_of_month", F.dayofmonth("date_value"))
        .withColumn("month_number", F.month("date_value"))
        .withColumn("month_name", F.date_format("date_value", "MMMM"))
        .withColumn("quarter_number", F.quarter("date_value"))
        .withColumn("year_number", F.year("date_value"))
        .withColumn("week_of_year", F.weekofyear("date_value"))
    )

    fact_sales = (
        raw_df.alias("src")
        .join(dim_customers.select("customer_id", "customer_nk").alias("c"), F.col("src.sale_customer_id") == F.col("c.customer_nk"), "left")
        .join(dim_sellers.select("seller_id", "seller_nk").alias("s"), F.col("src.sale_seller_id") == F.col("s.seller_nk"), "left")
        .join(dim_products.select("product_id", "product_nk").alias("p"), F.col("src.sale_product_id") == F.col("p.product_nk"), "left")
        .join(dim_stores.select("store_id", "store_nk").alias("st"), F.col("src.store_nk") == F.col("st.store_nk"), "left")
        .join(dim_dates.select("date_id", "date_value").alias("d"), F.col("src.sale_date_parsed") == F.col("d.date_value"), "left")
        .select(
            F.col("src.id").alias("sale_id"),
            "date_id",
            "customer_id",
            "seller_id",
            "product_id",
            "store_id",
            F.col("src.sale_quantity").cast("int").alias("sale_quantity"),
            F.col("src.sale_total_price").cast("double").alias("sale_total_price"),
            F.round(F.col("src.sale_total_price") / F.when(F.col("src.sale_quantity") == 0, None).otherwise(F.col("src.sale_quantity")), 2).alias("sale_unit_price"),
            F.col("src.sale_date_parsed").alias("sale_date"),
        )
    )

    (
        dim_customers.write.mode("overwrite")
        .option("truncate", "true")
        .jdbc(POSTGRES_JDBC_URL, "dwh.dim_customers", properties=POSTGRES_CONNECTION_PROPERTIES)
    )
    (
        dim_sellers.write.mode("overwrite")
        .option("truncate", "true")
        .jdbc(POSTGRES_JDBC_URL, "dwh.dim_sellers", properties=POSTGRES_CONNECTION_PROPERTIES)
    )
    (
        dim_stores.write.mode("overwrite")
        .option("truncate", "true")
        .jdbc(POSTGRES_JDBC_URL, "dwh.dim_stores", properties=POSTGRES_CONNECTION_PROPERTIES)
    )
    (
        dim_suppliers.write.mode("overwrite")
        .option("truncate", "true")
        .jdbc(POSTGRES_JDBC_URL, "dwh.dim_suppliers", properties=POSTGRES_CONNECTION_PROPERTIES)
    )
    (
        dim_products.write.mode("overwrite")
        .option("truncate", "true")
        .jdbc(POSTGRES_JDBC_URL, "dwh.dim_products", properties=POSTGRES_CONNECTION_PROPERTIES)
    )
    (
        dim_dates.write.mode("overwrite")
        .option("truncate", "true")
        .jdbc(POSTGRES_JDBC_URL, "dwh.dim_dates", properties=POSTGRES_CONNECTION_PROPERTIES)
    )
    (
        fact_sales.write.mode("overwrite")
        .option("truncate", "true")
        .jdbc(POSTGRES_JDBC_URL, "dwh.fact_sales", properties=POSTGRES_CONNECTION_PROPERTIES)
    )

    spark.stop()


if __name__ == "__main__":
    main()
