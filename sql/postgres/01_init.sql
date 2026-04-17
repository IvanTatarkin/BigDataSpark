CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS dwh;

DROP TABLE IF EXISTS raw.mock_data;

CREATE TABLE raw.mock_data
(
    id BIGINT
  , customer_first_name TEXT
  , customer_last_name TEXT
  , customer_age INTEGER
  , customer_email TEXT
  , customer_country TEXT
  , customer_postal_code TEXT
  , customer_pet_type TEXT
  , customer_pet_name TEXT
  , customer_pet_breed TEXT
  , seller_first_name TEXT
  , seller_last_name TEXT
  , seller_email TEXT
  , seller_country TEXT
  , seller_postal_code TEXT
  , product_name TEXT
  , product_category TEXT
  , product_price NUMERIC(14, 2)
  , product_quantity INTEGER
  , sale_date TEXT
  , sale_customer_id BIGINT
  , sale_seller_id BIGINT
  , sale_product_id BIGINT
  , sale_quantity INTEGER
  , sale_total_price NUMERIC(14, 2)
  , store_name TEXT
  , store_location TEXT
  , store_city TEXT
  , store_state TEXT
  , store_country TEXT
  , store_phone TEXT
  , store_email TEXT
  , pet_category TEXT
  , product_weight NUMERIC(14, 2)
  , product_color TEXT
  , product_size TEXT
  , product_brand TEXT
  , product_material TEXT
  , product_description TEXT
  , product_rating NUMERIC(4, 2)
  , product_reviews INTEGER
  , product_release_date TEXT
  , product_expiry_date TEXT
  , supplier_name TEXT
  , supplier_contact TEXT
  , supplier_email TEXT
  , supplier_phone TEXT
  , supplier_address TEXT
  , supplier_city TEXT
  , supplier_country TEXT
);

DROP TABLE IF EXISTS dwh.fact_sales;
DROP TABLE IF EXISTS dwh.dim_dates;
DROP TABLE IF EXISTS dwh.dim_products;
DROP TABLE IF EXISTS dwh.dim_suppliers;
DROP TABLE IF EXISTS dwh.dim_stores;
DROP TABLE IF EXISTS dwh.dim_sellers;
DROP TABLE IF EXISTS dwh.dim_customers;

CREATE TABLE dwh.dim_customers
(
    customer_id BIGINT
  , customer_nk BIGINT
  , customer_first_name TEXT
  , customer_last_name TEXT
  , customer_age INTEGER
  , customer_email TEXT
  , customer_country TEXT
  , customer_postal_code TEXT
  , customer_pet_type TEXT
  , customer_pet_name TEXT
  , customer_pet_breed TEXT
);

CREATE TABLE dwh.dim_sellers
(
    seller_id BIGINT
  , seller_nk BIGINT
  , seller_first_name TEXT
  , seller_last_name TEXT
  , seller_email TEXT
  , seller_country TEXT
  , seller_postal_code TEXT
);

CREATE TABLE dwh.dim_stores
(
    store_id BIGINT
  , store_nk TEXT
  , store_name TEXT
  , store_location TEXT
  , store_city TEXT
  , store_state TEXT
  , store_country TEXT
  , store_phone TEXT
  , store_email TEXT
);

CREATE TABLE dwh.dim_suppliers
(
    supplier_id BIGINT
  , supplier_nk TEXT
  , supplier_name TEXT
  , supplier_contact TEXT
  , supplier_email TEXT
  , supplier_phone TEXT
  , supplier_address TEXT
  , supplier_city TEXT
  , supplier_country TEXT
);

CREATE TABLE dwh.dim_products
(
    product_id BIGINT
  , product_nk BIGINT
  , product_name TEXT
  , product_category TEXT
  , product_price DOUBLE PRECISION
  , product_quantity INTEGER
  , pet_category TEXT
  , product_weight DOUBLE PRECISION
  , product_color TEXT
  , product_size TEXT
  , product_brand TEXT
  , product_material TEXT
  , product_description TEXT
  , product_rating DOUBLE PRECISION
  , product_reviews INTEGER
  , product_release_date DATE
  , product_expiry_date DATE
  , supplier_nk TEXT
);

CREATE TABLE dwh.dim_dates
(
    date_id INTEGER
  , date_value DATE
  , day_of_month INTEGER
  , month_number INTEGER
  , month_name TEXT
  , quarter_number INTEGER
  , year_number INTEGER
  , week_of_year INTEGER
);

CREATE TABLE dwh.fact_sales
(
    sale_id BIGINT
  , date_id INTEGER
  , customer_id BIGINT
  , seller_id BIGINT
  , product_id BIGINT
  , store_id BIGINT
  , sale_quantity INTEGER
  , sale_total_price DOUBLE PRECISION
  , sale_unit_price DOUBLE PRECISION
  , sale_date DATE
);
