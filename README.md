## Кратко о проекте

Проект использует `PostgreSQL`, `Spark` и `ClickHouse`, загружает исходные CSV в `raw.mock_data`, строит модель звезда в схеме `dwh` и записывает витрины в базу `marts`.

## Что сделано

- исходные CSV автоматически загружаются в `raw.mock_data`
- в PostgreSQL строится модель звезда в схеме `dwh`
- в ClickHouse создаются и заполняются витрины в базе `marts`

## Какие отчеты формируются

- отчет по продуктам - `marts.sales_by_products`
- отчет по клиентам - `marts.sales_by_customers`
- отчет по времени - `marts.sales_by_time`
- отчет по магазинам - `marts.sales_by_stores`
- отчет по поставщикам - `marts.sales_by_suppliers`
- отчет по качеству продукции - `marts.product_quality`

## Запуск

### 1. Поднять контейнер

```bash
docker compose up -d --build
```

### 2. Проверить, что исходные данные загрузились

```bash
docker exec -it bigdata_postgres psql -U postgres -d pet_shop -c "select count(*) from raw.mock_data;"
```

### 3. Запустить Spark-джобу построения модели звезда

```bash
docker exec -it bigdata_spark /opt/spark/bin/spark-submit \
  --jars /opt/spark/custom-jars/postgresql-42.7.3.jar,/opt/spark/custom-jars/clickhouse-jdbc-0.6.3-all.jar \
  /opt/spark/work-dir/app/etl_to_postgres.py
```

### 4. Запустить Spark-джобу построения витрин ClickHouse

```bash
docker exec -it bigdata_spark /opt/spark/bin/spark-submit \
  --jars /opt/spark/custom-jars/postgresql-42.7.3.jar,/opt/spark/custom-jars/clickhouse-jdbc-0.6.3-all.jar \
  /opt/spark/work-dir/app/marts_to_clickhouse.py
```

### Проверка таблиц звезды в PostgreSQL

```bash
docker exec -it bigdata_postgres psql -U postgres -d pet_shop
```

Примеры запросов:

```sql
select count(*) from dwh.dim_customers;
select count(*) from dwh.dim_products;
select count(*) from dwh.fact_sales;
```

### Проверка витрин в ClickHouse

```bash
docker exec -it bigdata_clickhouse clickhouse-client --user spark_user --password spark_pass --database marts
```

Примеры запросов:

```sql
select count(*) from sales_by_products;

select *
from sales_by_products
where report_section = 'top_10_products'
order by metric_rank;

select *
from sales_by_customers
where report_section = 'top_10_customers'
order by metric_rank;

select *
from sales_by_time
where report_section = 'monthly_trend'
order by year_number, month_number;

select *
from product_quality
where report_section = 'rating_sales_correlation';
```
