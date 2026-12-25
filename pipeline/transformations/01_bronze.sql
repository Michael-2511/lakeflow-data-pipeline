-- =====================================================================
-- BRONZE: date brute din S3, exact cum au venit (toate coloanele STRING).
-- Tabelele tranzactionale sunt STREAMING TABLES citite cu Auto Loader
-- (STREAM read_files): la fiecare rulare se citesc DOAR fisierele noi.
-- Datele de referinta (produse, traduceri) sunt MATERIALIZED VIEWS,
-- recitite complet, pentru ca sunt mici si se schimba rar.
-- =====================================================================

CREATE OR REFRESH STREAMING TABLE olist_project.bronze.orders
COMMENT 'Comenzi brute, ingerate incremental din S3 (Auto Loader)'
AS SELECT
  *,
  _metadata.file_name AS source_file,
  current_timestamp() AS ingest_ts
FROM STREAM read_files(
  's3://databricks-unity-catalog-668226798115-eu-central-1-an/olist/orders/',
  format => 'csv',
  header => true,
  schema => 'order_id STRING, customer_id STRING, order_status STRING,
             order_purchase_timestamp STRING, order_approved_at STRING,
             order_delivered_carrier_date STRING, order_delivered_customer_date STRING,
             order_estimated_delivery_date STRING'
);

CREATE OR REFRESH STREAMING TABLE olist_project.bronze.order_items
COMMENT 'Produse din comenzi, brute, ingerate incremental din S3'
AS SELECT
  *,
  _metadata.file_name AS source_file,
  current_timestamp() AS ingest_ts
FROM STREAM read_files(
  's3://databricks-unity-catalog-668226798115-eu-central-1-an/olist/order_items/',
  format => 'csv',
  header => true,
  schema => 'order_id STRING, order_item_id STRING, product_id STRING, seller_id STRING,
             shipping_limit_date STRING, price STRING, freight_value STRING'
);

CREATE OR REFRESH STREAMING TABLE olist_project.bronze.payments
COMMENT 'Plati brute, ingerate incremental din S3'
AS SELECT
  *,
  _metadata.file_name AS source_file,
  current_timestamp() AS ingest_ts
FROM STREAM read_files(
  's3://databricks-unity-catalog-668226798115-eu-central-1-an/olist/payments/',
  format => 'csv',
  header => true,
  schema => 'order_id STRING, payment_sequential STRING, payment_type STRING,
             payment_installments STRING, payment_value STRING'
);

CREATE OR REFRESH STREAMING TABLE olist_project.bronze.customers
COMMENT 'Clienti bruti, ingerati incremental din S3'
AS SELECT
  *,
  _metadata.file_name AS source_file,
  current_timestamp() AS ingest_ts
FROM STREAM read_files(
  's3://databricks-unity-catalog-668226798115-eu-central-1-an/olist/customers/',
  format => 'csv',
  header => true,
  schema => 'customer_id STRING, customer_unique_id STRING, customer_zip_code_prefix STRING,
             customer_city STRING, customer_state STRING'
);

-- Date de referinta: citire batch (fara STREAM).
CREATE OR REFRESH MATERIALIZED VIEW olist_project.bronze.products
COMMENT 'Catalogul de produse (date de referinta)'
AS SELECT *
FROM read_files(
  's3://databricks-unity-catalog-668226798115-eu-central-1-an/olist/products/',
  format => 'csv',
  header => true,
  schema => 'product_id STRING, product_category_name STRING, product_name_lenght STRING,
             product_description_lenght STRING, product_photos_qty STRING,
             product_weight_g STRING, product_length_cm STRING,
             product_height_cm STRING, product_width_cm STRING'
);

CREATE OR REFRESH MATERIALIZED VIEW olist_project.bronze.category_translation
COMMENT 'Traducerea categoriilor de produse din portugheza in engleza'
AS SELECT *
FROM read_files(
  's3://databricks-unity-catalog-668226798115-eu-central-1-an/olist/category_translation/',
  format => 'csv',
  header => true,
  schema => 'product_category_name STRING, product_category_name_english STRING'
);
