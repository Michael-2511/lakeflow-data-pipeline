-- =====================================================================
-- SILVER: date curatate si tipizate.
-- - try_cast / try_to_timestamp: valorile invalide devin NULL, nu opresc
--   pipeline-ul; expectations le prind apoi.
-- - EXPECT ... ON VIOLATION DROP ROW: randul invalid este eliminat, iar
--   numarul de randuri eliminate apare in tab-ul de data quality.
-- - EXPECT fara ON VIOLATION: randul trece, dar este numarat (warn).
-- - orders: deduplicare cu AUTO CDC (SCD tip 1) pe cheia order_id.
-- =====================================================================

-- ---------- ORDERS ----------
CREATE OR REFRESH STREAMING TABLE olist_project.silver.orders_validated (
  CONSTRAINT valid_order_id       EXPECT (order_id IS NOT NULL)    ON VIOLATION DROP ROW,
  CONSTRAINT valid_customer_id    EXPECT (customer_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_status         EXPECT (order_status IN ('created', 'approved', 'invoiced',
                                    'processing', 'shipped', 'delivered', 'canceled', 'unavailable'))
                                                                   ON VIOLATION DROP ROW,
  CONSTRAINT valid_purchase_ts    EXPECT (purchase_ts IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT delivery_after_purchase
                                  EXPECT (delivered_customer_ts IS NULL
                                          OR delivered_customer_ts >= purchase_ts)
                                                                   ON VIOLATION DROP ROW
)
COMMENT 'Comenzi validate (inainte de deduplicare)'
AS SELECT
  order_id,
  customer_id,
  lower(trim(order_status))                         AS order_status,
  try_to_timestamp(order_purchase_timestamp)        AS purchase_ts,
  try_to_timestamp(order_approved_at)               AS approved_ts,
  try_to_timestamp(order_delivered_carrier_date)    AS delivered_carrier_ts,
  try_to_timestamp(order_delivered_customer_date)   AS delivered_customer_ts,
  try_to_timestamp(order_estimated_delivery_date)   AS estimated_delivery_ts,
  source_file,
  ingest_ts
FROM STREAM(olist_project.bronze.orders);

-- Tabelul final: o singura linie per order_id. Daca aceeasi comanda
-- soseste de doua ori, AUTO CDC o actualizeaza in loc sa o dubleze.
CREATE OR REFRESH STREAMING TABLE olist_project.silver.orders
COMMENT 'Comenzi curate, deduplicate dupa order_id (AUTO CDC, SCD tip 1)';

CREATE FLOW orders_dedup
AS AUTO CDC INTO olist_project.silver.orders
FROM STREAM(olist_project.silver.orders_validated)
KEYS (order_id)
-- source_file departajeaza doua copii sosite in aceeasi rulare (acelasi ingest_ts)
SEQUENCE BY STRUCT(ingest_ts, source_file)
STORED AS SCD TYPE 1;

-- ---------- ORDER ITEMS ----------
CREATE OR REFRESH STREAMING TABLE olist_project.silver.order_items (
  CONSTRAINT valid_order_id      EXPECT (order_id IS NOT NULL)   ON VIOLATION DROP ROW,
  CONSTRAINT valid_product_id    EXPECT (product_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT positive_price      EXPECT (price > 0)              ON VIOLATION DROP ROW,
  CONSTRAINT non_negative_freight EXPECT (freight_value >= 0)    ON VIOLATION DROP ROW
)
COMMENT 'Produse din comenzi, tipizate si validate'
AS SELECT
  order_id,
  try_cast(order_item_id AS INT)               AS order_item_id,
  product_id,
  seller_id,
  try_to_timestamp(shipping_limit_date)        AS shipping_limit_ts,
  try_cast(price AS DECIMAL(10, 2))            AS price,
  try_cast(freight_value AS DECIMAL(10, 2))    AS freight_value,
  source_file,
  ingest_ts
FROM STREAM(olist_project.bronze.order_items);

-- ---------- PAYMENTS ----------
CREATE OR REFRESH STREAMING TABLE olist_project.silver.payments (
  CONSTRAINT valid_order_id          EXPECT (order_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT non_negative_value      EXPECT (payment_value >= 0)   ON VIOLATION DROP ROW,
  CONSTRAINT valid_payment_type      EXPECT (payment_type IN ('credit_card', 'boleto', 'voucher',
                                       'debit_card', 'not_defined'))  ON VIOLATION DROP ROW,
  -- warn: randul ramane, dar este numarat (Olist are 3 plati 'not_defined')
  CONSTRAINT defined_payment_type    EXPECT (payment_type <> 'not_defined')
)
COMMENT 'Plati tipizate si validate'
AS SELECT
  order_id,
  try_cast(payment_sequential AS INT)            AS payment_sequential,
  lower(trim(payment_type))                      AS payment_type,
  try_cast(payment_installments AS INT)          AS payment_installments,
  try_cast(payment_value AS DECIMAL(10, 2))      AS payment_value,
  source_file,
  ingest_ts
FROM STREAM(olist_project.bronze.payments);

-- ---------- CUSTOMERS ----------
CREATE OR REFRESH STREAMING TABLE olist_project.silver.customers (
  CONSTRAINT valid_customer_id EXPECT (customer_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_state       EXPECT (customer_state IN ('AC', 'AL', 'AM', 'AP', 'BA', 'CE',
                                 'DF', 'ES', 'GO', 'MA', 'MG', 'MS', 'MT', 'PA', 'PB', 'PE',
                                 'PI', 'PR', 'RJ', 'RN', 'RO', 'RR', 'RS', 'SC', 'SE', 'SP',
                                 'TO'))                         ON VIOLATION DROP ROW
)
COMMENT 'Clienti validati (codul postal ramane STRING ca sa pastreze zerourile de la inceput)'
AS SELECT
  customer_id,
  customer_unique_id,
  customer_zip_code_prefix,
  initcap(trim(customer_city))   AS customer_city,
  upper(trim(customer_state))    AS customer_state,
  source_file,
  ingest_ts
FROM STREAM(olist_project.bronze.customers);

-- ---------- PRODUCTS (dimensiune, cu categoria tradusa) ----------
CREATE OR REFRESH MATERIALIZED VIEW olist_project.silver.products (
  CONSTRAINT valid_product_id EXPECT (product_id IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'Produse cu categoria tradusa in engleza'
AS SELECT
  p.product_id,
  p.product_category_name                                              AS category_pt,
  COALESCE(t.product_category_name_english, p.product_category_name, 'unknown') AS category,
  try_cast(p.product_weight_g AS INT)                                  AS weight_g
FROM olist_project.bronze.products p
LEFT JOIN olist_project.bronze.category_translation t
  ON p.product_category_name = t.product_category_name;
