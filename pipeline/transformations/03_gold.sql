-- =====================================================================
-- GOLD: agregari pentru raportare (MATERIALIZED VIEWS).
-- Se recalculeaza automat cand se schimba datele din Silver; pe serverless,
-- Databricks incearca sa le actualizeze incremental.
-- Comenzile anulate sau indisponibile nu intra in venit.
-- =====================================================================

-- Venit si numar de comenzi pe luna
CREATE OR REFRESH MATERIALIZED VIEW olist_project.gold.sales_monthly
COMMENT 'Venit, numar de comenzi si valoare medie pe luna'
AS SELECT
  date_trunc('MONTH', o.purchase_ts)                        AS month,
  COUNT(DISTINCT o.order_id)                                AS orders,
  ROUND(SUM(i.price), 2)                                    AS product_revenue,
  ROUND(SUM(i.freight_value), 2)                            AS freight_revenue,
  ROUND(SUM(i.price) / COUNT(DISTINCT o.order_id), 2)       AS avg_order_value
FROM olist_project.silver.orders o
JOIN olist_project.silver.order_items i ON o.order_id = i.order_id
WHERE o.order_status NOT IN ('canceled', 'unavailable')
GROUP BY date_trunc('MONTH', o.purchase_ts);

-- Venit pe categorie de produs
CREATE OR REFRESH MATERIALIZED VIEW olist_project.gold.revenue_by_category
COMMENT 'Venit, comenzi si produse vandute pe categorie'
AS SELECT
  COALESCE(p.category, 'unknown')         AS category,
  COUNT(DISTINCT o.order_id)              AS orders,
  COUNT(*)                                AS items_sold,
  ROUND(SUM(i.price), 2)                  AS revenue
FROM olist_project.silver.orders o
JOIN olist_project.silver.order_items i ON o.order_id = i.order_id
LEFT JOIN olist_project.silver.products p ON i.product_id = p.product_id
WHERE o.order_status NOT IN ('canceled', 'unavailable')
GROUP BY COALESCE(p.category, 'unknown');

-- Performanta livrarilor pe stat
CREATE OR REFRESH MATERIALIZED VIEW olist_project.gold.delivery_by_state
COMMENT 'Timp mediu de livrare si procent de livrari intarziate pe stat'
AS SELECT
  c.customer_state                                                        AS state,
  COUNT(*)                                                                AS delivered_orders,
  ROUND(AVG(datediff(o.delivered_customer_ts, o.purchase_ts)), 1)         AS avg_delivery_days,
  ROUND(100 * AVG(CASE WHEN o.delivered_customer_ts > o.estimated_delivery_ts
                       THEN 1 ELSE 0 END), 1)                             AS late_pct
FROM olist_project.silver.orders o
JOIN olist_project.silver.customers c ON o.customer_id = c.customer_id
WHERE o.order_status = 'delivered'
  AND o.delivered_customer_ts IS NOT NULL
GROUP BY c.customer_state;

-- Distributia metodelor de plata
CREATE OR REFRESH MATERIALIZED VIEW olist_project.gold.payment_mix
COMMENT 'Numar de plati, valoare totala si rate medii pe metoda de plata'
AS SELECT
  pm.payment_type,
  COUNT(*)                                  AS payments,
  ROUND(SUM(pm.payment_value), 2)           AS total_value,
  ROUND(AVG(pm.payment_installments), 1)    AS avg_installments
FROM olist_project.silver.payments pm
JOIN olist_project.silver.orders o ON pm.order_id = o.order_id
GROUP BY pm.payment_type;
