# Databricks notebook source
# MAGIC %md
# MAGIC # Validare si audit dupa rularea pipeline-ului
# MAGIC
# MAGIC Task-ul 2 din job-ul `olist_job`. Ruleaza dupa pipeline si:
# MAGIC 1. numara randurile din fiecare strat (Bronze, Silver, Gold);
# MAGIC 2. calculeaza randurile respinse de expectations si duplicatele eliminate;
# MAGIC 3. verifica regulile de consistenta (task-ul esueaza daca una nu e respectata);
# MAGIC 4. adauga o linie in `olist_project.gold.run_audit` (istoricul rularilor).
# MAGIC
# MAGIC Parametrul `force_fail = true` face ca prima incercare sa esueze intentionat,
# MAGIC iar reincercarea automata (retry) sa reuseasca - pentru demo-ul de retry.

# COMMAND ----------

dbutils.widgets.text("force_fail", "false")
force_fail = dbutils.widgets.get("force_fail").strip().lower() == "true"

C = "olist_project"


def count(table: str) -> int:
    return spark.table(f"{C}.{table}").count()


def scalar(query: str):
    return spark.sql(query).first()[0]

# COMMAND ----------

# 1. Numarul de randuri pe straturi
counts = {
    "bronze_orders": count("bronze.orders"),
    "silver_orders_validated": count("silver.orders_validated"),
    "silver_orders": count("silver.orders"),
    "bronze_order_items": count("bronze.order_items"),
    "silver_order_items": count("silver.order_items"),
    "bronze_payments": count("bronze.payments"),
    "silver_payments": count("silver.payments"),
    "bronze_customers": count("bronze.customers"),
    "silver_customers": count("silver.customers"),
    "gold_sales_months": count("gold.sales_monthly"),
}

# 2. Randuri respinse (expectations) si duplicate eliminate (AUTO CDC)
counts["rejected_orders"] = counts["bronze_orders"] - counts["silver_orders_validated"]
counts["duplicate_orders_removed"] = counts["silver_orders_validated"] - counts["silver_orders"]
counts["rejected_order_items"] = counts["bronze_order_items"] - counts["silver_order_items"]
counts["rejected_payments"] = counts["bronze_payments"] - counts["silver_payments"]
counts["rejected_customers"] = counts["bronze_customers"] - counts["silver_customers"]

for k, v in counts.items():
    print(f"{k:<28}{v:>10}")

# COMMAND ----------

# 3. Reguli de consistenta
checks = {
    # dupa deduplicare, fiecare order_id apare o singura data
    "orders_unique": scalar(f"SELECT COUNT(*) = COUNT(DISTINCT order_id) FROM {C}.silver.orders"),
    # Silver nu poate avea mai multe randuri decat Bronze
    "silver_le_bronze": counts["silver_orders"] <= counts["bronze_orders"],
    # nicio cheie nula in Silver
    "no_null_keys": scalar(f"""
        SELECT (SELECT COUNT(*) FROM {C}.silver.orders WHERE order_id IS NULL)
             + (SELECT COUNT(*) FROM {C}.silver.order_items WHERE order_id IS NULL)
             + (SELECT COUNT(*) FROM {C}.silver.payments WHERE order_id IS NULL) = 0"""),
    # Gold e consistent cu Silver: suma comenzilor lunare = comenzile valide cu produse
    "gold_matches_silver": scalar(f"""
        SELECT (SELECT SUM(orders) FROM {C}.gold.sales_monthly)
             = (SELECT COUNT(DISTINCT o.order_id)
                FROM {C}.silver.orders o
                JOIN {C}.silver.order_items i ON o.order_id = i.order_id
                WHERE o.order_status NOT IN ('canceled', 'unavailable'))"""),
}

for name, ok in checks.items():
    print(f"{'OK  ' if ok else 'FAIL'} {name}")

# COMMAND ----------

# Demo retry: cu force_fail=true, PRIMA incercare esueaza si lasa un marker;
# reincercarea automata (retry) gaseste markerul, il sterge si continua.
if force_fail:
    marker = f"{C}.gold.retry_marker"
    if not spark.catalog.tableExists(marker):
        spark.sql(f"CREATE TABLE {marker} (ts TIMESTAMP)")
        raise Exception("Esec intentionat (force_fail=true). Job-ul va reincerca automat.")
    spark.sql(f"DROP TABLE {marker}")
    print("Reincercarea (retry) a reusit dupa esecul intentionat.")

# COMMAND ----------

# 4. Istoricul rularilor (tabel Delta in Gold)
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {C}.gold.run_audit (
        audit_ts TIMESTAMP,
        bronze_orders BIGINT, silver_orders BIGINT,
        rejected_orders BIGINT, duplicate_orders_removed BIGINT,
        rejected_order_items BIGINT, rejected_payments BIGINT, rejected_customers BIGINT,
        gold_sales_months BIGINT,
        all_checks_passed BOOLEAN
    )
""")

all_ok = all(checks.values())
row = [(counts["bronze_orders"], counts["silver_orders"],
        counts["rejected_orders"], counts["duplicate_orders_removed"],
        counts["rejected_order_items"], counts["rejected_payments"], counts["rejected_customers"],
        counts["gold_sales_months"], all_ok)]
cols = ["bronze_orders", "silver_orders", "rejected_orders", "duplicate_orders_removed",
        "rejected_order_items", "rejected_payments", "rejected_customers",
        "gold_sales_months", "all_checks_passed"]

from pyspark.sql import functions as F

(spark.createDataFrame(row, cols)
    .withColumn("audit_ts", F.current_timestamp())
    .select("audit_ts", *cols)
    .write.mode("append").saveAsTable(f"{C}.gold.run_audit"))

display(spark.table(f"{C}.gold.run_audit").orderBy("audit_ts"))

# COMMAND ----------

# Esec real daca o verificare de consistenta nu trece (dupa ce s-a salvat auditul)
failed = [name for name, ok in checks.items() if not ok]
if failed:
    raise Exception(f"Verificari esuate: {', '.join(failed)}")

print("Toate verificarile au trecut.")
