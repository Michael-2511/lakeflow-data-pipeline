"""
Imparte dataset-ul Olist in loturi incrementale pentru demo-ul Lakeflow.

Loturi (dupa order_purchase_timestamp):
  lot1: pana la 2017-12-31 inclusiv  -> rularea initiala
  lot2: 2018-01-01 .. 2018-04-30     -> prima rulare incrementala
  lot3: 2018-05-01 ..                -> a doua rulare incrementala
  lot4: date stricate intentionat    -> demo pentru expectations

order_items, payments si customers urmeaza lotul comenzii (dupa order_id /
customer_id), ca relatiile sa ramana consistente in fiecare lot.

Utilizare:
  python split_batches.py --input "C:/cale/catre/olist" --output "C:/cale/output"

Rezultat (structura de incarcat in S3, sub prefixul olist/):
  <output>/olist/orders/orders_lot1.csv ... orders_lot4_bad.csv
  <output>/olist/order_items/...
  <output>/olist/payments/...
  <output>/olist/customers/...
  <output>/olist/products/olist_products_dataset.csv              (daca exista)
  <output>/olist/category_translation/product_category_name_translation.csv
"""

import argparse
import csv
import shutil
from collections import Counter
from pathlib import Path

FILES = {
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "payments": "olist_order_payments_dataset.csv",
    "customers": "olist_customers_dataset.csv",
}
OPTIONAL_FILES = {
    "products": "olist_products_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}

LOT2_START = "2018-01-01"
LOT3_START = "2018-05-01"


def lot_for_timestamp(ts: str) -> str:
    # Format Olist: "2017-10-02 10:56:33"; comparatia lexicografica e corecta.
    if ts < LOT2_START:
        return "lot1"
    if ts < LOT3_START:
        return "lot2"
    return "lot3"


def read_csv(path: Path):
    # utf-8-sig elimina un eventual BOM la inceputul fisierului.
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        return reader.fieldnames, list(reader)


def write_csv(path: Path, fieldnames, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def split_by_key(rows, key, key_to_lot, default_lot="lot1"):
    out = {"lot1": [], "lot2": [], "lot3": []}
    for row in rows:
        out[key_to_lot.get(row[key], default_lot)].append(row)
    return out


def bad_rows(orders_fields, items_fields, pay_fields, cust_fields, sample_order):
    """Randuri stricate intentionat. Fiecare incalca o regula din Silver."""
    def order(**kw):
        row = {f: "" for f in orders_fields}
        row.update({
            "order_status": "delivered",
            "order_purchase_timestamp": "2018-09-01 10:00:00",
            "order_estimated_delivery_date": "2018-09-20 00:00:00",
        })
        row.update(kw)
        return row

    orders = [
        # order_id lipsa
        order(order_id="", customer_id="bad_customer_01"),
        # status invalid
        order(order_id="bad_order_02", customer_id="bad_customer_02", order_status="lost_in_space"),
        # data cumpararii lipsa
        order(order_id="bad_order_03", customer_id="bad_customer_03", order_purchase_timestamp=""),
        # livrata inainte de cumparare
        order(order_id="bad_order_04", customer_id="bad_customer_04",
              order_delivered_customer_date="2018-08-01 10:00:00"),
        # comanda valida, ca lotul sa aiba si date bune
        order(order_id="good_order_05", customer_id="good_customer_05",
              order_delivered_customer_date="2018-09-10 10:00:00"),
        # duplicat exact al unei comenzi existente din lot1 (test deduplicare)
        dict(sample_order),
    ]

    def item(**kw):
        row = {f: "" for f in items_fields}
        row.update({
            "order_item_id": "1",
            "product_id": "bad_product",
            "seller_id": "bad_seller",
            "shipping_limit_date": "2018-09-05 10:00:00",
            "price": "50.00",
            "freight_value": "10.00",
        })
        row.update(kw)
        return row

    items = [
        item(order_id="bad_order_04", price="-25.00"),        # pret negativ
        item(order_id="bad_order_02", freight_value="-5.00"),  # transport negativ
        item(order_id=""),                                     # order_id lipsa
        item(order_id="good_order_05"),                        # valid
    ]

    def payment(**kw):
        row = {f: "" for f in pay_fields}
        row.update({
            "payment_sequential": "1",
            "payment_type": "credit_card",
            "payment_installments": "1",
            "payment_value": "60.00",
        })
        row.update(kw)
        return row

    payments = [
        payment(order_id="bad_order_04", payment_value="-60.00"),       # valoare negativa
        payment(order_id="bad_order_02", payment_type="bitcoin"),       # tip necunoscut
        payment(order_id="good_order_05"),                              # valid
    ]

    def customer(**kw):
        row = {f: "" for f in cust_fields}
        row.update({
            "customer_unique_id": "bad_unique",
            "customer_zip_code_prefix": "01000",
            "customer_city": "sao paulo",
            "customer_state": "SP",
        })
        row.update(kw)
        return row

    customers = [
        customer(customer_id="bad_customer_02", customer_state="XX"),  # stat invalid
        customer(customer_id=""),                                      # id lipsa
        customer(customer_id="good_customer_05"),                      # valid
    ]

    return orders, items, payments, customers


def main():
    parser = argparse.ArgumentParser(description="Imparte Olist in loturi incrementale.")
    parser.add_argument("--input", required=True, help="Folderul cu CSV-urile Olist")
    parser.add_argument("--output", required=True, help="Folderul in care se scriu loturile")
    args = parser.parse_args()

    src = Path(args.input)
    out = Path(args.output) / "olist"

    missing = [name for name in FILES.values() if not (src / name).exists()]
    if missing:
        raise SystemExit(f"Lipsesc fisierele din {src}: {', '.join(missing)}")

    o_fields, orders = read_csv(src / FILES["orders"])
    i_fields, items = read_csv(src / FILES["order_items"])
    p_fields, payments = read_csv(src / FILES["payments"])
    c_fields, customers = read_csv(src / FILES["customers"])

    order_lot = {o["order_id"]: lot_for_timestamp(o["order_purchase_timestamp"]) for o in orders}
    customer_lot = {o["customer_id"]: order_lot[o["order_id"]] for o in orders}

    split = {
        "orders": (o_fields, split_by_key(orders, "order_id", order_lot)),
        "order_items": (i_fields, split_by_key(items, "order_id", order_lot)),
        "payments": (p_fields, split_by_key(payments, "order_id", order_lot)),
        "customers": (c_fields, split_by_key(customers, "customer_id", customer_lot)),
    }

    for table, (fields, lots) in split.items():
        for lot, rows in lots.items():
            write_csv(out / table / f"{table}_{lot}.csv", fields, rows)

    sample_order = split["orders"][1]["lot1"][0]
    b_orders, b_items, b_pay, b_cust = bad_rows(o_fields, i_fields, p_fields, c_fields, sample_order)
    write_csv(out / "orders" / "orders_lot4_bad.csv", o_fields, b_orders)
    write_csv(out / "order_items" / "order_items_lot4_bad.csv", i_fields, b_items)
    write_csv(out / "payments" / "payments_lot4_bad.csv", p_fields, b_pay)
    write_csv(out / "customers" / "customers_lot4_bad.csv", c_fields, b_cust)

    for folder, name in OPTIONAL_FILES.items():
        if (src / name).exists():
            (out / folder).mkdir(parents=True, exist_ok=True)
            shutil.copy2(src / name, out / folder / name)

    # Raport, util si pentru slide-ul cu rezultate.
    print(f"Output: {out}\n")
    print(f"{'tabel':<14}{'lot1':>10}{'lot2':>10}{'lot3':>10}{'lot4_bad':>10}{'total_1-3':>11}")
    bad_counts = {"orders": len(b_orders), "order_items": len(b_items),
                  "payments": len(b_pay), "customers": len(b_cust)}
    for table, (_, lots) in split.items():
        c = Counter({lot: len(rows) for lot, rows in lots.items()})
        total = sum(c.values())
        print(f"{table:<14}{c['lot1']:>10}{c['lot2']:>10}{c['lot3']:>10}"
              f"{bad_counts[table]:>10}{total:>11}")
    for folder, name in OPTIONAL_FILES.items():
        status = "copiat" if (src / name).exists() else "nu exista in input, sarit"
        print(f"{folder}: {status}")


if __name__ == "__main__":
    main()
