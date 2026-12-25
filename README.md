<table>
  <tr><td>Mihai Răican</td></tr>
  <tr><td>Inginerie software, anul II</td></tr>
  <tr><td>Cloud Computing</td></tr>
</table>


# Orchestrarea fluxurilor de date cu Databricks Lakeflow

Proiectul descrie un flux de date complet, de la fișiere CSV într-un bucket AWS S3 până la un dashboard, construit cu cele trei componente Lakeflow:

- **Lakeflow Connect**: ingestie incrementală din S3 cu Auto Loader (`STREAM read_files`), printr-un external location din Unity Catalog cu file events.
- **Lakeflow Spark Declarative Pipelines**: arhitectură medallion (Bronze → Silver → Gold), 16 reguli de calitate (expectations) și deduplicare cu AUTO CDC.
- **Lakeflow Jobs**: job pornit automat la sosirea fișierelor, cu un task de validare, retry și notificare pe email.

Setul de date: [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (Kaggle), aproximativ 100.000 de comenzi din 2016–2018.

Mediu folosit: Databricks Free Edition (doar compute serverless) și un cont AWS, regiunea `eu-central-1`.

## Structura

```
├── scripts/
│   └── split_batches.py            # împarte CSV-urile Olist în loturi incrementale + lotul cu date stricate
├── pipeline/transformations/
│   ├── 01_bronze.sql               # ingestie din S3 (streaming tables + materialized views)
│   ├── 02_silver.sql               # tipizare, expectations, deduplicare AUTO CDC, join produse
│   └── 03_gold.sql                 # agregări pentru raportare
├── jobs/
│   └── validate_and_audit.py       # notebook Databricks: verificări de consistență + tabelul run_audit
└── images/                         # capturi de ecran folosite în acest README
```

Folderele `csv/` (fișierele originale) și `data/` (loturile generate) nu fac parte din livrabil. Se recreează după pașii de mai jos.

## Arhitectura

![Arhitectura proiectului](images/architecture.png)

Toate tabelele sunt înregistrate în Unity Catalog, în catalogul `olist_project`, cu schemele `bronze`, `silver` și `gold`.

| Strat | Tabele | Tip |
|---|---|---|
| Bronze | `orders`, `order_items`, `payments`, `customers` | streaming tables (doar fișiere noi) |
| | `products`, `category_translation` | materialized views (date de referință) |
| Silver | `orders_validated`, `order_items`, `payments`, `customers` | streaming tables cu expectations |
| | `orders` | streaming table alimentat de AUTO CDC (SCD tip 1, cheie `order_id`) |
| | `products` | materialized view (categorie tradusă în engleză) |
| Gold | `sales_monthly`, `revenue_by_category`, `delivery_by_state`, `payment_mix` | materialized views |
| Audit | `run_audit` | tabel Delta scris de notebook-ul de validare |

## Pași de reproducere

### 1. Datele

1. Descarcă setul Olist de pe Kaggle și copiază în `csv/` aceste fișiere:
   `olist_orders_dataset.csv`, `olist_order_items_dataset.csv`, `olist_order_payments_dataset.csv`, `olist_customers_dataset.csv`, `olist_products_dataset.csv`, `product_category_name_translation.csv`.
2. Generează loturile (Python 3, fără biblioteci externe):
   ```
   python scripts/split_batches.py --input ./csv --output ./data
   ```
   Rezultat așteptat:
   ```
   tabel               lot1      lot2      lot3  lot4_bad  total_1-3
   orders             45430     28147     25864         6      99441
   order_items        51234     32072     29344         4     112650
   payments           47871     29236     26779         3     103886
   customers          45430     28147     25864         3      99441
   ```

| Lot | Conținut | Rol |
|---|---|---|
| `lot1` | comenzi până la 31.12.2017 | rularea inițială |
| `lot2` | ianuarie–aprilie 2018 | prima rulare incrementală |
| `lot3` | mai 2018 – final | a doua rulare incrementală (pornită de trigger) |
| `lot4_bad` | rânduri stricate intenționat + câte un rând valid + o comandă duplicată | testul regulilor de calitate |

Produsele, plățile și clienții urmează lotul comenzii lor, ca join-urile să funcționeze în fiecare lot.

### 2. AWS S3 și Unity Catalog

1. Creează un bucket S3 și un rol IAM care să poată fi preluat de Databricks (trust policy cu external ID-ul afișat de Databricks la crearea storage credential-ului).
2. Atașează rolului o politică de acces la bucket (`s3:GetObject`, `PutObject`, `DeleteObject`, `ListBucket`, `GetBucketLocation` și operațiile multipart) și politica pentru file events din [documentația Databricks](https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-storage/manage-external-locations) (`s3:GetBucketNotification`, `s3:PutBucketNotification`, SNS și SQS pe resursele `csms-*`).
3. În Databricks: **Catalog → External locations → Create**, cu URL-ul bucket-ului și storage credential-ul pentru rol. Toate testele din **Test connection** trebuie să treacă. Modificările IAM se pot propaga cu întârziere, deci reia testul după câteva minute dacă pică.
4. Creează catalogul și schemele (SQL Editor):
   ```sql
   CREATE CATALOG IF NOT EXISTS olist_project;
   CREATE SCHEMA IF NOT EXISTS olist_project.bronze;
   CREATE SCHEMA IF NOT EXISTS olist_project.silver;
   CREATE SCHEMA IF NOT EXISTS olist_project.gold;
   ```
5. Încarcă în S3 lotul 1 și datele de referință, păstrând structura:
   ```
   olist/orders/orders_lot1.csv
   olist/order_items/order_items_lot1.csv
   olist/payments/payments_lot1.csv
   olist/customers/customers_lot1.csv
   olist/products/olist_products_dataset.csv
   olist/category_translation/product_category_name_translation.csv
   ```

<table>
  <tr>
    <td><img src="images/aws-s3-bucket.png" alt="Folderele din bucket, în consola AWS S3"></td>
    <td><img src="images/s3-external-location-databricks.png" alt="Aceleași foldere, văzute din Databricks"></td>
  </tr>
  <tr>
    <td align="center">Bucket-ul în consola AWS S3</td>
    <td align="center">Același bucket, văzut din Databricks (External location → Browse)</td>
  </tr>
</table>

**Atenție:** calea bucket-ului e scrisă direct în `pipeline/transformations/01_bronze.sql` (`s3://databricks-unity-catalog-668226798115-eu-central-1-an/olist/...`). Dacă folosești alt bucket, înlocuiește-o.

### 3. Pipeline-ul

1. **Jobs & Pipelines → Create → ETL pipeline**, numele `olist_pipeline`, catalogul implicit `olist_project`, schema implicită `bronze`.
2. Adaugă în folderul `transformations` cele 3 fișiere din `pipeline/transformations/`. Șterge fișierele exemplu create automat.
3. **Run pipeline** (fără Full refresh). Ordinea rulării e dedusă automat din dependențe.

![Graful pipeline-ului după prima rulare (lotul 1)](images/pipeline-graph.png)

### 4. Job-ul

1. Importă `jobs/validate_and_audit.py` în Workspace (**Import → File**). E recunoscut ca notebook.
2. **Jobs & Pipelines → Create → Job**, numele `olist_job`:

| Task | Tip | Setări |
|---|---|---|
| `run_pipeline` | Pipeline | `olist_pipeline`, fără full refresh |
| `validate_and_audit` | Notebook, Serverless | depinde de `run_pipeline` (All succeeded), parametrul `force_fail = false`, retry 1×, 1 minut între încercări |

3. Notificare pe email la eșec.
4. Trigger **File arrival** pe `s3://<bucket>/olist/`, cu **Wait after last change** = 60 de secunde.

![Job-ul cu cele două taskuri și trigger-ul file arrival](images/job-graph.png)

### 5. Rularea demonstrației

| Pas | Acțiune | Rezultat așteptat |
|---|---|---|
| 1 | Rulare manuală pe lotul 1 | Bronze și Silver: 45.430 comenzi, Gold: Full recompute |
| 2 | Încarcă `*_lot2.csv`, rulează | Bronze citește doar 28.147 comenzi noi, Gold: Incremental |
| 3 | Încarcă `*_lot3.csv` | Job-ul pornește singur (Launched: By file arrival), 99.441 comenzi |
| 4 | Încarcă `*_lot4_bad.csv` | +6 comenzi în Bronze, +1 în Silver, 11 rânduri respinse, 1 duplicat eliminat |
| 5 | Run now with different parameters: `force_fail = true` | Prima încercare a task-ului 2 eșuează, reîncercarea reușește |

Verificare:
```sql
SELECT * FROM olist_project.gold.run_audit ORDER BY audit_ts;
```

**Rularea inițială vs. incrementală.** La lotul 1, Bronze citește 45K comenzi, iar tabelele Gold sunt calculate de la zero (*Full recompute*). La lotul 2, Bronze citește doar cele 28K comenzi noi, iar Gold e actualizat *Incremental*. Streaming tables apar cu *N/A*, pentru că sunt incrementale prin construcție.

<table>
  <tr>
    <td><img src="images/pipeline-lot1.png" alt="Pipeline-ul la lotul 1"></td>
    <td><img src="images/pipeline-lot2.png" alt="Pipeline-ul la lotul 2"></td>
  </tr>
  <tr>
    <td align="center">Lotul 1 (rularea inițială)</td>
    <td align="center">Lotul 2 (rularea incrementală)</td>
  </tr>
</table>

**Istoricul rulărilor job-ului.** O rulare manuală de test, loturile 3 și 4 pornite automat (*By file arrival*) și demo-ul de retry (`force_fail: true`).

![Lista rulărilor job-ului](images/job-runs.png)

## Rezultate

Dashboard AI/BI construit pe tabelele Gold și pe `gold.run_audit`. Graficul de venit lunar afișează doar lunile complete (ianuarie 2017 – august 2018).

<table>
  <tr>
    <td width="50%"><img src="images/dashboard-kpi.png" alt="KPI-uri și venitul lunar"></td>
    <td width="50%"><img src="images/dashboard-top-10-categorii.png" alt="Top 10 categorii după venit"></td>
  </tr>
  <tr>
    <td width="50%"><img src="images/dashboard-durata-medie-zile.png" alt="Durata medie a livrării, pe stat"></td>
    <td width="50%"><img src="images/dashboard-metoda-de-plata.png" alt="Metode de plată"></td>
  </tr>
</table>

- **99.442** comenzi procesate (cele 99.441 din Olist + comanda validă din lotul 4), **11** rânduri respinse de reguli, **1** duplicat eliminat.
- Categoria cu cel mai mare venit: `health_beauty`.
- Livrarea durează în medie ~9 zile în São Paulo și ~30 de zile în Roraima.
- Plăți: card de credit 73,9%, boleto 19,0%, voucher 5,6%.

## Regulile de calitate (Silver)

| Tabel | Regulă | Acțiune |
|---|---|---|
| `orders_validated` | `order_id`, `customer_id` nenule; status din lista Olist; dată de cumpărare validă; livrarea nu e înainte de cumpărare | DROP ROW |
| `order_items` | `order_id`, `product_id` nenule; `price > 0`; `freight_value >= 0` | DROP ROW |
| `payments` | `order_id` nenul; `payment_value >= 0`; tip de plată cunoscut | DROP ROW |
| | `payment_type <> 'not_defined'` | avertisment (rândul rămâne) |
| `customers` | `customer_id` nenul; stat din cele 27 de coduri braziliene | DROP ROW |
| `products` | `product_id` nenul | DROP ROW |

Pragurile sunt calibrate pe datele reale: Olist are 383 de transporturi gratuite, 9 plăți de 0 BRL și 3 plăți `not_defined`. Loturile 1–3 trec deci fără niciun rând respins.

## Verificările din `validate_and_audit`

1. Fiecare `order_id` apare o singură dată în `silver.orders`.
2. Silver nu are mai multe comenzi decât Bronze.
3. Nu există chei nule în tabelele Silver.
4. Suma comenzilor din `gold.sales_monthly` e egală cu numărul comenzilor valide din Silver.

Dacă o verificare pică, task-ul eșuează (se activează retry-ul și emailul). Linia de audit e scrisă înainte de verificarea finală, deci rămâne și în cazul unui eșec.

## Limitări cunoscute

- Pe Free Edition: un singur pipeline activ, doar serverless, cotă zilnică de compute, fără conectori Lakeflow Connect pentru baze de date cu CDC.
- Ingestia folosește Auto Loader, nu un conector managed configurat din interfață.
- Volumul mic (câteva zeci de MB) nu arată câștigul de timp al procesării incrementale.
- AUTO CDC e folosit ca SCD tip 1 (fără istoric).
- Calea S3 e scrisă direct în cod. Într-un proiect real ar fi un parametru al pipeline-ului.
