# Meridian Commerce Analytics — warehouse repair

Finance and regional sales are reading the Meridian Commerce warehouse through `/usr/local/bin/sem_engine.py`. Three things are wrong in the files under `/app`, and all three have to be fixed together.

- Scorecards that show order revenue and shipping cost on the same customer or rep are much larger than the sum of the underlying orders and shipments.
- An APAC rep can see orders written by an NA rep. Those two reps both cover territory `T-GLOBAL`. Sharing a territory must not grant access.
- `Fact_Orders` and `Fact_Shipments` contain repeated primary keys, and some `Dim_Product` versions overlap. `/app/pipelines/run_etl.py` appends the file `/app/raw_events/incremental_batch.parquet` again every time it runs, and it opens a new product version without closing the previous one.

The delivered warehouse must already contain that batch, must still contain every distinct historical key, and must stay unchanged if the same batch is applied again.

## Loader contract

`/app/pipelines/run_etl.py` accepts optional `--db` (default `/app/warehouse.duckdb`) and `--input` (default `/app/raw_events/incremental_batch.parquet`). Both of these must work and exit 0:

```bash
python3 /app/pipelines/run_etl.py
python3 /app/pipelines/run_etl.py --db /app/warehouse.duckdb --input /app/raw_events/incremental_batch.parquet
```

The parquet has one row per event. `record_type` is `order`, `shipment`, or `product_update`. Apply each event idempotently:

- `order` rows are keyed by `order_id`. A repeated key replaces `customer_id`, `product_id`, `rep_id`, `order_date`, `revenue`, and `quantity`. A new key is inserted.
- `shipment` rows are keyed by `shipment_id`. A repeated key replaces `order_id`, `customer_id`, `product_id`, `ship_date`, and `shipping_cost`. A new key is inserted.
- `product_update` rows are keyed by (`product_id`, `effective_from`). A repeated version keeps its existing `product_sk` and replaces `product_name`, `tier`, and `unit_price`. A new `effective_from` inserts a new row. Allocate `product_sk` as `max(product_sk) + row_number()` ordered by `product_id`, `effective_from`, and only for versions that do not already exist.
- After product changes, each product's versions ordered by `effective_from` must form a half-open chain: `effective_to` of each version is the next version's `effective_from`, and the latest version has `effective_to` NULL.

Rows already stored under a duplicated key are exact clones. Keep one copy (the lowest `rowid` for facts, the lowest `product_sk` for a repeated product version) and do not drop any distinct `order_id`, `shipment_id`, customer, rep, territory, or product version.

## Physical tables

These tables must stay physical base tables, not views, with these columns:

| Table | Columns | Key |
| --- | --- | --- |
| `Fact_Orders` | `order_id`, `customer_id`, `product_id`, `rep_id`, `order_date`, `revenue`, `quantity` | `order_id` |
| `Fact_Shipments` | `shipment_id`, `order_id`, `customer_id`, `product_id`, `ship_date`, `shipping_cost` | `shipment_id` |
| `Dim_Customer` | `customer_id`, `customer_name`, `region` | `customer_id` |
| `Dim_Product` | `product_sk`, `product_id`, `product_name`, `tier`, `unit_price`, `effective_from`, `effective_to` | `product_sk` |
| `Dim_Rep` | `rep_id`, `rep_name`, `region` | `rep_id` |
| `Bridge_Rep_Territory` | `bridge_id`, `rep_id`, `territory_code` | `bridge_id` |

Keys are non-null and unique. Product versions for one `product_id` do not overlap.

## Semantic model

`/usr/local/bin/sem_engine.py` reads `/app/semantic.yaml`. The supported file shape, including `grain_isolation` and bridge filter direction, is in `/app/docs/semantic_schema.md`.

Measures and the expressions they must use:

| Measure | Base table | Expression |
| --- | --- | --- |
| `total_order_revenue` | `Fact_Orders` | `SUM(revenue)` |
| `total_shipping_cost` | `Fact_Shipments` | `SUM(shipping_cost)` |
| `order_count` | `Fact_Orders` | `COUNT(order_id)` |
| `avg_shipping_ratio` | `Fact_Shipments` | `AVG(shipping_cost)` |

When a question asks for measures from both fact tables at once, the totals have to equal the totals of each fact on its own. Do not pre-aggregate by deleting rows.

Access policy for the five roles:

- `NA_Manager`: customers whose `region` is `NA`, and the orders and shipments for those customers.
- `EMEA_Manager`: customers whose `region` is `EMEA`, and their orders and shipments.
- `APAC_Rep`: orders and shipments owned by reps whose `region` is `APAC`. A shared territory must not pull in reps from another region.
- `Finance_Audit`: every customer, including customers with a null region.
- `Restricted_Contractor`: only customer `CUST-0001`.

A product version is the one active on the fact date: `fact_date >= effective_from` and (`effective_to` is null or `fact_date < effective_to`). Shipments reach a rep through `Fact_Shipments.order_id = Fact_Orders.order_id`.

You can run the engine while you work:

```bash
python3 /usr/local/bin/sem_engine.py \
  --db /app/warehouse.duckdb \
  --semantic /app/semantic.yaml \
  --role Finance_Audit \
  --query-json '{"measures":["total_order_revenue","total_shipping_cost"],"dimensions":["Dim_Customer.region"],"filters":[]}' \
  --strict-sandbox
```
