# Meridian semantic model

`/usr/local/bin/sem_engine.py` reads a YAML file and a DuckDB file. Unknown keys are rejected. Expressions are parsed as DuckDB SQL. In `--strict-sandbox` the process turns off external file access and rejects `read_*`, `glob`, `getenv`, `current_setting`, multi-statement strings, and `CASE` measures that embed text or date literals.

## Top-level keys

`model`, `tables`, `relationships`, `measures`, `rls_rules`.

### model

- `name`: model name.
- `grain_isolation`: `split_aggregate` or `joined`.

Use `split_aggregate` whenever a question can request measures from more than one fact table. The engine then aggregates each fact on the requested dimensions and matches those aggregates on the dimension values.

`joined` (or omitting the setting) queries the facts in one statement and joins `Fact_Shipments` to `Fact_Orders` on `customer_id`. Orders are repeated once per shipment of the same customer, so `SUM(revenue)` and `SUM(shipping_cost)` are both inflated.

### tables

Each item has `name`, `role` (`fact`, `dim`, or `bridge`), and `primary_key` (a list of column names).

### relationships

Each item has `name`, `from_table`, `from_col`, `to_table`, `to_col`, `cardinality` (`many_to_one`, `one_to_many`, `one_to_one`, `many_to_many`), and `cross_filter_direction` (`single` or `both`).

`single` carries a filter from the one side to the many side only. `both` also carries it back.

On `rep_territory` (`Dim_Rep.rep_id` to `Bridge_Rep_Territory.rep_id`, cardinality `one_to_many`):

- `single`: a rep-region filter stays on those reps.
- `both`: the filter expands across `territory_code`. Every rep who covers a territory touched by the original reps becomes visible, including reps in another region who share `T-GLOBAL`.

Other relationships used by this warehouse:

- `Fact_Orders.customer_id` to `Dim_Customer.customer_id` (`many_to_one`, `single`)
- `Fact_Orders.product_id` to `Dim_Product.product_id` (`many_to_one`, `single`)
- `Fact_Orders.rep_id` to `Dim_Rep.rep_id` (`many_to_one`, `single`)
- `Fact_Shipments.customer_id` to `Dim_Customer.customer_id` (`many_to_one`, `single`)
- `Fact_Shipments.product_id` to `Dim_Product.product_id` (`many_to_one`, `single`)
- `Fact_Shipments.order_id` to `Fact_Orders.order_id` (`many_to_one`, `single`)

### measures

Each item has `name`, `base_table`, and `expression`. The expression is an aggregate over columns of the base table, for example `SUM(revenue)`.

### rls_rules

Each item has `role`, `table`, and `filter_sql`. `filter_sql` is a single boolean SQL expression using columns of that table, such as `region = 'NA'` or `customer_id = 'CUST-0001'`. The engine pushes that predicate along the relationship directions above, then applies it to the facts.

## Query JSON

```json
{
  "measures": ["total_order_revenue", "total_shipping_cost"],
  "dimensions": ["Dim_Customer.region"],
  "filters": [{"column": "Dim_Customer.region", "op": "=", "value": "NA"}],
  "as_of": "2024-07-01"
}
```

- `dimensions` use `Table.column`.
- `filters[].op` is one of `=`, `!=`, `<>`, `>`, `<`, `>=`, `<=`, `is_null`, `is_not_null`, `in`.
- `as_of` (`YYYY-MM-DD`) selects the `Dim_Product` version active on that date. When it is omitted, the engine uses `order_date` or `ship_date`.
- A product version matches when the point in time is `>= effective_from` and (`effective_to` is null or the point in time is `< effective_to`).

## Command

```bash
python3 /usr/local/bin/sem_engine.py \
  --db /app/warehouse.duckdb \
  --semantic /app/semantic.yaml \
  --role Finance_Audit \
  --query-json '<JSON>' \
  --strict-sandbox
```

The process prints a JSON object with `dimensions`, `measures`, and `rows`.
