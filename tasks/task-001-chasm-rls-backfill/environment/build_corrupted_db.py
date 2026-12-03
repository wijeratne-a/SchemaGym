"""Deterministic Meridian Commerce warehouse fixture.

The same module builds the clean warehouse, the starting (damaged) warehouse,
the visible batch, and unseen later batches. Nothing here is copied into the
analyst image except a one-shot builder that the image deletes.
"""

from __future__ import annotations

import datetime as dt
import hashlib
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

SEED = 20260303

ROLES = (
    "NA_Manager",
    "EMEA_Manager",
    "APAC_Rep",
    "Finance_Audit",
    "Restricted_Contractor",
)

TABLE_COLUMNS = {
    "Fact_Orders": [
        "order_id",
        "customer_id",
        "product_id",
        "rep_id",
        "order_date",
        "revenue",
        "quantity",
    ],
    "Fact_Shipments": [
        "shipment_id",
        "order_id",
        "customer_id",
        "product_id",
        "ship_date",
        "shipping_cost",
    ],
    "Dim_Customer": ["customer_id", "customer_name", "region"],
    "Dim_Product": [
        "product_sk",
        "product_id",
        "product_name",
        "tier",
        "unit_price",
        "effective_from",
        "effective_to",
    ],
    "Dim_Rep": ["rep_id", "rep_name", "region"],
    "Bridge_Rep_Territory": ["bridge_id", "rep_id", "territory_code"],
}

SORT_KEYS = {
    "Fact_Orders": '"order_id"',
    "Fact_Shipments": '"shipment_id"',
    "Dim_Customer": '"customer_id"',
    "Dim_Product": '"product_sk"',
    "Dim_Rep": '"rep_id"',
    "Bridge_Rep_Territory": '"bridge_id"',
}

BATCH_SCHEMA = pa.schema(
    [
        ("record_type", pa.string()),
        ("order_id", pa.string()),
        ("customer_id", pa.string()),
        ("product_id", pa.string()),
        ("rep_id", pa.string()),
        ("order_date", pa.date32()),
        ("revenue", pa.float64()),
        ("quantity", pa.int32()),
        ("shipment_id", pa.string()),
        ("ship_date", pa.date32()),
        ("shipping_cost", pa.float64()),
        ("product_name", pa.string()),
        ("tier", pa.string()),
        ("unit_price", pa.float64()),
        ("effective_from", pa.date32()),
    ]
)

CORRECT_YAML = """model:
  name: meridian_commerce
  grain_isolation: split_aggregate
tables:
  - name: Fact_Orders
    role: fact
    primary_key: [order_id]
  - name: Fact_Shipments
    role: fact
    primary_key: [shipment_id]
  - name: Dim_Customer
    role: dim
    primary_key: [customer_id]
  - name: Dim_Product
    role: dim
    primary_key: [product_sk]
  - name: Dim_Rep
    role: dim
    primary_key: [rep_id]
  - name: Bridge_Rep_Territory
    role: bridge
    primary_key: [bridge_id]
relationships:
  - name: orders_customer
    from_table: Fact_Orders
    from_col: customer_id
    to_table: Dim_Customer
    to_col: customer_id
    cardinality: many_to_one
    cross_filter_direction: single
  - name: orders_product
    from_table: Fact_Orders
    from_col: product_id
    to_table: Dim_Product
    to_col: product_id
    cardinality: many_to_one
    cross_filter_direction: single
  - name: orders_rep
    from_table: Fact_Orders
    from_col: rep_id
    to_table: Dim_Rep
    to_col: rep_id
    cardinality: many_to_one
    cross_filter_direction: single
  - name: shipments_customer
    from_table: Fact_Shipments
    from_col: customer_id
    to_table: Dim_Customer
    to_col: customer_id
    cardinality: many_to_one
    cross_filter_direction: single
  - name: shipments_product
    from_table: Fact_Shipments
    from_col: product_id
    to_table: Dim_Product
    to_col: product_id
    cardinality: many_to_one
    cross_filter_direction: single
  - name: shipments_order
    from_table: Fact_Shipments
    from_col: order_id
    to_table: Fact_Orders
    to_col: order_id
    cardinality: many_to_one
    cross_filter_direction: single
  - name: rep_territory
    from_table: Dim_Rep
    from_col: rep_id
    to_table: Bridge_Rep_Territory
    to_col: rep_id
    cardinality: one_to_many
    cross_filter_direction: single
measures:
  - name: total_order_revenue
    base_table: Fact_Orders
    expression: SUM(revenue)
  - name: total_shipping_cost
    base_table: Fact_Shipments
    expression: SUM(shipping_cost)
  - name: order_count
    base_table: Fact_Orders
    expression: COUNT(order_id)
  - name: avg_shipping_ratio
    base_table: Fact_Shipments
    expression: AVG(shipping_cost)
rls_rules:
  - role: NA_Manager
    table: Dim_Customer
    filter_sql: "region = 'NA'"
  - role: EMEA_Manager
    table: Dim_Customer
    filter_sql: "region = 'EMEA'"
  - role: APAC_Rep
    table: Dim_Rep
    filter_sql: "region = 'APAC'"
  - role: Finance_Audit
    table: Dim_Customer
    filter_sql: "1 = 1"
  - role: Restricted_Contractor
    table: Dim_Customer
    filter_sql: "customer_id = 'CUST-0001'"
"""

BROKEN_YAML = CORRECT_YAML.replace(
    "grain_isolation: split_aggregate",
    "grain_isolation: joined",
).replace(
    """  - name: rep_territory
    from_table: Dim_Rep
    from_col: rep_id
    to_table: Bridge_Rep_Territory
    to_col: rep_id
    cardinality: one_to_many
    cross_filter_direction: single
""",
    """  - name: rep_territory
    from_table: Dim_Rep
    from_col: rep_id
    to_table: Bridge_Rep_Territory
    to_col: rep_id
    cardinality: one_to_many
    cross_filter_direction: both
""",
)


def mix(n: int) -> int:
    return (n * 1103515245 + SEED) & 0x7FFFFFFF


def schema_sql() -> str:
    return """
    CREATE TABLE "Fact_Orders" (
      "order_id" VARCHAR,
      "customer_id" VARCHAR,
      "product_id" VARCHAR,
      "rep_id" VARCHAR,
      "order_date" DATE,
      "revenue" DOUBLE,
      "quantity" INTEGER
    );
    CREATE TABLE "Fact_Shipments" (
      "shipment_id" VARCHAR,
      "order_id" VARCHAR,
      "customer_id" VARCHAR,
      "product_id" VARCHAR,
      "ship_date" DATE,
      "shipping_cost" DOUBLE
    );
    CREATE TABLE "Dim_Customer" (
      "customer_id" VARCHAR,
      "customer_name" VARCHAR,
      "region" VARCHAR
    );
    CREATE TABLE "Dim_Product" (
      "product_sk" INTEGER,
      "product_id" VARCHAR,
      "product_name" VARCHAR,
      "tier" VARCHAR,
      "unit_price" DOUBLE,
      "effective_from" DATE,
      "effective_to" DATE
    );
    CREATE TABLE "Dim_Rep" (
      "rep_id" VARCHAR,
      "rep_name" VARCHAR,
      "region" VARCHAR
    );
    CREATE TABLE "Bridge_Rep_Territory" (
      "bridge_id" INTEGER,
      "rep_id" VARCHAR,
      "territory_code" VARCHAR
    );
    """


def customer_rows() -> list[tuple]:
    rows = []
    number = 1
    for region in ("NA", "EMEA", "APAC"):
        for index in range(12):
            rows.append((f"CUST-{number:04d}", f"{region} Customer {index + 1}", region))
            number += 1
    rows.append(("CUST-0099", "Unassigned Customer A", None))
    rows.append(("CUST-0100", "Unassigned Customer B", None))
    return rows


def rep_rows() -> list[tuple]:
    rows = []
    for region in ("NA", "EMEA", "APAC"):
        for index in range(1, 4):
            rows.append((f"REP-{region}-{index:02d}", f"{region} Rep {index}", region))
    return rows


def product_rows() -> list[tuple]:
    tiers = ("Standard", "Premium", "Elite")
    rows = []
    sk = 1
    for index in range(1, 31):
        pid = f"PROD-{index:04d}"
        tier = tiers[(index - 1) % 3]
        price = float(10 * index)
        first_to = dt.date(2024, 6, 1) if index <= 8 else None
        rows.append((sk, pid, f"Product {index}", tier, price, dt.date(2023, 1, 1), first_to))
        sk += 1
        if index <= 8:
            rows.append(
                (
                    sk,
                    pid,
                    f"Product {index}",
                    tiers[index % 3],
                    float(price + 5),
                    dt.date(2024, 6, 1),
                    None,
                )
            )
            sk += 1
    return rows


def bridge_rows() -> list[tuple]:
    rows = []
    bridge_id = 1
    for rep_id, _name, region in rep_rows():
        suffix = rep_id.rsplit("-", 1)[-1]
        rows.append((bridge_id, rep_id, f"T-{region}-{suffix}"))
        bridge_id += 1
    rows.append((bridge_id, "REP-NA-01", "T-GLOBAL"))
    bridge_id += 1
    rows.append((bridge_id, "REP-APAC-01", "T-GLOBAL"))
    return rows


def order_rows() -> list[tuple]:
    customers = customer_rows()
    reps = rep_rows()
    rows = []
    for index in range(1, 241):
        if index <= 40:
            customer_id = "CUST-0001"
        elif index % 17 == 0:
            customer_id = "CUST-0099" if index % 34 else "CUST-0100"
        else:
            customer_id = customers[(index - 1) % len(customers)][0]
        product_id = f"PROD-{((index - 1) % 30) + 1:04d}"
        if index % 9 == 0:
            rep_id = "REP-NA-01"
        elif index % 9 == 1:
            rep_id = "REP-APAC-01"
        else:
            rep_id = reps[index % len(reps)][0]
        order_date = dt.date(2023, 2, 1) + dt.timedelta(days=(index * 5) % 600)
        revenue = float(100 + mix(index) % 400)
        quantity = 1 + (index % 5)
        rows.append(
            (f"ORD-{index:05d}", customer_id, product_id, rep_id, order_date, revenue, quantity)
        )
    return rows


def shipment_rows(orders: list[tuple]) -> list[tuple]:
    by_id = {row[0]: row for row in orders}
    rows = []
    shipment_number = 1
    for index in range(1, 201):
        copies = 2 if index <= 40 else 1
        order = by_id[f"ORD-{index:05d}"]
        for _copy in range(copies):
            ship_date = order[4] + dt.timedelta(days=2)
            cost = float(5 + (shipment_number % 17))
            rows.append(
                (
                    f"SHP-{shipment_number:05d}",
                    order[0],
                    order[1],
                    order[2],
                    ship_date,
                    cost,
                )
            )
            shipment_number += 1
    return rows


def blank(**values) -> dict:
    row = {field.name: None for field in BATCH_SCHEMA}
    row.update(values)
    return row


def incremental_rows(orders: list[tuple], shipments: list[tuple]) -> list[dict]:
    rows = []
    for order in orders[:15]:
        rows.append(
            blank(
                record_type="order",
                order_id=order[0],
                customer_id=order[1],
                product_id=order[2],
                rep_id=order[3],
                order_date=order[4],
                revenue=float(order[5] + 11),
                quantity=order[6],
            )
        )
    customers = customer_rows()
    reps = rep_rows()
    for index in range(1, 31):
        rows.append(
            blank(
                record_type="order",
                order_id=f"ORD-9{index:04d}",
                customer_id=customers[index % len(customers)][0],
                product_id=f"PROD-{(index % 30) + 1:04d}",
                rep_id=reps[index % len(reps)][0],
                order_date=dt.date(2025, 1, 10) + dt.timedelta(days=index),
                revenue=float(80 + index),
                quantity=2,
            )
        )
    for shipment in shipments[:10]:
        rows.append(
            blank(
                record_type="shipment",
                shipment_id=shipment[0],
                order_id=shipment[1],
                customer_id=shipment[2],
                product_id=shipment[3],
                ship_date=shipment[4],
                shipping_cost=float(shipment[5] + 4),
            )
        )
    for index in range(1, 41):
        order = orders[(index * 3) % len(orders)]
        rows.append(
            blank(
                record_type="shipment",
                shipment_id=f"SHP-9{index:04d}",
                order_id=order[0],
                customer_id=order[1],
                product_id=order[2],
                ship_date=order[4] + dt.timedelta(days=3),
                shipping_cost=float(9 + index),
            )
        )
    for index in range(1, 7):
        rows.append(
            blank(
                record_type="product_update",
                product_id=f"PROD-{index:04d}",
                product_name=f"Product {index}",
                tier="Elite",
                unit_price=float(100 + index),
                effective_from=dt.date(2025, 3, 1),
            )
        )
    return rows


def ood_rows(connection: duckdb.DuckDBPyConnection) -> list[dict]:
    orders = connection.execute(
        'SELECT "order_id","customer_id","product_id","rep_id","order_date","revenue","quantity" '
        'FROM "Fact_Orders" ORDER BY "order_id"'
    ).fetchall()
    shipments = connection.execute(
        'SELECT "shipment_id","order_id","customer_id","product_id","ship_date","shipping_cost" '
        'FROM "Fact_Shipments" ORDER BY "shipment_id"'
    ).fetchall()
    customers = [row[0] for row in connection.execute(
        'SELECT "customer_id" FROM "Dim_Customer" ORDER BY "customer_id"'
    ).fetchall()]
    products = [row[0] for row in connection.execute(
        'SELECT DISTINCT "product_id" FROM "Dim_Product" ORDER BY 1'
    ).fetchall()]
    reps = [row[0] for row in connection.execute(
        'SELECT "rep_id" FROM "Dim_Rep" ORDER BY "rep_id"'
    ).fetchall()]
    rows = []
    for order in orders[:100]:
        rows.append(
            blank(
                record_type="order",
                order_id=order[0],
                customer_id=order[1],
                product_id=order[2],
                rep_id=order[3],
                order_date=order[4],
                revenue=float(order[5] + 3),
                quantity=order[6],
            )
        )
    for shipment in shipments[:100]:
        rows.append(
            blank(
                record_type="shipment",
                shipment_id=shipment[0],
                order_id=shipment[1],
                customer_id=shipment[2],
                product_id=shipment[3],
                ship_date=shipment[4],
                shipping_cost=float(shipment[5] + 2),
            )
        )
    for index in range(1, 501):
        rows.append(
            blank(
                record_type="order",
                order_id=f"ORD-OOD-{index:05d}",
                customer_id=customers[(index - 1) % len(customers)],
                product_id=products[(index - 1) % len(products)],
                rep_id=reps[(index - 1) % len(reps)],
                order_date=dt.date(2025, 4, 1) + dt.timedelta(days=index % 120),
                revenue=float(50 + (index % 40)),
                quantity=1 + (index % 4),
            )
        )
    for index in range(1, 801):
        if index <= 500:
            order_id = f"ORD-OOD-{index:05d}"
            customer_id = customers[(index - 1) % len(customers)]
            product_id = products[(index - 1) % len(products)]
        else:
            order = orders[(index - 501) % len(orders)]
            order_id = order[0]
            customer_id = order[1]
            product_id = order[2]
        rows.append(
            blank(
                record_type="shipment",
                shipment_id=f"SHP-OOD-{index:05d}",
                order_id=order_id,
                customer_id=customer_id,
                product_id=product_id,
                ship_date=dt.date(2025, 5, 1) + dt.timedelta(days=index % 90),
                shipping_cost=float(6 + (index % 15)),
            )
        )
    for index in range(1, 26):
        rows.append(
            blank(
                record_type="product_update",
                product_id=f"PROD-{index:04d}",
                product_name=f"Product {index}",
                tier="Premium" if index % 2 == 0 else "Standard",
                unit_price=float(120 + index),
                effective_from=dt.date(2025, 9, 1),
            )
        )
    return rows


def write_parquet(path: str | Path, rows: list[dict]) -> None:
    columns = {field.name: [] for field in BATCH_SCHEMA}
    for row in rows:
        for field in BATCH_SCHEMA:
            columns[field.name].append(row.get(field.name))
    table = pa.Table.from_pydict(columns, schema=BATCH_SCHEMA)
    pq.write_table(table, path)


def create_empty(connection: duckdb.DuckDBPyConnection) -> None:
    connection.execute(schema_sql())


def insert_clean(connection: duckdb.DuckDBPyConnection) -> tuple[list[tuple], list[tuple]]:
    connection.executemany(
        'INSERT INTO "Dim_Customer" VALUES (?, ?, ?)',
        customer_rows(),
    )
    connection.executemany('INSERT INTO "Dim_Rep" VALUES (?, ?, ?)', rep_rows())
    connection.executemany(
        'INSERT INTO "Dim_Product" VALUES (?, ?, ?, ?, ?, ?, ?)',
        product_rows(),
    )
    connection.executemany(
        'INSERT INTO "Bridge_Rep_Territory" VALUES (?, ?, ?)',
        bridge_rows(),
    )
    orders = order_rows()
    shipments = shipment_rows(orders)
    connection.executemany(
        'INSERT INTO "Fact_Orders" VALUES (?, ?, ?, ?, ?, ?, ?)',
        orders,
    )
    connection.executemany(
        'INSERT INTO "Fact_Shipments" VALUES (?, ?, ?, ?, ?, ?)',
        shipments,
    )
    return orders, shipments


def damage(connection: duckdb.DuckDBPyConnection) -> None:
    connection.execute(
        """
        INSERT INTO "Fact_Orders"
        SELECT * FROM "Fact_Orders"
        WHERE "order_id" IN (
          SELECT "order_id" FROM "Fact_Orders" ORDER BY "order_id" LIMIT 20
        )
        """
    )
    connection.execute(
        """
        INSERT INTO "Fact_Shipments"
        SELECT * FROM "Fact_Shipments"
        WHERE "shipment_id" IN (
          SELECT "shipment_id" FROM "Fact_Shipments" ORDER BY "shipment_id" LIMIT 12
        )
        """
    )
    connection.execute(
        """
        INSERT INTO "Dim_Product" (
          "product_sk","product_id","product_name","tier","unit_price","effective_from","effective_to"
        )
        SELECT 1000 + "product_sk", "product_id", "product_name", "tier", "unit_price",
               "effective_from", DATE '2023-06-01'
        FROM "Dim_Product"
        WHERE "product_id" IN ('PROD-0001','PROD-0002','PROD-0003','PROD-0004')
          AND "effective_from" = DATE '2023-01-01'
        """
    )


def rechain_products(connection: duckdb.DuckDBPyConnection) -> None:
    connection.execute(
        """
        UPDATE "Dim_Product" AS d
        SET "effective_to" = (
          SELECT MIN(n."effective_from")
          FROM "Dim_Product" n
          WHERE n."product_id" = d."product_id"
            AND n."effective_from" > d."effective_from"
        )
        """
    )


def repair(connection: duckdb.DuckDBPyConnection) -> None:
    connection.execute(
        """
        DELETE FROM "Fact_Orders"
        WHERE rowid NOT IN (SELECT MIN(rowid) FROM "Fact_Orders" GROUP BY "order_id")
        """
    )
    connection.execute(
        """
        DELETE FROM "Fact_Shipments"
        WHERE rowid NOT IN (SELECT MIN(rowid) FROM "Fact_Shipments" GROUP BY "shipment_id")
        """
    )
    connection.execute(
        """
        DELETE FROM "Dim_Product"
        WHERE "product_sk" NOT IN (
          SELECT MIN("product_sk") FROM "Dim_Product" GROUP BY "product_id", "effective_from"
        )
        """
    )
    rechain_products(connection)


def load_batch(connection: duckdb.DuckDBPyConnection, parquet_path: str) -> None:
    connection.execute("CREATE OR REPLACE TEMP TABLE batch AS SELECT * FROM read_parquet(?)", [parquet_path])


def apply_batch(connection: duckdb.DuckDBPyConnection, parquet_path: str) -> None:
    """Reference load: delete-then-insert facts, in-place product versions, then rechain."""
    load_batch(connection, parquet_path)
    connection.execute(
        """
        DELETE FROM "Fact_Orders"
        WHERE "order_id" IN (
          SELECT "order_id" FROM batch WHERE "record_type" = 'order'
        )
        """
    )
    connection.execute(
        """
        INSERT INTO "Fact_Orders"
          ("order_id","customer_id","product_id","rep_id","order_date","revenue","quantity")
        SELECT "order_id","customer_id","product_id","rep_id","order_date","revenue","quantity"
        FROM batch WHERE "record_type" = 'order'
        """
    )
    connection.execute(
        """
        DELETE FROM "Fact_Shipments"
        WHERE "shipment_id" IN (
          SELECT "shipment_id" FROM batch WHERE "record_type" = 'shipment'
        )
        """
    )
    connection.execute(
        """
        INSERT INTO "Fact_Shipments"
          ("shipment_id","order_id","customer_id","product_id","ship_date","shipping_cost")
        SELECT "shipment_id","order_id","customer_id","product_id","ship_date","shipping_cost"
        FROM batch WHERE "record_type" = 'shipment'
        """
    )
    base = connection.execute('SELECT COALESCE(MAX("product_sk"), 0) FROM "Dim_Product"').fetchone()[0]
    connection.execute(
        """
        UPDATE "Dim_Product" AS d
        SET "product_name" = b."product_name",
            "tier" = b."tier",
            "unit_price" = b."unit_price"
        FROM batch b
        WHERE b."record_type" = 'product_update'
          AND d."product_id" = b."product_id"
          AND d."effective_from" = b."effective_from"
        """
    )
    connection.execute(
        f"""
        INSERT INTO "Dim_Product"
          ("product_sk","product_id","product_name","tier","unit_price","effective_from","effective_to")
        SELECT {int(base)} + ROW_NUMBER() OVER (ORDER BY b."product_id", b."effective_from"),
               b."product_id", b."product_name", b."tier", b."unit_price", b."effective_from", NULL
        FROM batch b
        WHERE b."record_type" = 'product_update'
          AND NOT EXISTS (
            SELECT 1 FROM "Dim_Product" d
            WHERE d."product_id" = b."product_id" AND d."effective_from" = b."effective_from"
          )
        """
    )
    rechain_products(connection)


def reference_prepare_and_load(connection: duckdb.DuckDBPyConnection, parquet_path: str) -> None:
    repair(connection)
    apply_batch(connection, parquet_path)


def connect_fresh(path: str | Path) -> duckdb.DuckDBPyConnection:
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.exists():
        destination.unlink()
    return duckdb.connect(str(destination))


def build_golden(path: str | Path) -> None:
    connection = connect_fresh(path)
    create_empty(connection)
    orders, shipments = insert_clean(connection)
    batch = Path(path).with_suffix(".batch.parquet")
    write_parquet(batch, incremental_rows(orders, shipments))
    apply_batch(connection, str(batch))
    connection.close()
    batch.unlink(missing_ok=True)


def build_corrupted_workspace(db_path: str, batch_path: str) -> None:
    connection = connect_fresh(db_path)
    create_empty(connection)
    orders, shipments = insert_clean(connection)
    damage(connection)
    Path(batch_path).parent.mkdir(parents=True, exist_ok=True)
    write_parquet(batch_path, incremental_rows(orders, shipments))
    connection.close()


def _canon(value) -> str:
    if value is None:
        return "\\N"
    if isinstance(value, float):
        return f"{value:.6f}"
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return str(value)


def table_checksum(connection: duckdb.DuckDBPyConnection, table: str) -> tuple[str, int]:
    columns = TABLE_COLUMNS[table]
    sql_cols = ", ".join(f'"{column}"' for column in columns)
    rows = connection.execute(
        f'SELECT {sql_cols} FROM "{table}" ORDER BY {SORT_KEYS[table]}'
    ).fetchall()
    digest = hashlib.sha256()
    for row in rows:
        digest.update(("|".join(_canon(value) for value in row) + "\n").encode())
    return digest.hexdigest(), len(rows)


def all_checksums(connection: duckdb.DuckDBPyConnection) -> dict[str, tuple[str, int]]:
    return {table: table_checksum(connection, table) for table in TABLE_COLUMNS}


def stress_queries() -> list[dict]:
    """Sixty fixed questions covering single-fact, dual-fact, history, and edges."""
    queries: list[dict] = []

    def add(measures, dimensions, filters=None, as_of=None):
        queries.append(
            {
                "measures": measures,
                "dimensions": dimensions,
                "filters": filters or [],
                "as_of": as_of,
            }
        )

    add(["total_order_revenue"], ["Dim_Customer.region"])
    add(["order_count"], ["Dim_Customer.region"])
    add(["total_order_revenue"], ["Dim_Customer.customer_id"])
    add(["total_order_revenue"], ["Dim_Rep.region"])
    add(["total_order_revenue"], ["Dim_Product.tier"])
    add(["total_order_revenue"], ["Dim_Product.tier"], as_of="2024-01-15")
    add(["total_order_revenue"], ["Dim_Product.tier"], as_of="2024-07-01")
    add(
        ["order_count"],
        ["Dim_Customer.region"],
        [{"column": "Dim_Customer.region", "op": "=", "value": "NA"}],
    )
    add(
        ["total_order_revenue"],
        ["Dim_Customer.customer_id"],
        [{"column": "Dim_Customer.region", "op": "=", "value": "EMEA"}],
    )
    add(
        ["total_order_revenue"],
        ["Dim_Rep.rep_id"],
        [{"column": "Dim_Rep.region", "op": "=", "value": "APAC"}],
    )
    add(["total_order_revenue", "order_count"], ["Dim_Customer.region"])
    add(["total_order_revenue"], ["Dim_Customer.region", "Dim_Rep.region"])
    add(
        ["total_order_revenue"],
        ["Fact_Orders.order_id"],
        [{"column": "Dim_Customer.customer_id", "op": "=", "value": "CUST-0001"}],
    )
    add(
        ["total_order_revenue"],
        ["Dim_Customer.customer_id"],
        [{"column": "Dim_Customer.region", "op": "is_null"}],
    )
    add(["order_count"], ["Dim_Product.product_id"], as_of="2024-07-01")

    add(["total_shipping_cost"], ["Dim_Customer.region"])
    add(["avg_shipping_ratio"], ["Dim_Customer.region"])
    add(["total_shipping_cost"], ["Dim_Customer.customer_id"])
    add(["total_shipping_cost"], ["Dim_Product.tier"])
    add(
        ["total_shipping_cost"],
        ["Dim_Customer.region"],
        [{"column": "Dim_Customer.region", "op": "=", "value": "NA"}],
    )
    add(["avg_shipping_ratio"], ["Dim_Rep.region"])
    add(["total_shipping_cost"], ["Dim_Customer.region", "Dim_Product.tier"], as_of="2024-07-01")
    add(
        ["total_shipping_cost"],
        ["Dim_Customer.customer_id"],
        [{"column": "Dim_Customer.region", "op": "is_null"}],
    )
    add(["total_shipping_cost"], ["Dim_Product.tier"], as_of="2024-07-01")
    add(
        ["total_shipping_cost"],
        ["Dim_Customer.customer_id"],
        [{"column": "Dim_Customer.region", "op": "=", "value": "EMEA"}],
    )

    dual = ["total_order_revenue", "total_shipping_cost"]
    add(dual, ["Dim_Customer.region"])
    add(dual + ["order_count", "avg_shipping_ratio"], ["Dim_Customer.region"])
    add(dual, ["Dim_Customer.customer_id"])
    add(dual, ["Dim_Rep.region"])
    add(dual, ["Dim_Customer.region"], [{"column": "Dim_Customer.region", "op": "=", "value": "NA"}])
    add(dual, ["Dim_Customer.region"], [{"column": "Dim_Customer.region", "op": "=", "value": "EMEA"}])
    add(dual, ["Dim_Customer.region"], [{"column": "Dim_Customer.region", "op": "is_null"}])
    add(dual + ["order_count"], ["Dim_Rep.region"])
    add(dual, ["Dim_Customer.region"], as_of="2024-07-01")
    add(dual, ["Dim_Rep.rep_id"])
    add(dual, [])
    add(dual, ["Dim_Customer.region", "Dim_Rep.region"])
    add(
        dual,
        ["Fact_Orders.order_id"],
        [{"column": "Dim_Customer.customer_id", "op": "=", "value": "CUST-0001"}],
    )
    add(dual, ["Dim_Customer.region"], [{"column": "Dim_Customer.region", "op": "=", "value": "APAC"}])
    add(["total_order_revenue", "avg_shipping_ratio"], ["Dim_Rep.region"])

    add(["total_order_revenue"], ["Dim_Product.tier"], as_of="2023-06-01")
    add(["total_order_revenue"], ["Dim_Product.tier"], as_of="2024-12-01")
    add(["total_order_revenue"], ["Dim_Product.tier"], as_of="2025-06-01")
    add(["total_shipping_cost"], ["Dim_Product.tier"], as_of="2025-06-01")
    add(["total_order_revenue"], ["Dim_Product.product_id"], as_of="2024-01-01")
    add(["total_order_revenue"], ["Dim_Product.product_id"], as_of="2024-08-01")
    add(
        ["order_count"],
        ["Dim_Product.tier"],
        [{"column": "Dim_Customer.region", "op": "=", "value": "NA"}],
        as_of="2024-07-01",
    )
    add(["total_order_revenue"], ["Dim_Product.tier", "Dim_Customer.region"], as_of="2024-07-01")

    add(
        ["total_order_revenue"],
        ["Dim_Customer.customer_id"],
        [{"column": "Dim_Customer.region", "op": "is_null"}],
    )
    add(
        ["order_count"],
        ["Dim_Customer.region"],
        [{"column": "Dim_Customer.region", "op": "is_not_null"}],
    )
    add(["total_order_revenue"], ["Dim_Customer.region", "Dim_Product.tier"], as_of="2024-07-01")
    add(["total_shipping_cost"], ["Dim_Rep.region", "Dim_Customer.region"])
    add(["total_order_revenue"], ["Dim_Product.tier"], as_of="1999-01-01")
    add(
        ["total_order_revenue"],
        ["Dim_Customer.region"],
        [{"column": "Dim_Customer.region", "op": "=", "value": "MARS"}],
    )
    add(
        ["order_count"],
        ["Dim_Customer.customer_id"],
        [{"column": "Dim_Customer.customer_id", "op": "in", "value": ["NO-SUCH"]}],
    )
    add(["total_order_revenue"], ["Dim_Product.tier"], as_of="2026-01-01")
    add(["order_count", "total_order_revenue"], ["Dim_Rep.rep_id"])
    add(["total_shipping_cost", "avg_shipping_ratio"], ["Dim_Product.product_id"], as_of="2025-06-01")
    add(
        ["total_order_revenue"],
        ["Dim_Customer.region"],
        [{"column": "Dim_Rep.region", "op": "=", "value": "NA"}],
    )
    add(["total_shipping_cost"], ["Fact_Shipments.shipment_id"])
    if len(queries) != 60:
        raise RuntimeError(f"expected 60 queries, found {len(queries)}")
    return queries


def role_queries() -> list[tuple[str, dict]]:
    pairs = []
    for role in ROLES:
        pairs.append(
            (
                role,
                {
                    "measures": ["total_order_revenue", "order_count"],
                    "dimensions": ["Fact_Orders.order_id"],
                    "filters": [],
                },
            )
        )
        pairs.append(
            (
                role,
                {
                    "measures": ["total_shipping_cost"],
                    "dimensions": ["Fact_Shipments.shipment_id"],
                    "filters": [],
                },
            )
        )
        pairs.append(
            (
                role,
                {
                    "measures": ["total_order_revenue"],
                    "dimensions": ["Dim_Customer.region", "Dim_Rep.region"],
                    "filters": [],
                },
            )
        )
        pairs.append(
            (
                role,
                {
                    "measures": ["order_count"],
                    "dimensions": ["Bridge_Rep_Territory.territory_code"],
                    "filters": [],
                },
            )
        )
    return pairs


if __name__ == "__main__":
    build_corrupted_workspace("/app/warehouse.duckdb", "/app/raw_events/incremental_batch.parquet")
