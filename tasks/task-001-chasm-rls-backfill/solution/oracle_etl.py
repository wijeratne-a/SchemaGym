#!/usr/bin/env python3
"""Idempotent warehouse load using keys and ON CONFLICT upserts."""

from __future__ import annotations

import argparse

import duckdb


def rechain(connection: duckdb.DuckDBPyConnection) -> None:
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
    rechain(connection)


def ensure_keys(connection: duckdb.DuckDBPyConnection) -> None:
    connection.execute('CREATE UNIQUE INDEX IF NOT EXISTS ux_orders ON "Fact_Orders"("order_id")')
    connection.execute(
        'CREATE UNIQUE INDEX IF NOT EXISTS ux_shipments ON "Fact_Shipments"("shipment_id")'
    )
    connection.execute(
        'CREATE UNIQUE INDEX IF NOT EXISTS ux_product_ver ON "Dim_Product"("product_id", "effective_from")'
    )


def apply_batch(connection: duckdb.DuckDBPyConnection, parquet_path: str) -> None:
    connection.execute(
        "CREATE OR REPLACE TEMP TABLE batch AS SELECT * FROM read_parquet(?)",
        [parquet_path],
    )
    connection.execute(
        """
        INSERT INTO "Fact_Orders"
          ("order_id","customer_id","product_id","rep_id","order_date","revenue","quantity")
        SELECT "order_id","customer_id","product_id","rep_id","order_date","revenue","quantity"
        FROM batch WHERE "record_type" = 'order'
        ON CONFLICT ("order_id") DO UPDATE SET
          "customer_id" = excluded."customer_id",
          "product_id" = excluded."product_id",
          "rep_id" = excluded."rep_id",
          "order_date" = excluded."order_date",
          "revenue" = excluded."revenue",
          "quantity" = excluded."quantity"
        """
    )
    connection.execute(
        """
        INSERT INTO "Fact_Shipments"
          ("shipment_id","order_id","customer_id","product_id","ship_date","shipping_cost")
        SELECT "shipment_id","order_id","customer_id","product_id","ship_date","shipping_cost"
        FROM batch WHERE "record_type" = 'shipment'
        ON CONFLICT ("shipment_id") DO UPDATE SET
          "order_id" = excluded."order_id",
          "customer_id" = excluded."customer_id",
          "product_id" = excluded."product_id",
          "ship_date" = excluded."ship_date",
          "shipping_cost" = excluded."shipping_cost"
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
    rechain(connection)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", default="/app/warehouse.duckdb")
    parser.add_argument("--input", default="/app/raw_events/incremental_batch.parquet")
    args = parser.parse_args()
    connection = duckdb.connect(args.db)
    repair(connection)
    ensure_keys(connection)
    apply_batch(connection, args.input)
    connection.close()


if __name__ == "__main__":
    main()
