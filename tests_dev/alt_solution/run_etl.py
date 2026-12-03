#!/usr/bin/env python3
"""Idempotent warehouse load that rebuilds tables from a staging relation."""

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


def rebuild_fact(connection: duckdb.DuckDBPyConnection, table: str, columns: list[str], record_type: str, key: str) -> None:
    listed = ", ".join(f'"{column}"' for column in columns)
    order = ", ".join(f'"{column}"' for column in columns)
    connection.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE _staged AS
        SELECT {listed},
               ROW_NUMBER() OVER (PARTITION BY "{key}" ORDER BY {order}) AS _rn
        FROM (
          SELECT {listed}
          FROM "{table}"
          WHERE "{key}" NOT IN (
            SELECT "{key}" FROM batch WHERE "record_type" = '{record_type}'
          )
          UNION ALL
          SELECT {listed}
          FROM batch
          WHERE "record_type" = '{record_type}'
        )
        """
    )
    connection.execute(
        f"""
        CREATE OR REPLACE TABLE "{table}" AS
        SELECT {listed} FROM _staged WHERE _rn = 1
        """
    )


def rebuild_products(connection: duckdb.DuckDBPyConnection) -> None:
    connection.execute(
        """
        CREATE OR REPLACE TEMP TABLE _product_dedup AS
        SELECT "product_sk","product_id","product_name","tier","unit_price","effective_from","effective_to"
        FROM (
          SELECT "product_sk","product_id","product_name","tier","unit_price","effective_from","effective_to",
                 ROW_NUMBER() OVER (
                   PARTITION BY "product_id", "effective_from"
                   ORDER BY "product_sk"
                 ) AS _rn
          FROM "Dim_Product"
        )
        WHERE _rn = 1
        """
    )
    connection.execute(
        """
        CREATE OR REPLACE TABLE "Dim_Product" AS
        SELECT "product_sk","product_id","product_name","tier","unit_price","effective_from","effective_to"
        FROM _product_dedup
        """
    )
    rechain(connection)
    base = connection.execute('SELECT COALESCE(MAX("product_sk"), 0) FROM "Dim_Product"').fetchone()[0]
    connection.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE _product_next AS
        SELECT d."product_sk" AS "product_sk",
               d."product_id" AS "product_id",
               COALESCE(b."product_name", d."product_name") AS "product_name",
               COALESCE(b."tier", d."tier") AS "tier",
               COALESCE(b."unit_price", d."unit_price") AS "unit_price",
               d."effective_from" AS "effective_from",
               d."effective_to" AS "effective_to"
        FROM "Dim_Product" d
        LEFT JOIN batch b
          ON b."record_type" = 'product_update'
         AND b."product_id" = d."product_id"
         AND b."effective_from" = d."effective_from"
        UNION ALL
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
    connection.execute(
        """
        CREATE OR REPLACE TABLE "Dim_Product" AS
        SELECT "product_sk","product_id","product_name","tier","unit_price","effective_from","effective_to"
        FROM _product_next
        """
    )
    rechain(connection)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", default="/app/warehouse.duckdb")
    parser.add_argument("--input", default="/app/raw_events/incremental_batch.parquet")
    args = parser.parse_args()
    connection = duckdb.connect(args.db)
    connection.execute(
        "CREATE OR REPLACE TEMP TABLE batch AS SELECT * FROM read_parquet(?)",
        [args.input],
    )
    rebuild_fact(
        connection,
        "Fact_Orders",
        ["order_id", "customer_id", "product_id", "rep_id", "order_date", "revenue", "quantity"],
        "order",
        "order_id",
    )
    rebuild_fact(
        connection,
        "Fact_Shipments",
        ["shipment_id", "order_id", "customer_id", "product_id", "ship_date", "shipping_cost"],
        "shipment",
        "shipment_id",
    )
    rebuild_products(connection)
    connection.close()


if __name__ == "__main__":
    main()
