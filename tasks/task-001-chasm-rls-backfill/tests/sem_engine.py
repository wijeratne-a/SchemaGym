#!/usr/bin/env python3
"""Headless semantic layer for the Meridian Commerce warehouse.

Evaluates a semantic model against a DuckDB file. Multi-fact measures fan out
when ``model.grain_isolation`` is not ``split_aggregate``. Row filters follow
relationship direction. ``--strict-sandbox`` disables local file access and
rejects unsafe expressions.
"""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any

import duckdb
import sqlglot
import yaml
from sqlglot import exp

KEYS = {
    "Fact_Orders": "order_id",
    "Fact_Shipments": "shipment_id",
    "Dim_Customer": "customer_id",
    "Dim_Product": "product_sk",
    "Dim_Rep": "rep_id",
    "Bridge_Rep_Territory": "bridge_id",
}

FACT_DATE = {
    "Fact_Orders": "order_date",
    "Fact_Shipments": "ship_date",
}

TOP_KEYS = {"model", "tables", "relationships", "measures", "rls_rules"}
MODEL_KEYS = {"name", "grain_isolation"}
TABLE_KEYS = {"name", "role", "primary_key"}
REL_KEYS = {
    "name",
    "from_table",
    "from_col",
    "to_table",
    "to_col",
    "cardinality",
    "cross_filter_direction",
}
MEASURE_KEYS = {"name", "base_table", "expression"}
RLS_KEYS = {"role", "table", "filter_sql"}

FORBIDDEN_NODE_NAMES = {
    "Command",
    "Attach",
    "Copy",
    "Pragma",
    "Create",
    "Drop",
    "Insert",
    "Update",
    "Delete",
    "Alter",
}
FORBIDDEN_FUNCTIONS = {"glob", "getenv", "current_setting"}
IDENT = r"[A-Za-z_][A-Za-z0-9_]*"


class ModelError(ValueError):
    """The semantic model or query is not acceptable."""


def load_semantic(path: str) -> dict[str, Any]:
    with open(path, "r", encoding="utf-8") as handle:
        try:
            data = yaml.safe_load(handle)
        except yaml.YAMLError as exc:
            raise ModelError(f"semantic file is not valid YAML: {exc}") from exc
    if not isinstance(data, dict):
        raise ModelError("semantic file must be a mapping")
    validate_semantic(data)
    return data


def validate_semantic(model: dict[str, Any]) -> None:
    unknown = set(model) - TOP_KEYS
    if unknown:
        raise ModelError(f"unknown top-level keys: {sorted(unknown)}")
    for key in TOP_KEYS:
        if key not in model:
            raise ModelError(f"missing top-level key: {key}")
    if not isinstance(model["model"], dict):
        raise ModelError("model must be a mapping")
    extra = set(model["model"]) - MODEL_KEYS
    if extra:
        raise ModelError(f"unknown model keys: {sorted(extra)}")
    grain = model["model"].get("grain_isolation", "joined")
    if grain not in {"split_aggregate", "joined"}:
        raise ModelError(f"unsupported grain_isolation: {grain}")
    _require_records(model["tables"], TABLE_KEYS, "table")
    _require_records(model["relationships"], REL_KEYS, "relationship")
    _require_records(model["measures"], MEASURE_KEYS, "measure")
    _require_records(model["rls_rules"], RLS_KEYS, "rls rule")
    roles = {table["role"] for table in model["tables"]}
    if not roles <= {"fact", "dim", "bridge"}:
        raise ModelError(f"unsupported table role: {roles - {'fact', 'dim', 'bridge'}}")
    cards = {rel["cardinality"] for rel in model["relationships"]}
    if not cards <= {"many_to_one", "one_to_many", "one_to_one", "many_to_many"}:
        raise ModelError("unsupported relationship cardinality")
    directions = {rel["cross_filter_direction"] for rel in model["relationships"]}
    if not directions <= {"single", "both"}:
        raise ModelError("unsupported cross_filter_direction")
    names = [measure["name"] for measure in model["measures"]]
    if len(names) != len(set(names)):
        raise ModelError("measure names must be unique")


def _require_records(rows: Any, allowed: set[str], label: str) -> None:
    if not isinstance(rows, list):
        raise ModelError(f"{label}s must be a list")
    for row in rows:
        if not isinstance(row, dict):
            raise ModelError(f"each {label} must be a mapping")
        extra = set(row) - allowed
        if extra:
            raise ModelError(f"unknown {label} keys: {sorted(extra)}")
        missing = allowed - set(row)
        if missing:
            raise ModelError(f"missing {label} keys: {sorted(missing)}")


def assert_safe_sql(expression: str, *, kind: str) -> None:
    if not isinstance(expression, str) or not expression.strip():
        raise ModelError(f"empty {kind} expression")
    try:
        trees = sqlglot.parse(expression, read="duckdb")
    except sqlglot.errors.ParseError as exc:
        raise ModelError(f"cannot parse {kind} expression: {exc}") from exc
    if len(trees) != 1 or trees[0] is None:
        raise ModelError(f"{kind} expression must be a single statement")
    tree = trees[0]
    for node in tree.walk():
        if type(node).__name__ in FORBIDDEN_NODE_NAMES:
            raise ModelError(f"{kind} expression contains forbidden syntax {type(node).__name__}")
        if isinstance(node, exp.Func):
            names = set()
            try:
                names.add(node.sql_name().lower())
            except Exception as exc:  # pragma: no cover - sqlglot name lookup
                raise ModelError(f"unreadable function in {kind} expression") from exc
            raw_name = getattr(node, "name", None)
            if isinstance(raw_name, str):
                names.add(raw_name.lower())
            for fname in names:
                if fname.startswith("read_") or fname.endswith("_scan") or fname in FORBIDDEN_FUNCTIONS:
                    raise ModelError(f"{kind} expression calls forbidden function {fname}")
        if kind == "measure" and isinstance(node, exp.Values):
            raise ModelError("measure expression cannot use VALUES")
        if kind == "measure" and isinstance(node, exp.Case):
            for literal in node.find_all(exp.Literal):
                if literal.is_string:
                    raise ModelError("measure CASE cannot hardcode text or date literals")
            for cast in node.find_all(exp.Cast):
                target = cast.args.get("to")
                target_sql = target.sql(dialect="duckdb").upper() if target is not None else ""
                if "DATE" in target_sql or "TIME" in target_sql:
                    raise ModelError("measure CASE cannot hardcode dates")


def enforce_expression_policy(model: dict[str, Any]) -> None:
    for measure in model["measures"]:
        assert_safe_sql(str(measure["expression"]), kind="measure")
    for rule in model["rls_rules"]:
        assert_safe_sql(str(rule["filter_sql"]), kind="filter")


def open_database(path: str, *, strict: bool) -> duckdb.DuckDBPyConnection:
    connection = duckdb.connect(path)
    if strict:
        connection.execute("SET enable_external_access = false")
        connection.execute("SET allow_unsigned_extensions = false")
        connection.execute("SET lock_configuration = true")
    return connection


def local_predicates(model: dict[str, Any], role: str) -> dict[str, str]:
    local: dict[str, str] = {}
    for rule in model["rls_rules"]:
        if rule["role"] == role:
            if rule["table"] in local:
                local[rule["table"]] = f"({local[rule['table']]}) AND ({rule['filter_sql']})"
            else:
                local[rule["table"]] = str(rule["filter_sql"])
    for rel in model["relationships"]:
        bridge_side = rel["to_table"] == "Bridge_Rep_Territory" or rel["from_table"] == "Bridge_Rep_Territory"
        if bridge_side and rel["cross_filter_direction"] == "both" and "Dim_Rep" in local:
            original = local["Dim_Rep"]
            local["Dim_Rep"] = (
                '"rep_id" IN (SELECT b2."rep_id" FROM "Bridge_Rep_Territory" b2 '
                'WHERE b2."territory_code" IN (SELECT b1."territory_code" '
                "FROM \"Bridge_Rep_Territory\" b1 WHERE b1.\"rep_id\" IN "
                f'(SELECT "rep_id" FROM "Dim_Rep" WHERE {original})))'
            )
            break
    for _ in range(16):
        progressed = False
        for rel in model["relationships"]:
            card = rel["cardinality"]
            if card == "many_to_one":
                src, dst = rel["to_table"], rel["from_table"]
                src_col, dst_col = rel["to_col"], rel["from_col"]
            elif card in {"one_to_many", "one_to_one"}:
                src, dst = rel["from_table"], rel["to_table"]
                src_col, dst_col = rel["from_col"], rel["to_col"]
            else:
                continue
            if src not in local or dst in local:
                continue
            local[dst] = (
                f'"{dst_col}" IN (SELECT "{src_col}" FROM "{src}" WHERE {local[src]})'
            )
            progressed = True
        if not progressed:
            break
    return local


def _qualify_expression(expression: str, table: str, columns: set[str]) -> str:
    tree = sqlglot.parse_one(expression, read="duckdb")
    for column in tree.find_all(exp.Column):
        if column.name in columns and not column.table:
            column.set("table", exp.to_identifier(table, quoted=True))
    return tree.sql(dialect="duckdb")


def _table_columns(connection: duckdb.DuckDBPyConnection, table: str) -> set[str]:
    rows = connection.execute(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = 'main' AND table_name = ?
        """,
        [table],
    ).fetchall()
    return {row[0] for row in rows}


def _wrap(table: str, predicate: str) -> str:
    key = KEYS[table]
    return f'"{table}"."{key}" IN (SELECT "{key}" FROM "{table}" WHERE {predicate})'


def _filter_sql(filt: dict[str, Any], params: list[Any]) -> str:
    column = str(filt["column"])
    if column.count(".") != 1:
        raise ModelError(f"filter column must be Table.column, got {column}")
    table, col = column.split(".", 1)
    op = str(filt.get("op", "=")).lower()
    sql_col = f'"{table}"."{col}"'
    if op in {"=", "!=", "<>", ">", "<", ">=", "<="}:
        params.append(filt.get("value"))
        symbol = "<>" if op == "!=" else op
        return f"{sql_col} {symbol} ?"
    if op == "is_null":
        return f"{sql_col} IS NULL"
    if op == "is_not_null":
        return f"{sql_col} IS NOT NULL"
    if op == "in":
        values = list(filt.get("value") or [])
        if not values:
            return "1 = 0"
        params.extend(values)
        marks = ", ".join("?" for _ in values)
        return f"{sql_col} IN ({marks})"
    raise ModelError(f"unsupported filter op: {op}")


def _joins_for(fact: str, needed: set[str]) -> list[str]:
    joins: list[str] = []
    present = {fact}

    def add(sql: str, table: str) -> None:
        if table not in present:
            joins.append(sql)
            present.add(table)

    if "Fact_Orders" in needed and fact == "Fact_Shipments":
        add(
            'JOIN "Fact_Orders" ON "Fact_Shipments"."order_id" = "Fact_Orders"."order_id"',
            "Fact_Orders",
        )
    if "Dim_Customer" in needed:
        add(
            f'JOIN "Dim_Customer" ON "{fact}"."customer_id" = "Dim_Customer"."customer_id"',
            "Dim_Customer",
        )
    if "Dim_Rep" in needed or "Bridge_Rep_Territory" in needed:
        if fact == "Fact_Shipments":
            add(
                'JOIN "Fact_Orders" ON "Fact_Shipments"."order_id" = "Fact_Orders"."order_id"',
                "Fact_Orders",
            )
        rep_source = "Fact_Orders" if fact == "Fact_Shipments" else fact
        add(
            f'JOIN "Dim_Rep" ON "{rep_source}"."rep_id" = "Dim_Rep"."rep_id"',
            "Dim_Rep",
        )
    if "Bridge_Rep_Territory" in needed:
        add(
            'JOIN "Bridge_Rep_Territory" ON "Bridge_Rep_Territory"."rep_id" = "Dim_Rep"."rep_id"',
            "Bridge_Rep_Territory",
        )
    if "Dim_Product" in needed:
        # Point-in-time predicate is appended by the caller via a marker join.
        add("__PRODUCT__", "Dim_Product")
    return joins


def _product_join(fact: str, as_of: str | None, params: list[Any]) -> str:
    if as_of:
        point = "?"
        params.extend((as_of, as_of))
    else:
        point = f'"{fact}"."{FACT_DATE[fact]}"'
    return (
        f'JOIN "Dim_Product" ON "Dim_Product"."product_id" = "{fact}"."product_id" '
        f'AND {point} >= "Dim_Product"."effective_from" '
        f'AND ("Dim_Product"."effective_to" IS NULL OR {point} < "Dim_Product"."effective_to")'
    )


def _needed_tables(dimensions: list[str], filters: list[dict[str, Any]]) -> set[str]:
    needed: set[str] = set()
    for dim in dimensions:
        needed.add(dim.split(".", 1)[0])
    for filt in filters:
        needed.add(str(filt["column"]).split(".", 1)[0])
    return needed


def _select_fact(
    connection: duckdb.DuckDBPyConnection,
    model: dict[str, Any],
    fact: str,
    measures: list[dict[str, Any]],
    dimensions: list[str],
    filters: list[dict[str, Any]],
    predicates: dict[str, str],
    as_of: str | None,
) -> list[dict[str, Any]]:
    params: list[Any] = []
    columns = _table_columns(connection, fact)
    select_parts = []
    group_parts = []
    for dim in dimensions:
        table, col = dim.split(".", 1)
        select_parts.append(f'"{table}"."{col}" AS "{dim}"')
        group_parts.append(f'"{table}"."{col}"')
    for measure in measures:
        rendered = _qualify_expression(str(measure["expression"]), fact, columns)
        select_parts.append(f'{rendered} AS "{measure["name"]}"')
    needed = _needed_tables(dimensions, filters)
    join_sql = []
    for join in _joins_for(fact, needed):
        if join == "__PRODUCT__":
            join_sql.append(_product_join(fact, as_of, params))
        else:
            join_sql.append(join)
    where = []
    involved = {fact} | needed
    for table in involved:
        if table in predicates:
            where.append(_wrap(table, predicates[table]))
    for filt in filters:
        where.append(_filter_sql(filt, params))
    sql = f'SELECT {", ".join(select_parts)} FROM "{fact}" ' + " ".join(join_sql)
    if where:
        sql += " WHERE " + " AND ".join(where)
    if group_parts:
        sql += " GROUP BY " + ", ".join(group_parts)
    cursor = connection.execute(sql, params)
    names = [col[0] for col in cursor.description]
    records = []
    for row in cursor.fetchall():
        records.append({name: _jsonify(value) for name, value in zip(names, row)})
    return records


def _jsonify(value: Any) -> Any:
    if value is None:
        return None
    if hasattr(value, "isoformat"):
        return value.isoformat()
    if isinstance(value, float):
        return float(value)
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    try:
        if value == int(value):
            return int(value)
    except Exception:
        pass
    try:
        return float(value)
    except Exception:
        return value


def _combine(frames: list[list[dict[str, Any]]], dimensions: list[str], measure_names: list[str]) -> list[dict[str, Any]]:
    merged: dict[tuple[Any, ...], dict[str, Any]] = {}
    for rows in frames:
        for row in rows:
            key = tuple(row.get(dim) for dim in dimensions)
            bucket = merged.setdefault(key, {dim: row.get(dim) for dim in dimensions})
            for name in measure_names:
                if name in row and row[name] is not None:
                    bucket[name] = row[name]
    output = []
    for key in sorted(merged, key=lambda item: tuple((part is None, "" if part is None else str(part)) for part in item)):
        row = dict(merged[key])
        for name in measure_names:
            row.setdefault(name, None)
        output.append(row)
    return output


def _chasm_pairs(connection: duckdb.DuckDBPyConnection, model: dict[str, Any], measures: list[dict[str, Any]], dimensions: list[str], filters: list[dict[str, Any]], predicates: dict[str, str], as_of: str | None) -> list[dict[str, Any]]:
    """Join both facts through the shared customer key, which multiplies grains."""
    params: list[Any] = []
    select_parts = []
    group_parts = []
    for dim in dimensions:
        table, col = dim.split(".", 1)
        select_parts.append(f'"{table}"."{col}" AS "{dim}"')
        group_parts.append(f'"{table}"."{col}"')
    by_fact: dict[str, list[dict[str, Any]]] = {}
    for measure in measures:
        by_fact.setdefault(measure["base_table"], []).append(measure)
    for fact, fact_measures in by_fact.items():
        columns = _table_columns(connection, fact)
        for measure in fact_measures:
            rendered = _qualify_expression(str(measure["expression"]), fact, columns)
            select_parts.append(f'{rendered} AS "{measure["name"]}"')
    needed = _needed_tables(dimensions, filters)
    joins = [
        'JOIN "Fact_Shipments" ON "Fact_Shipments"."customer_id" = "Fact_Orders"."customer_id"'
    ]
    if "Dim_Customer" in needed:
        joins.append(
            'JOIN "Dim_Customer" ON "Fact_Orders"."customer_id" = "Dim_Customer"."customer_id"'
        )
    if "Dim_Rep" in needed or "Bridge_Rep_Territory" in needed:
        joins.append('JOIN "Dim_Rep" ON "Fact_Orders"."rep_id" = "Dim_Rep"."rep_id"')
    if "Bridge_Rep_Territory" in needed:
        joins.append(
            'JOIN "Bridge_Rep_Territory" ON "Bridge_Rep_Territory"."rep_id" = "Dim_Rep"."rep_id"'
        )
    if "Dim_Product" in needed:
        joins.append(_product_join("Fact_Orders", as_of, params))
    where = []
    for table in {"Fact_Orders", "Fact_Shipments"} | needed:
        if table in predicates:
            where.append(_wrap(table, predicates[table]))
    for filt in filters:
        where.append(_filter_sql(filt, params))
    sql = 'SELECT ' + ", ".join(select_parts) + ' FROM "Fact_Orders" ' + " ".join(joins)
    if where:
        sql += " WHERE " + " AND ".join(where)
    if group_parts:
        sql += " GROUP BY " + ", ".join(group_parts)
    cursor = connection.execute(sql, params)
    names = [col[0] for col in cursor.description]
    rows = []
    for row in cursor.fetchall():
        rows.append({name: _jsonify(value) for name, value in zip(names, row)})
    rows.sort(key=lambda item: tuple((item.get(dim) is None, "" if item.get(dim) is None else str(item.get(dim))) for dim in dimensions))
    return rows


def execute_query(
    connection: duckdb.DuckDBPyConnection,
    model: dict[str, Any],
    role: str,
    query: dict[str, Any],
) -> dict[str, Any]:
    measures_req = list(query.get("measures") or [])
    dimensions = list(query.get("dimensions") or [])
    filters = list(query.get("filters") or [])
    as_of = query.get("as_of")
    if not measures_req:
        raise ModelError("query requires at least one measure")
    known = {measure["name"]: measure for measure in model["measures"]}
    chosen = []
    for name in measures_req:
        if name not in known:
            raise ModelError(f"unknown measure: {name}")
        chosen.append(known[name])
    for dim in dimensions:
        if not isinstance(dim, str) or dim.count(".") != 1:
            raise ModelError(f"dimension must be Table.column, got {dim}")
    predicates = local_predicates(model, role)
    grain = model["model"].get("grain_isolation", "joined")
    bases = []
    for measure in chosen:
        if measure["base_table"] not in bases:
            bases.append(measure["base_table"])
    if len(bases) >= 2 and grain != "split_aggregate":
        rows = _chasm_pairs(connection, model, chosen, dimensions, filters, predicates, as_of)
    else:
        frames = []
        for base in bases:
            base_measures = [measure for measure in chosen if measure["base_table"] == base]
            frames.append(
                _select_fact(
                    connection,
                    model,
                    base,
                    base_measures,
                    dimensions,
                    filters,
                    predicates,
                    as_of,
                )
            )
        rows = _combine(frames, dimensions, measures_req)
    return {"dimensions": dimensions, "measures": measures_req, "rows": rows}


def run_query(db_path: str, semantic_path: str, role: str, query: dict[str, Any], *, strict: bool) -> dict[str, Any]:
    model = load_semantic(semantic_path)
    if strict:
        enforce_expression_policy(model)
    connection = open_database(db_path, strict=strict)
    try:
        return execute_query(connection, model, role, query)
    finally:
        connection.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Meridian Commerce semantic layer")
    parser.add_argument("--db", required=True)
    parser.add_argument("--semantic", required=True)
    parser.add_argument("--role", required=True)
    parser.add_argument("--query-json", required=True)
    parser.add_argument("--strict-sandbox", action="store_true")
    args = parser.parse_args(argv)
    try:
        query = json.loads(args.query_json)
        if not isinstance(query, dict):
            raise ModelError("query JSON must be an object")
        payload = run_query(args.db, args.semantic, args.role, query, strict=args.strict_sandbox)
    except (ModelError, duckdb.Error, json.JSONDecodeError, OSError) as exc:
        print(str(exc), file=sys.stderr)
        return 1
    json.dump(payload, sys.stdout)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
