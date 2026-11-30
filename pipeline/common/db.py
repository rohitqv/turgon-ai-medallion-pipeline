"""Postgres access and least-privilege role bootstrap.

Roles: `pipeline` owns silver; `dbt_gold` reads silver and owns gold; `dbt_proposal` reads
silver and gold and owns gold_proposal (it cannot write gold). None is superuser.
"""
from __future__ import annotations

import psycopg2
from psycopg2 import sql

from pyspark.sql import DataFrame, SparkSession

from pipeline.common.settings import Settings

ROLES = ("pipeline", "dbt_gold", "dbt_proposal")
SCHEMA_OWNERS = {"silver": "pipeline", "gold": "dbt_gold", "gold_proposal": "dbt_proposal"}


def connect(settings: Settings, role: str = "admin"):
    """Open a connection to settings.pg.db as `admin` or one of ROLES."""
    pg = settings.pg
    if role == "admin":
        user, password = pg.admin_user, pg.admin_password
    elif role in ROLES:
        user, password = role, pg.passwords[role]
    else:
        raise ValueError(f"unknown role {role!r}")
    return psycopg2.connect(host=pg.host, port=pg.port, dbname=pg.db, user=user, password=password)


def _apply_grants(cur) -> None:
    for schema, owner in SCHEMA_OWNERS.items():
        cur.execute(
            sql.SQL("create schema if not exists {} authorization {}").format(
                sql.Identifier(schema), sql.Identifier(owner)
            )
        )
    for stmt in (
        "grant usage on schema silver to dbt_gold, dbt_proposal",
        "grant select on all tables in schema silver to dbt_gold, dbt_proposal",
        "alter default privileges for role pipeline in schema silver "
        "grant select on tables to dbt_gold, dbt_proposal",
        "grant usage on schema gold to dbt_proposal",
        "grant select on all tables in schema gold to dbt_proposal",
        "alter default privileges for role dbt_gold in schema gold "
        "grant select on tables to dbt_proposal",
    ):
        cur.execute(stmt)


def bootstrap(settings: Settings) -> None:
    """Create roles, schemas and grants. Idempotent."""
    conn = connect(settings)
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            for role in ROLES:
                cur.execute("select 1 from pg_roles where rolname = %s", (role,))
                verb = "alter role {} password %s" if cur.fetchone() else "create role {} login password %s"
                cur.execute(sql.SQL(verb).format(sql.Identifier(role)), (settings.pg.passwords[role],))
                cur.execute(sql.SQL("alter role {} set search_path = public").format(sql.Identifier(role)))
            cur.execute("revoke create on schema public from public")
            # No CREATE on the database for dbt roles (a role-named schema would hijack another
            # role's search_path). Revoke converges databases bootstrapped by earlier versions.
            cur.execute(
                sql.SQL("revoke create on database {} from dbt_gold, dbt_proposal").format(
                    sql.Identifier(settings.pg.db)
                )
            )
            _apply_grants(cur)
    finally:
        conn.close()


def reset_schema(settings: Settings, schema: str) -> None:
    """As admin: drop `schema` cascade, recreate it with its owner, re-apply grants."""
    if schema not in SCHEMA_OWNERS:
        raise ValueError(f"unknown schema {schema!r}")
    conn = connect(settings)
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute(sql.SQL("drop schema if exists {} cascade").format(sql.Identifier(schema)))
            _apply_grants(cur)
    finally:
        conn.close()


def jdbc_url(settings: Settings) -> str:
    pg = settings.pg
    return f"jdbc:postgresql://{pg.host}:{pg.port}/{pg.db}"


def _jdbc_props(settings: Settings, role: str) -> dict[str, str]:
    return {"user": role, "password": settings.pg.passwords[role], "driver": "org.postgresql.Driver"}


def write_tables_atomic(
    spark: SparkSession,
    settings: Settings,
    schema: str,
    frames: dict[str, DataFrame],
    comments: dict[str, dict[str, str]] | None = None,
) -> None:
    """Write each frame to `<schema>.<t>__staging` over JDBC as `pipeline`, then swap all of them
    into place (drop + rename + column comments) in one transaction. On failure the staging
    tables are dropped and the live tables are untouched."""
    comments = comments or {}
    props = _jdbc_props(settings, "pipeline")
    staged: list[str] = []
    conn = None
    try:
        for name, df in frames.items():
            staged.append(name)
            df.write.mode("overwrite").jdbc(jdbc_url(settings), f"{schema}.{name}__staging", properties=props)
        conn = connect(settings, "pipeline")
        with conn, conn.cursor() as cur:
            for name in frames:
                live = sql.Identifier(schema, name)
                cur.execute(sql.SQL("drop table if exists {}").format(live))
                cur.execute(
                    sql.SQL("alter table {} rename to {}").format(
                        sql.Identifier(schema, f"{name}__staging"), sql.Identifier(name)
                    )
                )
                for col, text in comments.get(name, {}).items():
                    cur.execute(
                        sql.SQL("comment on column {}.{} is {}").format(
                            live, sql.Identifier(col), sql.Literal(text)
                        )
                    )
        staged = []
    finally:
        if conn is not None:
            conn.close()
        if staged:
            _drop_staging(settings, schema, staged)


def _drop_staging(settings: Settings, schema: str, names: list[str]) -> None:
    conn = connect(settings, "pipeline")
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            for name in names:
                cur.execute(
                    sql.SQL("drop table if exists {}").format(sql.Identifier(schema, f"{name}__staging"))
                )
    finally:
        conn.close()


def read_table(
    spark: SparkSession, settings: Settings, schema: str, table: str, role: str = "pipeline"
) -> DataFrame:
    return spark.read.jdbc(jdbc_url(settings), f"{schema}.{table}", properties=_jdbc_props(settings, role))


def _query(settings: Settings, query: sql.Composable, params: tuple) -> list[tuple]:
    conn = connect(settings)
    try:
        with conn.cursor() as cur:
            cur.execute(query, params)
            return cur.fetchall()
    finally:
        conn.close()


def list_tables(settings: Settings, schema: str) -> list[str]:
    rows = _query(
        settings,
        sql.SQL("select table_name from information_schema.tables "
                "where table_schema = %s and table_type = 'BASE TABLE' order by table_name"),
        (schema,),
    )
    return [r[0] for r in rows]


def columns(settings: Settings, schema: str, table: str) -> list[tuple[str, str]]:
    rows = _query(
        settings,
        sql.SQL("select column_name, data_type from information_schema.columns "
                "where table_schema = %s and table_name = %s order by ordinal_position"),
        (schema, table),
    )
    return [(r[0], r[1]) for r in rows]


def table_oid(settings: Settings, schema: str, table: str) -> int | None:
    rows = _query(
        settings,
        sql.SQL("select to_regclass(format('%%I.%%I', %s::text, %s::text))::oid"),
        (schema, table),
    )
    return rows[0][0]
