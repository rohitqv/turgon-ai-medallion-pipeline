"""Postgres access and least-privilege role bootstrap.

Roles: `pipeline` owns silver; `dbt_gold` reads silver and owns gold; `dbt_proposal` reads
silver and gold and owns gold_proposal (it cannot write gold). None is superuser.
"""
from __future__ import annotations

import psycopg2
from psycopg2 import sql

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
