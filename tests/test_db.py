import psycopg2.errors
import pytest

from pipeline.common.db import ROLES, SCHEMA_OWNERS, SchemaOwnerError, bootstrap, connect, reset_schema
from pipeline.common.settings import get_settings

OWNERS_SQL = (
    "select n.nspname, r.rolname from pg_namespace n join pg_roles r on r.oid = n.nspowner "
    "where n.nspname = any(%s)"
)


def run(settings, role, stmt, params=None, fetch=False):
    conn = connect(settings, role)
    try:
        with conn.cursor() as cur:
            cur.execute(stmt, params)
            rows = cur.fetchall() if fetch else None
        conn.commit()
        return rows
    finally:
        conn.close()


def test_bootstrap_is_idempotent(settings):
    bootstrap(settings)
    bootstrap(settings)
    rows = run(settings, "admin", OWNERS_SQL, (list(SCHEMA_OWNERS),), fetch=True)
    assert dict(rows) == SCHEMA_OWNERS


def test_no_role_is_superuser(settings):
    rows = run(settings, "admin", "select rolname from pg_roles where rolsuper and rolname = any(%s)",
               (list(ROLES),), fetch=True)
    assert rows == []


def test_dbt_proposal_cannot_write_gold(settings):
    with pytest.raises(psycopg2.errors.InsufficientPrivilege):
        run(settings, "dbt_proposal", "create table gold.x (a int)")


def test_dbt_gold_cannot_write_silver(settings):
    with pytest.raises(psycopg2.errors.InsufficientPrivilege):
        run(settings, "dbt_gold", "create table silver.x (a int)")


def test_dbt_gold_reads_silver_tables_created_later(settings):
    run(settings, "pipeline", "create table silver.later (a int)")
    run(settings, "pipeline", "insert into silver.later values (1)")
    assert run(settings, "dbt_gold", "select count(*) from silver.later", fetch=True) == [(1,)]


def test_dbt_proposal_gets_no_table_level_silver_select(settings):
    """dbt_proposal reads silver only through column grants applied by the swap (non-PII columns)."""
    run(settings, "pipeline", "create table silver.later_p (a int)")
    with pytest.raises(psycopg2.errors.InsufficientPrivilege):
        run(settings, "dbt_proposal", "select count(*) from silver.later_p")


def test_bootstrap_revokes_old_table_level_silver_select(settings):
    """A database bootstrapped by an earlier version (table-level grant + default privilege) converges."""
    run(settings, "pipeline", "create table silver.old_grant (a int, b int)")
    run(settings, "admin", "grant select on silver.old_grant to dbt_proposal")
    run(settings, "pipeline", "create table silver.col_grant (a int, b int)")
    run(settings, "admin", "grant select (a) on silver.col_grant to dbt_proposal")
    run(settings, "admin", "alter default privileges for role pipeline in schema silver "
                           "grant select on tables to dbt_proposal")
    bootstrap(settings)
    bootstrap(settings)
    with pytest.raises(psycopg2.errors.InsufficientPrivilege):
        run(settings, "dbt_proposal", "select count(*) from silver.old_grant")
    assert run(settings, "dbt_proposal", "select a from silver.col_grant", fetch=True) == []  # column grant kept
    run(settings, "pipeline", "create table silver.after_default (a int)")
    with pytest.raises(psycopg2.errors.InsufficientPrivilege):
        run(settings, "dbt_proposal", "select count(*) from silver.after_default")
    assert run(settings, "dbt_gold", "select count(*) from silver.old_grant", fetch=True) == [(0,)]


def test_dbt_proposal_reads_gold(settings):
    run(settings, "dbt_gold", "create table gold.g (a int)")
    assert run(settings, "dbt_proposal", "select count(*) from gold.g", fetch=True) == [(0,)]


@pytest.mark.parametrize("role", ["dbt_gold", "dbt_proposal"])
def test_dbt_roles_cannot_create_schemas(settings, role):
    with pytest.raises(psycopg2.errors.InsufficientPrivilege):
        run(settings, role, f"create schema x_{role}")


@pytest.mark.parametrize("role", ROLES)
def test_roles_search_path_pinned(settings, role):
    rows = run(settings, "admin", "select rolconfig from pg_roles where rolname=%s", (role,), fetch=True)
    assert f"search_path={'agent' if role == 'agent' else 'public'}" in rows[0][0]


def test_reset_schema_empties_and_keeps_owner(settings):
    run(settings, "dbt_proposal", "create table gold_proposal.t (a int)")
    reset_schema(settings, "gold_proposal")
    tables = run(settings, "admin", "select 1 from pg_tables where schemaname = 'gold_proposal'", fetch=True)
    assert tables == []
    owners = run(settings, "admin", OWNERS_SQL, (["gold_proposal"],), fetch=True)
    assert owners == [("gold_proposal", "dbt_proposal")]


def test_settings_pg_from_env(monkeypatch, tmp_path):
    for k in ("PG_HOST", "PG_PORT", "PG_DB", "PG_DBT_GOLD_PASSWORD"):
        monkeypatch.delenv(k, raising=False)
    d = get_settings(tmp_path).pg
    assert (d.host, d.port, d.db) == ("postgres", 5432, "warehouse")
    monkeypatch.setenv("PG_HOST", "h")
    monkeypatch.setenv("PG_PORT", "6543")
    monkeypatch.setenv("PG_DBT_GOLD_PASSWORD", "s")
    pg = get_settings(tmp_path).pg
    assert pg.host == "h" and pg.port == 6543 and pg.passwords["dbt_gold"] == "s"


def test_tests_never_touch_warehouse_db(settings):
    assert get_settings().pg.db == settings.pg.db != "warehouse"


def test_dbt_proposal_has_statement_timeout(settings):
    bootstrap(settings)  # idempotent
    rows = run(settings, "admin", "select rolconfig from pg_roles where rolname = 'dbt_proposal'", fetch=True)
    assert "statement_timeout=60s" in rows[0][0]
    assert run(settings, "dbt_proposal", "show statement_timeout", fetch=True) == [("1min",)]


def test_settings_repr_hides_passwords(monkeypatch, tmp_path):
    secrets = {"PG_ADMIN_PASSWORD": "adm-s3cret", "PG_PIPELINE_PASSWORD": "pip-s3cret",
               "PG_DBT_GOLD_PASSWORD": "gold-s3cret", "PG_DBT_PROPOSAL_PASSWORD": "prop-s3cret"}
    for k, v in secrets.items():
        monkeypatch.setenv(k, v)
    s = get_settings(tmp_path)
    assert s.pg.passwords["dbt_gold"] == "gold-s3cret"
    for text in (repr(s), repr(s.pg), str(s)):
        assert not any(v in text for v in secrets.values()), text


def test_agent_role_owns_agent_schema(agent_settings):
    conn = connect(agent_settings, "agent")
    with conn, conn.cursor() as cur:
        cur.execute("show search_path")
        assert cur.fetchone()[0] == "agent"
        cur.execute("create table t_probe(x int)")
        cur.execute("select to_regclass('agent.t_probe') is not null")
        assert cur.fetchone()[0]
    conn.close()


@pytest.mark.parametrize("role", ["pipeline", "dbt_gold", "dbt_proposal"])
def test_agent_schema_isolated(agent_settings, role):
    owner = connect(agent_settings, "agent")
    with owner, owner.cursor() as cur:
        cur.execute("create table agent.secret(x text)")
    owner.close()
    conn = connect(agent_settings, role)
    with pytest.raises(psycopg2.errors.InsufficientPrivilege):
        with conn.cursor() as cur:
            cur.execute("select * from agent.secret")
    conn.close()


def _set_owner(settings, schema, role):
    conn = connect(settings)
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute(f'alter schema "{schema}" owner to "{role}"')
    conn.close()


@pytest.mark.parametrize("schema", sorted(SCHEMA_OWNERS))
def test_bootstrap_refuses_schema_with_wrong_owner(settings, schema):
    # `create schema if not exists ... authorization` keeps an existing schema's owner, so a
    # schema pre-created by another role would silently stay theirs.
    owner = SCHEMA_OWNERS[schema]
    wrong = "dbt_gold" if owner == "pipeline" else "pipeline"
    _set_owner(settings, schema, wrong)
    try:
        with pytest.raises(SchemaOwnerError, match=f"schema {schema} is owned by {wrong}, expected {owner}"):
            bootstrap(settings)
    finally:
        _set_owner(settings, schema, owner)
        bootstrap(settings)
