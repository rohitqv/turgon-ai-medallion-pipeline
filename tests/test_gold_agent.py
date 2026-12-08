import dataclasses
import json
import shutil

import psycopg2
import pytest
import yaml

from agents.gold import design as G
from agents.gold import sql_guard as GG
from agents.core.registry import AGENT_SPECS
from agents.core.render import load_prompt, prompt_tokens, render
from gold_fixture import write_fixture_silver
from pipeline.common.db import connect, list_tables
from pipeline.silver.contracts import ColumnSpec, SchemaContract, save_contract
from snapshot import assert_snapshot


def col(name, type_="string", sem="identifier", **kw):
    return ColumnSpec(name=name, type=type_, semantic_type=sem, **kw)


CONTRACT = SchemaContract(version=1, source="tickets", key="ticket_id", columns=[
    col("ticket_id"), col("status", sem="enum"), col("cost", "double", "money"),
    col("submitted_by", sem="person_name", sensitivity="pii", aliases=["Requester Name"]),
    col("contact_email", sem="identifier", sensitivity="pii"),
])

GOOD_SQL = "select status, count(*) as n from {{ source('silver', 'tickets') }} group by status"


def model(name="mart_status_counts", sql=GOOD_SQL, description="Tickets per status"):
    return G.DbtModel(name=name, sql=sql, description=description)


def prop(*models, schema_yml="", rationale=("ops managers track status mix",)):
    return G.GoldProposal(models=list(models) or [model()], schema_yml=schema_yml, rationale=list(rationale))


@pytest.fixture
def cfg_settings(settings, tmp_path):
    cfg = tmp_path / "config"
    cfg.mkdir()
    save_contract(CONTRACT, cfg / "silver_schema.yml")
    (cfg / "domain.md").write_text("# Domain\n")
    return dataclasses.replace(settings, root=tmp_path, config_dir=cfg, agent_config_dir=cfg, seeds_dir=cfg / "seeds")


@pytest.fixture
def tmp_dbt(cfg_settings, tmp_path):
    """Settings whose dbt project is a throwaway copy with one hand-curated gold model."""
    gold = tmp_path / "dbt" / "models" / "gold"
    gold.mkdir(parents=True)
    (gold / "dim_vendor.sql").write_text("select 1 as x")
    (gold / "agent_dim_x.sql").write_text("select 1 as x")
    (gold / "schema.yml").write_text("version: 2\nmodels: []\n")
    return dataclasses.replace(cfg_settings, dbt_dir=tmp_path / "dbt")


@pytest.fixture
def spec(cfg_settings):
    return G.gold_spec(cfg_settings)


def errs_for(spec, *models, **kw):
    return spec.validate(prop(*models, **kw))


# ---- static validator ----

def test_validator_rejects_raw_table_reference(spec):
    for sql in ("select * from silver.tickets", "select a from `silver`.`tickets`", "select a from BRONZE . tickets",
                "select a from meta.alerts", "select a from {{ source('bronze', 'tickets') }}"):
        errs = errs_for(spec, model(sql=sql))
        assert errs and all("mart_status_counts" in e for e in errs), (sql, errs)


def test_validator_rejects_pii_column(spec):
    for sql in ("select submitted_by from {{ source('silver','tickets') }}",
                "select SUBMITTED_BY from {{ source('silver','tickets') }}",
                "select `Requester Name` from {{ source('silver','tickets') }}",
                "select contact_email from {{ source('silver','tickets') }}"):
        errs = errs_for(spec, model(sql=sql))
        assert any("PII" in e and "mart_status_counts" in e for e in errs), (sql, errs)
    # whole word only
    assert not any("PII" in e for e in errs_for(spec, model(
        sql="select status as submitted_by_count from {{ source('silver','tickets') }}")))
    assert not any("PII" in e for e in errs_for(spec, model(
        sql="select status as xcontact_emailx from {{ source('silver','tickets') }}")))
    assert any("PII" in e for e in errs_for(spec, schema_yml="version: 2\nmodels:\n  - name: mart_status_counts\n"
                                            "    columns:\n      - name: submitted_by\n"))
    assert any("PII" in e for e in errs_for(spec, model(description="by Submitted_By")))


def test_validator_rejects_select_star_on_source(spec):
    assert any("wildcard" in e for e in errs_for(spec, model(sql="select * from {{ source('silver','tickets') }}")))
    assert not any("wildcard" in e for e in errs_for(spec, model(sql=GOOD_SQL)))


def test_validator_rejects_non_select_bodies(spec):
    bad = [
        "{{ config(post_hook='drop table gold.fct_tickets') }} select 1",
        "{{ config(materialized='view') }} select 1",
        "{% set r = run_query('delete from x') %} select 1",
        "{{ run_query('select 1') }}",
        "drop table gold.fct_tickets",
        "select 1; delete from gold.fct_tickets",
        "insert into gold.x select 1",
        "create table x as select 1",
        "alter table x add column y int",
        "merge into x using y on 1=1",
        "update x set a = 1",
        "grant all on x to y",
        "truncate table x",
        "with a as (select 1) delete from a",
        "",
    ]
    for sql in bad:
        errs = errs_for(spec, model(sql=sql))
        assert errs and all("mart_status_counts" in e for e in errs), (sql, errs)
    # keywords inside string literals / comments / identifiers are fine
    ok = "-- drop me\nselect 'update' as a, created_at from {{ source('silver','tickets') }} /* delete */"
    assert G.static_errors(prop(model(sql=ok)), CONTRACT) == []


S = "{{ source('silver','tickets') }}"
ATTACKS = {
    "comment_jinja": "-- {% do run_query('drop table gold.fct_tickets') %}\nselect status from " + S,
    "comment_config": "/* {{ config(schema='gold', alias='fct_tickets') }} */ select status from " + S,
    "block_comment_hash": "/* {# x #} */ select status from " + S,
    "literal_dashdash": "select '--', {{ run_query('drop table gold.fct_tickets') }} as x\nfrom " + S,
    "literal_jinja_unallowed": "select '{{ env_var(\"OPENAI_API_KEY\") }}' as x from " + S,
    "dimkey_runquery": "select {{ dim_key(run_query('drop table gold.fct_tickets')) }} as k from " + S,
    "dimkey_env": "select {{ dim_key(env_var('OPENAI_API_KEY')) }} as k from " + S,
    "dimkey_expr": "select {{ dim_key('status || cost') }} as k from " + S,
    "dimkey_second_jinja": "select {{ dim_key('status', '{{ x }}') }} as k from " + S,
    "dimkey_pii": "select {{ dim_key('submitted_by') }} as k from " + S,
    "ref_expr": "select 1 from {{ ref('a') if run_query('x') else ref('b') }}",
    "ref_upper": "select 1 from {{ ref('Dim_Vendor') }}",
    "source_bronze": "select 1 from {{ source('bronze','tickets') }}",
    "source_quarantine": "select status from {{ source('silver','tickets_quarantine') }}",
    "stray_brackets": "select 1 from [[ ref('dim_vendor') ]]",
    "stray_percent": "[% set x = 1 %] select 1",
    "reflect": "select reflect('java.lang.System','getenv','OPENAI_API_KEY') as k from " + S,
    "java_method": "select java_method('java.lang.System','getenv','K') as k from " + S,
    "udf_anonymous": "select my_udf(status) as k from " + S,
    "qualified_func": "select java.lang.Math.abs(1) as k from " + S,
    "text_file": "select value from text.`/proc/self/environ`",
    "parquet_glob": "select x from parquet.`/app/state/warehouse/bronz?.db/tickets`",
    "backtick_quote": "select `a'` from silver.tickets `'b`",
    "gold_direct": "select x from gold.fct_tickets",
    "unqualified_table": "select x from fct_tickets",
    "table_function": "select id from range(10)",
    "struct_star": "select to_json(struct(*)) as row from " + S,
    "select_all_star": "select all * from " + S,
    "alias_star": "select t.* from " + S + " t",
    "star_in_cte": "with a as (select * from " + S + ") select status from a",
    "transform": "select transform(status) using 'cat' as y from " + S,
    "insert_overwrite": "insert overwrite directory '/tmp/x' select status from " + S,
    "union_raw": "select status from " + S + " union all select status from silver.tickets",
    "semicolon_trailing": "select status from " + S + ";",
    "pii_quoted_identifier": "select `Requester Name` from " + S,
    "pii_alias_of_expr": "select status as submitted_by from " + S,
    "pii_upper": "select SUBMITTED_BY from " + S,
    # round 3
    "adj_brace": "select a from {{ ref('x') }}{x}",
    "adj_at": "select a from {{ ref('x') }}@x",
    "adj_colon": "select a from {{ ref('x') }}:x",
    "adj_eq": "select {{ dim_key('status') }}=1 as k from " + S,
    "time_travel_version": "select status from " + S + " version as of 1",
    "time_travel_ts": "select status from " + S + " timestamp as of '2024-01-01'",
    "tablesample": "select status from " + S + " tablesample (10 percent)",
    "tablesample_rows": "select ticket_id from " + S + " tablesample (10 rows)",
    # round 2
    "suffix_source": "select ticket_id from {{ source('silver','tickets') }}_quarantine",
    "suffix_ref": "select ticket_id from {{ ref('dim_customer') }}_old",
    "prefix_ref": "select ticket_id from old_{{ ref('dim_customer') }}",
    "dotted_ref": "select ticket_id from x.{{ ref('dim_customer') }}",
    "quoted_ref": "select ticket_id from `{{ ref('dim_customer') }}`",
    "literal_placeholder": "select a from __src__tickets",
    "self_cte": "with bronze_candidate as (select raw_col from bronze_candidate) select raw_col from bronze_candidate",
    "nested_cte_leak": "select x from (with q as (select 1 x from {{ ref('a') }}) select x from q) s join q on 1=1",
    "forward_cte": "with a as (select x from b), b as (select 1 x from {{ ref('a') }}) select x from a",
    "recursive_cte": "with recursive r as (select 1 x union all select x from r) select x from r",
    "table_alias_columns": "select t.b as contact from " + S + " as t(a, b, c)",
    "cte_alias_columns": "with q(a, b) as (select ticket_id, status from " + S + ") select b from q",
    "niladic_session_user": "select session_user as u from " + S,
    "niladic_user": "select user as u from " + S,
    "niladic_current_user": "select current_user as u from " + S,
    "func_current_user": "select current_user() as u from " + S,
    "func_input_file_name": "select input_file_name() as f from " + S,
    "subst_sql": "select '${env:OPENAI_API_KEY}' as k from " + S,
    "subst_comment": "-- ${env:OPENAI_API_KEY}\nselect status from " + S,
    # Spark-only syntax and built-ins are rejected on the Postgres guard
    "lateral_view": "select x from " + S + " lateral view explode(array(1)) t as x",
    "explode": "select explode(array(1)) as x from " + S,
    "nvl": "select nvl(status, 'x') as s from " + S,
    # parser differential: anything Postgres could lex differently from the guard
    "dollar_quote": "select $$x$$ as s from " + S,
    "dollar_tag_quote": "select $q$x$q$ as s from " + S,
    "dollar_hides_code": "select $$ ' $$ as s, pg_read_file('/etc/passwd') as t from " + S,
    "escape_string_upper": "select E'x' as s from " + S,
    "escape_string_lower": "select e'x' as s from " + S,
    "escape_string_after_literal": "select 'a'e'\\'' as s from " + S,
    "backslash_in_literal": "select 'a\\' as s from " + S,
    "nested_comment": "select status /* /* */ , pg_read_file('/x') */ from " + S,
    "unicode_escape_string": "select U&'\\0041' as s from " + S,
    "unicode_escape_uescape": "select U&'!0041' uescape '!' as s from " + S,
    "carriage_return_comment": "select status -- c\r, pg_read_file('/x') as f\nfrom " + S,
    "nonascii_whitespace": "select status\u00a0from " + S,
    "quoted_function_name": "select \"lower\"(status) as s from " + S,
    "cast_regclass": "select cast(status as regclass) as s from " + S,
    "cast_xml": "select status::xml as s from " + S,
    "for_update": "select status from " + S + " for update",
    "select_into": "select status into evil from " + S,
    "keyword_call_format": "select format('%s', status) as f from " + S,
    "comment_before_paren": "select pg_read_file /* c */ ('/x') as f from " + S,
    # Postgres B''/X'' strings have no '' escape: the guard and Postgres would split this differently
    "bit_string_no_double_quote": "select B'1'' , pg_read_file(''/x'') as f, ''' as z from " + S,
    # Postgres reads `/*/` inside a comment as a nested opener
    "slash_star_slash_nests": "select status /* a /*/ , pg_read_file('/x') /* */ */ from " + S,
}


@pytest.mark.parametrize("key", sorted(ATTACKS))
def test_attack_corpus_rejected_statically(key):
    errs = G.static_errors(prop(model(sql=ATTACKS[key])), CONTRACT)
    assert errs, key
    assert all(e.startswith("model mart_status_counts:") or e.startswith("schema_yml") for e in errs), errs


def test_valid_shapes_pass_guard():
    ok = [
        "select status, count(*) as n, count(distinct ticket_id) as d from " + S + " group by status",
        "with a as (select status from " + S + ") select status from a",
        "select {{ dim_key('status') }} as k, {{ dim_key('v.status', 'Unassigned') }} as k2 from " + S + " v",
        "select a.status from {{ ref('dim_vendor') }} a join {{ source( 'silver' , 'tickets' ) }} b on a.status = b.status",
        "select status from " + S + " union all select status from " + S,
        "select -- a comment\n 'update' as u, round(avg(cost), 2) as c, date_trunc('month', created_at) as m from " + S + " group by 1, 3",
        "select sum(case when sla_hours > 1 then 1 else 0 end) over (partition by status) as w from " + S,
        "select status from " + S + " t where exists (select 1 from " + S + " u where u.status = t.status)",
        "select status, sum(cost) as c from " + S + " group by grouping sets ((status), ())",
        "select string_agg(distinct status, ', ' order by status) as s, "
        "mode() within group (order by status) as m from " + S,
    ]
    for sql in ok:
        assert G.static_errors(prop(model(sql=sql)), CONTRACT) == [], sql


PG_OK = [
    "percentile_disc(0.5) within group (order by sla_hours)",
    "count(*) filter (where status = 'Open')",
    "extract(epoch from (resolved_at - created_at)) / 3600.0",
    "to_char(created_at, 'YYYY-MM')",
    "date_trunc('month', created_at)",
    "cast(sla_hours as double precision)",
    "sla_hours::numeric",
    "{{ dim_key('building') }}",
]


@pytest.mark.parametrize("expr", PG_OK)
def test_guard_accepts_postgres_idioms(expr):
    sql = f"select {expr} as v from {S}"
    assert GG.sql_errors("m", sql, G.pii_names(CONTRACT)) == [], sql


PG_SERVER = ["pg_read_file('/etc/passwd')", "pg_ls_dir('.')", "lo_import('/x')", "dblink('h','q')",
             "set_config('a','b',false)", "current_setting('a')", "query_to_xml('select 1',true,true,'')",
             "generate_series(1,3)", "pg_sleep(1)"]


@pytest.mark.parametrize("expr", PG_SERVER)
def test_guard_rejects_pg_server_functions(expr):
    errs = GG.sql_errors("m", f"select {expr} as v from {S}", [])
    assert any("is not allowed" in e for e in errs), (expr, errs)


@pytest.mark.parametrize("name", ["pg_read_file", "query_to_xml", "query_to_xml_and_xmlschema", "current_setting",
                                  "set_config", "dblink_exec", "lo_export"])
def test_denied_names_rejected_even_if_allow_listed(monkeypatch, name):
    monkeypatch.setattr(GG, "GOLD_FUNCS", GG.GOLD_FUNCS | {name})
    errs = GG.sql_errors("m", f"select {name}('x') as v from {S}", [])
    assert any("is not allowed" in e for e in errs), errs


WHOLE_ROW = ["{r} as x", "cast({r} as text) as x", "concat({r}) as x", "string_agg({r}::text, ',') as x",
             "row_to_json({r}) as x", "to_jsonb({r}) as x", "concat({r}.*) as x", "({r}).submitted_by as x",
             "({r}).status as x", "{r}.* ", "{r}.row_to_json as x", "{r}.to_jsonb as x", "{r}.concat as x"]


@pytest.mark.parametrize("expr", WHOLE_ROW)
@pytest.mark.parametrize("shape", ["alias", "cte", "bare_source"])
def test_guard_rejects_whole_row_references(expr, shape):
    if shape == "alias":
        sql = f"select {expr.format(r='t')} from {S} t"
    elif shape == "cte":
        sql = f"with q as (select status, cost from {S}) select {expr.format(r='q')} from q"
    else:  # dbt renders the source as "db"."silver"."tickets": its row is named `tickets`
        sql = f"select {expr.format(r='tickets')} from {S}"
    assert GG.sql_errors("m", sql, []), sql


@pytest.mark.parametrize("name", ["row_to_json", "to_json", "to_jsonb", "json_build_object", "jsonb_build_object",
                                  "row", "hstore"])
def test_row_serialisers_denied_even_if_allow_listed(monkeypatch, name):
    assert name not in GG.GOLD_FUNCS
    monkeypatch.setattr(GG, "GOLD_FUNCS", GG.GOLD_FUNCS | {name})
    assert any("is not allowed" in e for e in GG.sql_errors("m", f"select {name}(status) as v from {S}", [])), name


ATTR_AGG = [  # Postgres reads `t.f` as `f(t)`, aggregates included: the whole row (PII too) as one value
    f"select t.jsonb_agg as x from {S} t",
    f"select t.json_agg as x from {S} t",
    f"select t.json_agg_strict as x from {S} t",
    f"select tickets.jsonb_agg from {S}",
    f"select site, t.jsonb_agg as x from {S} t group by site",
    f"select t.jsonb_agg_strict as x from {S} t",
    f"select t.any_value as x from {S} t",  # PG16 any_value(anyelement) returns the row itself
    f"select t.record_send as x from {S} t",  # binary row
    f"select t.xmlagg as x from {S} t",
    f"select t.array_to_json as x from {S} t",
    f"with q as (select status, cost from {S}) select q.jsonb_agg as x from q",
]


@pytest.mark.parametrize("sql", ATTR_AGG)
def test_guard_rejects_attribute_notation_aggregates(sql):
    errs = GG.sql_errors("m", sql, G.pii_names(CONTRACT))
    assert any("attribute-notation" in e for e in errs), (sql, errs)


def test_guard_accepts_qualified_real_column():
    assert GG.sql_errors("m", f"select t.status from {S} t", G.pii_names(CONTRACT)) == []


def test_whole_row_check_does_not_reject_plain_columns():
    for sql in (f"select status, t.cost, lower(building) as building from {S} t",
                f"with q as (select status from {S}) select q.status, count(*) as n from q group by q.status"):
        assert GG.sql_errors("m", sql, []) == [], sql


LONG_A, LONG_B = "r" * 63 + "a", "r" * 63 + "b"  # Postgres truncates both to the same 63-byte name


@pytest.mark.parametrize("sql", [
    f"select {LONG_A}::text as row_text from {S} {LONG_B}",
    f"with {LONG_B} as (select status, cost from {S}) select {LONG_A}::text as row_text from {LONG_B}",
    f'select "{LONG_A}"::text as row_text from {S} "{LONG_B}"',
    "select status as \"" + "é" * 32 + "\" from " + S,  # 32 two-byte characters = 64 bytes
])
def test_guard_rejects_identifiers_over_63_bytes(sql):
    errs = G.static_errors(prop(model(sql=sql)), CONTRACT)
    assert any("identifier longer than 63 bytes is not allowed" in e for e in errs), errs


def test_guard_accepts_63_byte_identifier():
    name = "r" * 63
    assert GG.sql_errors("m", f"select {name}.status as {name} from {S} {name}", []) == []


def test_guard_rejects_pg_catalog_and_public():
    for sql in ("select relname from pg_catalog.pg_class", "select a from public.t",
                'select a from "public"."t"', "select a from gold_proposal.t", "select a from pg_temp.t"):
        assert GG.sql_errors("m", sql, []), sql


def test_guard_rejects_spark_only_functions():
    for expr in ("percentile_approx(sla_hours, 0.5)", "count_if(status = 'Open')", "nvl(status, 'x')"):
        errs = GG.sql_errors("m", f"select {expr} as v from {S}", [])
        assert any("is not allowed" in e for e in errs), (expr, errs)


@pytest.mark.parametrize("sql", [
    "select $$x$$ as s from " + S,
    "select $tag$x$tag$ as s from " + S,
])
def test_guard_rejects_dollar_quoted_strings(sql):
    assert any("$" in e for e in GG.sql_errors("m", sql, [])), sql


@pytest.mark.parametrize("sql", ["select E'x' as s from " + S, "select e'x' as s from " + S])
def test_guard_rejects_escape_strings(sql):
    assert any("escape string" in e for e in GG.sql_errors("m", sql, [])), sql


def test_guard_rejects_backslash_in_string_literal():
    assert any("backslash" in e for e in GG.sql_errors("m", "select 'a\\b' as s from " + S, []))


def test_guard_rejects_nested_block_comments():
    errs = GG.sql_errors("m", "select status /* /* */ */ from " + S, [])
    assert any("nested" in e for e in errs), errs


def test_guard_allows_plain_literals_and_comments():
    sql = ("-- note: it's fine\nselect 'it''s' as a, '$5' is null as b, /* c */ status as \"Status Label\" from " + S)
    assert GG.sql_errors("m", sql, []) == [], sql


def test_existing_gold_models_pass_the_guard():
    from pathlib import Path
    gold = Path(G.__file__).resolve().parents[2] / "pipeline" / "gold_dbt" / "models" / "gold"
    files = sorted(gold.glob("*.sql"))
    assert files, f"no gold models found under {gold}"
    for f in files:
        if f.stem in ("dim_date", "fct_tickets"):  # generator / Jinja loop: deliberately outside the agent allowlist
            continue
        errs = G.static_errors(prop(model(name=f.stem, sql=f.read_text())), CONTRACT)
        assert errs == [], (f.name, errs)


def test_stray_brackets_message_points_to_curly_braces():
    errs = G.static_errors(prop(model(sql=ATTACKS["stray_brackets"])), CONTRACT)
    assert any("double curly braces" in e for e in errs)


YAML_ATTACKS = {
    "to_expr": "to: \"ref('dim_vendor') if run_query('x') else ref('dim_vendor')\"",
    "to_source": "to: \"source('bronze','tickets')\"",
    "to_unknown_model": "to: ref('no_such_model')",
    "values_env": "values: [\"env_var('OPENAI_API_KEY')\"]",
    "values_call": "values: [\"var('x')\"]",
    "values_jinja": "values: ['{{ env_var(\"K\") }}']",
}


@pytest.mark.parametrize("key", sorted(YAML_ATTACKS))
@pytest.mark.parametrize("keyword", ["tests", "data_tests"])
def test_yaml_test_arguments_rejected(key, keyword):
    test = "relationships" if key.startswith("to_") else "accepted_values"
    yml = (f"version: 2\nmodels:\n  - name: mart_status_counts\n    columns:\n      - name: status\n"
           f"        {keyword}:\n          - {test}:\n              {YAML_ATTACKS[key]}\n              field: status\n")
    assert any(e.startswith("schema_yml") for e in G.static_errors(prop(schema_yml=yml), CONTRACT)), key


def test_yaml_data_tests_key_also_validated_when_tests_present():
    yml = ("version: 2\nmodels:\n  - name: mart_status_counts\n    columns:\n      - name: status\n"
           "        tests: [not_null]\n        data_tests: [custom_evil]\n")
    assert any("custom_evil" in e for e in G.static_errors(prop(schema_yml=yml), CONTRACT))


def test_yaml_good_tests_pass():
    yml = ("version: 2\nmodels:\n  - name: mart_status_counts\n    columns:\n      - name: status\n"
           "        tests:\n          - not_null\n          - accepted_values:\n              values: ['Open', 'Closed']\n"
           "          - relationships:\n              to: ref('dim_vendor')\n              field: vendor\n")
    assert G.static_errors(prop(schema_yml=yml), CONTRACT, known_models={"dim_vendor"}) == []


YAML_ESCAPES = {
    "hex_braces": 'description: "\\x7b\\x7b env_var(\'OPENAI_API_KEY\') \\x7d\\x7d"',
    "escaped_linebreak": 'description: "{\\\n  { env_var(\'X\') }}"',
    "unicode_braces": 'description: "\\u007b\\u007b env_var(\'X\') \\u007d\\u007d"',
    "percent_block": 'description: "\\x7b\\x25 do run_query(\'x\') \\x25\\x7d"',
    "subst": "description: ${env:OPENAI_API_KEY}",
    "subst_quoted": 'description: "${env:OPENAI_API_KEY}"',
    "decoded_pii": 'description: "\\x73ubmitted_by"',
    "square": 'description: "[[ x ]]"',
}


@pytest.mark.parametrize("key", sorted(YAML_ESCAPES))
def test_yaml_decoded_strings_are_checked(key):
    yml = f"version: 2\nmodels:\n  - name: mart_status_counts\n    {YAML_ESCAPES[key]}\n"
    assert any(e.startswith("schema_yml") for e in G.static_errors(prop(schema_yml=yml), CONTRACT)), key
    yml2 = (f"version: 2\nmodels:\n  - name: mart_status_counts\n    columns:\n      - name: status\n"
            f"        {YAML_ESCAPES[key]}\n")
    assert any(e.startswith("schema_yml") for e in G.static_errors(prop(schema_yml=yml2), CONTRACT)), key


def _laughs(depth=8, fan=9):
    lines = ['a0: &a0 ["lol","lol","lol","lol","lol","lol","lol","lol","lol"]']
    for i in range(1, depth):
        lines.append(f"a{i}: &a{i} [" + ",".join([f"*a{i - 1}"] * fan) + "]")
    return "version: 2\nmodels:\n  - name: mart_status_counts\n    " + "\n".join(lines).replace("\n", "\n    ") + "\n"


def test_yaml_billion_laughs_rejected_quickly():
    import time
    t = time.monotonic()
    errs = G.static_errors(prop(schema_yml=_laughs()), CONTRACT)
    assert time.monotonic() - t < 2.0
    assert any("anchors" in e for e in errs)


def test_yaml_anchor_without_alias_and_tags_rejected():
    base = "version: 2\nmodels:\n  - name: mart_status_counts\n    "
    for frag in ("description: &x hello", "description: !!binary aGk=", "description: !!set {a, b}",
                 "description: 2024-01-01", "description: !!python/object:os.system x"):
        assert any(e.startswith("schema_yml") for e in G.static_errors(prop(schema_yml=base + frag + "\n"), CONTRACT)), frag
    vals = base + "columns:\n      - name: status\n        tests:\n          - accepted_values:\n              values: [2024-01-01]\n"
    assert any(e.startswith("schema_yml") for e in G.static_errors(prop(schema_yml=vals), CONTRACT))


def test_yaml_size_and_depth_caps():
    big = "version: 2\nmodels:\n  - name: mart_status_counts\n    description: " + "x" * 70000 + "\n"
    assert any("too large" in e for e in G.static_errors(prop(schema_yml=big), CONTRACT))
    deep = "version: 2\nmodels:\n  - name: mart_status_counts\n    description: " + "[" * 50 + "]" * 50 + "\n"
    assert any("too deeply nested" in e for e in G.static_errors(prop(schema_yml=deep), CONTRACT))


def test_json_predicate_does_not_crash_the_guard():
    sql = "select x is json with unique keys as j from {{ ref('a') }}"
    errs = G.static_errors(prop(model(sql=sql)), CONTRACT)  # must not raise
    assert isinstance(errs, list)


def test_unexpected_guard_exception_becomes_value_free_error(monkeypatch):
    import agents.gold.sql_guard as GG

    def boom(*a, **k):
        raise AttributeError("secret-value-123")
    monkeypatch.setattr(GG, "_ast_errors", boom)
    errs = G.static_errors(prop(model()), CONTRACT)
    assert errs and any("AttributeError" in e for e in errs) and not any("secret-value-123" in e for e in errs)
    monkeypatch.setattr(G, "_yaml_errors", boom)
    errs = G.static_errors(prop(schema_yml="version: 2\n"), CONTRACT)
    assert any("AttributeError" in e for e in errs) and not any("secret-value-123" in e for e in errs)


def test_substitution_toggle_shares_one_lock():
    import agents.evidence.tools as T
    import pipeline.common.spark as PS
    assert T.no_variable_substitution is PS.no_variable_substitution


def test_description_substitution_rejected():
    assert any("description" in e for e in G.static_errors(prop(model(description="${env:K}")), CONTRACT))


def test_description_with_jinja_rejected():
    for d in ("{{ env_var('K') }}", "x {% if 1 %}", "{# c #}"):
        assert any("description" in e for e in G.static_errors(prop(model(description=d)), CONTRACT))


def test_yaml_description_with_jinja_rejected():
    yml = "version: 2\nmodels:\n  - name: mart_status_counts\n    description: \"{{ env_var('K') }}\"\n"
    assert any(e.startswith("schema_yml") for e in G.static_errors(prop(schema_yml=yml), CONTRACT))


def test_built_output_columns_checked_for_pii(silver, cfg_settings):
    sneaky = model("mart_sneaky", "select status as Requester_Name2 from " + S)  # passes static checks
    # a PII-named OUTPUT column slipping past the static layer is caught after the build
    assert G._output_pii(["ticket_id", "SUBMITTED_BY"], G.pii_names(CONTRACT)) == ["SUBMITTED_BY"]
    assert G._output_pii(["ticket_id"], G.pii_names(CONTRACT)) == []
    assert G.static_errors(prop(sneaky), CONTRACT) == []
    pii = G.pii_names(CONTRACT) + ["requester_name2"]  # pretend the contract named it: Postgres folds case
    errs = G._dbt_errors(prop(sneaky), cfg_settings, {"mart_sneaky": "mart_sneaky"}, pii)
    assert any("mart_sneaky" in e and "PII" in e for e in errs), errs
    assert list_tables(cfg_settings, "gold_proposal") == []


def test_proposals_not_built_by_a_plain_dbt_build(silver, cfg_settings):
    from pipeline.orchestration.dbt_runner import run_dbt
    ws = cfg_settings.dbt_dir / "models" / "proposals"
    ws.mkdir(parents=True, exist_ok=True)
    try:
        (ws / "leftover_probe.sql").write_text("select status from " + S)
        run_dbt(cfg_settings, ["build", "--select", "leftover_probe"])
        assert "leftover_probe" not in list_tables(cfg_settings, "gold_proposal")
        assert "leftover_probe" not in list_tables(cfg_settings, "gold")
    finally:
        shutil.rmtree(ws, ignore_errors=True)


def test_validator_accepts_ref_source_and_with(spec):
    sql = "with a as (select 1 as x) select x from a join {{ ref('dim_vendor') }} v on 1=1"
    assert G.static_errors(prop(model(sql=sql)), CONTRACT) == []


def test_validator_model_names(spec):
    for name in ("../evil", "a/b", "A_b", "1abc", "a" * 64, "", "a b", "a\n", "a.b"):
        assert any("model name" in e for e in errs_for(spec, model(name=name))), name
    assert not any("model name" in e for e in errs_for(spec, model(name="a" * 63)))
    errs = errs_for(spec, model(), model())
    assert any("duplicate" in e for e in errs)


def test_validator_schema_yml(spec):
    assert any("YAML" in e for e in errs_for(spec, schema_yml="models: [unclosed"))
    assert any("unknown model" in e for e in errs_for(spec, schema_yml="version: 2\nmodels:\n  - name: other\n"))
    assert any("top-level" in e for e in errs_for(spec, schema_yml="version: 2\nsources:\n  - name: x\n"))
    ok = "version: 2\nmodels:\n  - name: mart_status_counts\n    columns:\n      - name: status\n        tests: [not_null]\n"
    assert not any("YAML" in e or "top-level" in e or "unknown model" in e for e in errs_for(spec, schema_yml=ok))


def test_errors_are_value_free(spec):
    secret = "Jane Doe 555-1212"
    errs = errs_for(spec, model(sql=f"select '{secret}' as a from silver.tickets where submitted_by = '{secret}'"))
    assert errs and not any(secret in e or "555" in e for e in errs)


# ---- dbt build on fixture silver ----

@pytest.fixture(scope="module")
def silver(spark, settings):
    write_fixture_silver(spark, settings)


def test_validator_runs_dbt_build(silver, cfg_settings, spec):
    yml = ("version: 2\nmodels:\n  - name: mart_status_counts\n    columns:\n      - name: status\n"
           "        tests: [not_null]\n")
    second = model("mart_status_top", "select status from {{ ref('mart_status_counts') }} order by n desc limit 1")
    assert spec.validate(prop(model(), second, schema_yml=yml)) == []
    proposals = cfg_settings.dbt_dir / "models" / "proposals"
    assert not proposals.exists()
    assert list_tables(cfg_settings, "gold_proposal") == []  # trial tables dropped


def test_validate_proposal_takes_no_spark(silver, cfg_settings):
    assert G.validate_proposal(prop(), cfg_settings) == []


def test_validation_leaves_no_proposal_tables(silver, cfg_settings):
    bad = model("bad_model", "select no_such_col_xyz from {{ source('silver','tickets') }}")
    for p, ok in ((prop(), True), (prop(model(), bad), False)):
        errs = G.validate_proposal(p, cfg_settings)
        assert (errs == []) is ok, errs
        assert list_tables(cfg_settings, "gold_proposal") == []


def test_validation_fails_closed_when_cleanup_fails(silver, cfg_settings, monkeypatch):
    real = G.reset_schema
    calls = []

    def flaky(settings, schema):
        calls.append(schema)
        if len(calls) > 1:  # the cleanup after the build
            raise RuntimeError("cleanup-secret")
        real(settings, schema)
    monkeypatch.setattr(G, "reset_schema", flaky)
    errs = G.validate_proposal(prop(), cfg_settings)
    assert errs and not any("cleanup-secret" in e for e in errs), errs
    assert calls == ["gold_proposal", "gold_proposal"]
    real(cfg_settings, "gold_proposal")


def test_proposal_build_cannot_touch_gold(silver, cfg_settings):
    yml = ("version: 2\nmodels:\n  - name: mart_status_counts\n    config:\n"
           "      post_hook: \"drop table gold.fct_tickets\"\n")
    errs = G.validate_proposal(prop(schema_yml=yml), cfg_settings)
    assert any("config" in e for e in errs), errs
    conn = connect(cfg_settings, "dbt_proposal")
    try:
        with pytest.raises(psycopg2.errors.InsufficientPrivilege):
            with conn.cursor() as cur:
                cur.execute("create table gold.evil (a int)")
    finally:
        conn.rollback()
        conn.close()
    assert "evil" not in list_tables(cfg_settings, "gold")


def test_failed_dbt_build_is_value_free_error_and_cleans_up(silver, cfg_settings, spec):
    bad = model("bad_model", "select no_such_col_xyz from {{ source('silver','tickets') }}")
    errs = spec.validate(prop(bad))
    assert errs and any("bad_model" in e for e in errs)
    assert not any("no_such_col_xyz" in e for e in errs)
    assert not (cfg_settings.dbt_dir / "models" / "proposals").exists()


def test_failing_dbt_test_names_the_node(silver, spec):
    yml = ("version: 2\nmodels:\n  - name: mart_dupes\n    columns:\n      - name: status\n        tests: [unique]\n")
    errs = spec.validate(prop(model("mart_dupes", "select status from {{ source('silver','tickets') }}"), schema_yml=yml))
    assert any("unique_mart_dupes_status" in e for e in errs)


def test_workspace_removed_even_if_dbt_raises(cfg_settings, monkeypatch):
    def boom(*a, **k):
        raise RuntimeError("kaboom")
    monkeypatch.setattr(G, "run_dbt", boom)
    errs = G.gold_spec(cfg_settings).validate(prop())
    assert errs and not (cfg_settings.dbt_dir / "models" / "proposals").exists()


def test_workspace_lock_serialises_validations(cfg_settings):
    with G._workspace(cfg_settings):
        with pytest.raises(G.WorkspaceBusy):
            with G._workspace(cfg_settings, wait=0):
                pass
    assert not (cfg_settings.dbt_dir / "models" / "proposals").exists()


# ---- promote ----

def test_promote_does_not_overwrite_existing_model(tmp_dbt):
    gold = tmp_dbt.dbt_dir / "models" / "gold"
    before = (gold / "dim_vendor.sql").read_text()
    p = prop(model("dim_vendor", "select status from {{ source('silver','tickets') }}"),
             model("mart_x", "select status from {{ ref('dim_vendor') }}"))
    paths = G.gold_spec(tmp_dbt).promote_decided(p, {"by": "alice"})
    assert (gold / "dim_vendor.sql").read_text() == before
    assert (gold / "agent_dim_vendor.sql").exists() and (gold / "mart_x.sql").exists()
    # internal ref follows the rename
    assert "ref('agent_dim_vendor')" in (gold / "mart_x.sql").read_text()
    assert "alice" in (gold / "agent_dim_vendor.sql").read_text()
    assert {x.name for x in paths if x.suffix == ".sql"} == {"agent_dim_vendor.sql", "mart_x.sql"}


def test_promote_rejects_when_prefixed_name_also_collides(tmp_dbt):
    gold = tmp_dbt.dbt_dir / "models" / "gold"
    (gold / "dim_x.sql").write_text("select 1")
    before = sorted(x.name for x in gold.iterdir())
    p = prop(model("fresh", GOOD_SQL), model("dim_x", GOOD_SQL))
    with pytest.raises(ValueError, match="dim_x"):
        G.gold_spec(tmp_dbt).promote_decided(p, {"by": "a"})
    assert sorted(x.name for x in gold.iterdir()) == before  # nothing partially written
    assert any("dim_x" in e and "agent_dim_x" in e for e in G.gold_spec(tmp_dbt).validate(p))


def test_promote_writes_separate_schema_file_never_clobbering_schema_yml(tmp_dbt):
    gold = tmp_dbt.dbt_dir / "models" / "gold"
    schema_before = (gold / "schema.yml").read_text()
    yml = "version: 2\nmodels:\n  - name: dim_vendor\n    columns:\n      - name: status\n        tests: [not_null]\n"
    p = prop(model("dim_vendor"), schema_yml=yml)
    paths = G.gold_spec(tmp_dbt).promote_decided(p, {"by": "a"})
    assert (gold / "schema.yml").read_text() == schema_before
    ymls = [x for x in paths if x.suffix == ".yml"]
    assert len(ymls) == 1 and ymls[0].name.startswith("schema_agent_") and ymls[0].parent == gold
    data = yaml.safe_load(ymls[0].read_text())
    assert data["models"][0]["name"] == "agent_dim_vendor"
    assert data["models"][0]["description"] == "Tickets per status"
    with pytest.raises(ValueError, match="dim_vendor"):  # same proposal again: both names taken, never overwrite
        G.gold_spec(tmp_dbt).promote_decided(p, {"by": "a"})


def test_promote_rejects_unsafe_proposal(tmp_dbt):
    with pytest.raises(ValueError):
        G.gold_spec(tmp_dbt).promote_decided(prop(model("../x")), {"by": "a"})
    with pytest.raises(ValueError):
        G.gold_spec(tmp_dbt).promote_decided(prop(model(sql="drop table x")), {"by": "a"})


def test_render_lists_collisions(tmp_dbt):
    (tmp_dbt.dbt_dir / "models" / "gold" / "dim_x.sql").write_text("select 1")
    p = prop(model("dim_vendor"), model("dim_x"), model("fresh"))
    suffix, text = G.gold_spec(tmp_dbt).render_artifact(p)
    assert suffix == "md"
    assert "Name collisions" in text
    assert "dim_vendor" in text and "agent_dim_vendor" in text
    assert "REJECTED" in text and "dim_x" in text
    assert "fresh" in text and GOOD_SQL in text
    _, clean = G.gold_spec(tmp_dbt).render_artifact(prop(model("fresh")))
    assert "No name collisions" in clean


# ---- plumbing ----

def test_lazy_spark_not_started_by_spec_promote_render(tmp_dbt, monkeypatch):
    import pipeline.common.spark as S

    def boom(*a, **k):
        raise AssertionError("Spark started")
    monkeypatch.setattr(S, "get_spark", boom)
    spec = G.gold_spec(tmp_dbt)
    spec.render_artifact(prop())
    spec.promote_decided(prop(model("zzz_new")), {"by": "c"})


def test_spec_builds_without_contract(settings, tmp_path):
    G.gold_spec(dataclasses.replace(settings, config_dir=tmp_path / "nope", agent_config_dir=tmp_path / "nope"))


def test_registered_and_context_matches_prompt(spark, silver, cfg_settings, monkeypatch):
    assert AGENT_SPECS["gold"] is G.gold_spec
    save_contract(CONTRACT.model_copy(update={"columns": [col("ticket_id"), col("assigned_to", sensitivity="pii")]}),
                  cfg_settings.config_dir / "silver_schema.yml")  # PII column must exist in the fixture silver
    ctx = G.gold_spec(cfg_settings).build_context()
    assert "assigned_to" not in ctx["silver_columns"] and "ticket_id: text" in ctx["silver_columns"]
    assert sorted(ctx) == sorted(prompt_tokens("gold", "generate"))
    assert "profile" in ctx
    render(load_prompt("gold", "generate"), **ctx)
    spark.catalog.dropTempView("bronze_agent")
    spark.catalog.dropTempView("silver_src")  # a lingering JDBC temp view breaks catalog.listTables(db)


def test_prompt_snapshot():
    ctx = {"profile": '{"row_count": 100}', "contract": "version: 1\n", "silver_columns": "status: text\n",
           "existing_models": "dim_vendor: select 1\n", "domain": "# Domain\n",
           "output_schema": json.dumps(G.GoldProposal.model_json_schema(), indent=2)}
    assert sorted(ctx) == sorted(prompt_tokens("gold", "generate"))
    assert_snapshot("gold_generate", render(load_prompt("gold", "generate"), **ctx))


def test_domain_md_has_headings_only():
    from pathlib import Path
    text = (Path(G.__file__).resolve().parents[2] / "config" / "human" / "domain.md").read_text()
    assert "## Users" in text and "## Decisions" in text


def test_database_blocks_whole_row_proposal_even_if_guard_misses(silver, cfg_settings, monkeypatch):
    """Defence in depth: with the static guard switched off, the F1 payload (every silver column,
    PII included, as JSON under an innocent name) still fails, because dbt_proposal holds SELECT
    only on the non-PII silver columns."""
    monkeypatch.setattr(G, "sql_errors", lambda *a, **k: [])
    seen = []
    real = G.run_dbt

    def spy(*a, **k):
        res = real(*a, **k)
        seen.append(res)
        return res
    monkeypatch.setattr(G, "run_dbt", spy)
    sneaky = model("mart_row_dump", "select t.jsonb_agg as x from {{ source('silver','tickets') }} t")
    assert G.static_errors(prop(sneaky), CONTRACT) == []  # the guard is really bypassed
    errs = G.validate_proposal(prop(sneaky), cfg_settings)
    assert any("mart_row_dump" in e for e in errs), errs
    assert seen and not seen[-1].success
    assert any("permission denied" in f.lower() for f in seen[-1].failures), seen[-1].failures
    assert list_tables(cfg_settings, "gold_proposal") == []


def test_prompt_lists_only_columns_dbt_proposal_can_read(silver, cfg_settings):
    """The prompt must not offer silver columns outside dbt_proposal's column grants (a proposal
    using one would only fail the build with a permission error)."""
    def admin(stmt):
        conn = connect(cfg_settings)
        try:
            with conn.cursor() as cur:
                cur.execute(stmt)
            conn.commit()
        finally:
            conn.close()
    admin("revoke select (urgency_signal) on silver.tickets from dbt_proposal")
    try:
        listed = G._silver_columns(cfg_settings, [])
        assert "urgency_signal" not in listed and "status: text" in listed
        assert "assigned_to" not in listed  # never granted by the fixture either
    finally:
        admin("grant select (urgency_signal) on silver.tickets to dbt_proposal")
