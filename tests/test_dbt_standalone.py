import os
import subprocess

from gold_fixture import write_fixture_silver
from pipeline.common.db import list_tables, connect


def test_dbt_build_runs_from_shell(spark, settings, tmp_path):
    write_fixture_silver(spark, settings)
    pg = settings.pg
    env = {
        **os.environ,
        "DBT_PG_HOST": pg.host, "DBT_PG_PORT": str(pg.port), "DBT_PG_DB": pg.db,
        "DBT_PG_GOLD_PASSWORD": pg.passwords["dbt_gold"],
        "DBT_PG_PROPOSAL_PASSWORD": pg.passwords["dbt_proposal"],
    }
    d = str(settings.dbt_dir)
    seed = subprocess.run(["dbt", "seed", "--project-dir", d, "--profiles-dir", d,
                           "--target-path", str(tmp_path / "t"), "--log-path", str(tmp_path / "l")],
                          env=env, capture_output=True, text=True)
    assert seed.returncode == 0, seed.stdout + seed.stderr
    res = subprocess.run(["dbt", "build", "--project-dir", d, "--profiles-dir", d,
                          "--target-path", str(tmp_path / "t"), "--log-path", str(tmp_path / "l")],
                         env=env, capture_output=True, text=True)
    assert res.returncode == 0, res.stdout + res.stderr
    assert "fct_tickets" in list_tables(settings, "gold")
    conn = connect(settings)
    try:
        with conn.cursor() as cur:
            cur.execute("select has_database_privilege('dbt_gold', current_database(), 'CREATE')")
            assert cur.fetchone() == (False,)
    finally:
        conn.close()


def _debug(settings, tmp_path, target, **overrides):
    """`dbt debug` with only the PG_* names .env sets (no DBT_PG_*), as in `make dbt`."""
    pg = settings.pg
    env = {k: v for k, v in os.environ.items() if not k.startswith("DBT_PG_")}
    env.update({"PG_HOST": pg.host, "PG_PORT": str(pg.port), "PG_DB": pg.db,
                "PG_DBT_GOLD_PASSWORD": pg.passwords["dbt_gold"],
                "PG_DBT_PROPOSAL_PASSWORD": pg.passwords["dbt_proposal"], **overrides})
    d = str(settings.dbt_dir)
    return subprocess.run(["dbt", "debug", "--connection", "--project-dir", d, "--profiles-dir", d, "--target", target,
                           "--log-path", str(tmp_path / "l")], env=env, capture_output=True, text=True)


def test_profiles_fall_back_to_pg_env_names(settings, tmp_path):
    for target in ("prod", "proposal"):
        ok = _debug(settings, tmp_path, target)
        assert ok.returncode == 0 and f"database: {settings.pg.db}" in ok.stdout, ok.stdout + ok.stderr
    for target, key in (("prod", "PG_DBT_GOLD_PASSWORD"), ("proposal", "PG_DBT_PROPOSAL_PASSWORD"),
                        ("prod", "PG_DB")):
        bad = _debug(settings, tmp_path, target, **{key: "no_such_value_x"})
        assert bad.returncode != 0, (target, key)
