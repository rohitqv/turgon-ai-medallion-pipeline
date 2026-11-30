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
