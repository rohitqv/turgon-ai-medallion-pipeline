import re
import uuid

import pytest

from pipeline.common.meta import (
    RunLog,
    ensure_meta_tables,
    last_run_stats,
    new_run_id,
    table_version,
)


def test_run_id_format():
    assert re.match(r"^\d{8}T\d{6}Z-[0-9a-f]{6}$", new_run_id())


def test_stage_logs_success(spark):
    ensure_meta_tables(spark)
    run_id = new_run_id()
    with RunLog(spark, run_id).stage("t2_ok") as st:
        st.rows_out = 5
        st.delta_versions = {"bronze.tickets": 3}
    rows = spark.table("meta.pipeline_runs").where(f"run_id = '{run_id}'").collect()
    assert len(rows) == 1
    assert rows[0].status == "success"
    assert rows[0].rows_out == 5
    assert rows[0].delta_versions == {"bronze.tickets": 3}
    stats = last_run_stats(spark, "t2_ok")
    assert stats["rows_out"] == 5 and stats["run_id"] == run_id


def test_stage_logs_failure_and_reraises(spark):
    ensure_meta_tables(spark)
    run_id = new_run_id()
    with pytest.raises(ValueError, match="boom"):
        with RunLog(spark, run_id).stage("t2_fail"):
            raise ValueError("boom")
    rows = spark.table("meta.pipeline_runs").where(f"run_id = '{run_id}'").collect()
    assert len(rows) == 1
    assert rows[0].status == "failed"
    assert "boom" in rows[0].message
    assert last_run_stats(spark, "t2_fail") is None


def test_table_version_increments(spark):
    ensure_meta_tables(spark)
    name = f"meta.t2_v_{uuid.uuid4().hex[:8]}"
    df = spark.createDataFrame([(1,)], "id INT")
    df.write.format("delta").mode("append").saveAsTable(name)
    df.write.format("delta").mode("append").saveAsTable(name)
    assert table_version(spark, name) == 1


def test_failure_message_truncated(spark):
    ensure_meta_tables(spark)
    run_id = new_run_id()
    with pytest.raises(RuntimeError):
        with RunLog(spark, run_id).stage("t2_trunc"):
            raise RuntimeError("x\n" * 1000)
    msg = spark.table("meta.pipeline_runs").where(f"run_id = '{run_id}'").first().message
    assert len(msg) <= 300 + len("RuntimeError") + 2
    assert "\n" not in msg


def test_failure_write_error_keeps_original_exception(spark, monkeypatch):
    log = RunLog(spark, new_run_id())

    def bad_write(*a, **k):
        raise OSError("write failed")

    monkeypatch.setattr(log, "_write", bad_write)
    with pytest.raises(ValueError, match="orig"):
        with log.stage("t2_keep"):
            raise ValueError("orig")
