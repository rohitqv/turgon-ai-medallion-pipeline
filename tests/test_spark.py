def test_delta_roundtrip_and_schemas(spark):
    schemas = {r[0] for r in spark.sql("SHOW SCHEMAS").collect()}
    assert {"bronze", "silver", "gold", "meta"} <= schemas

    df = spark.createDataFrame([(1, "a"), (2, "b")], ["id", "v"])
    df.write.format("delta").mode("overwrite").saveAsTable("meta.smoke")
    assert spark.table("meta.smoke").count() == 2

    assert spark.conf.get("spark.sql.session.timeZone") == "UTC"


class _FakeBuilder:
    def __init__(self):
        self.conf = {}

    def __getattr__(self, name):
        if name in ("appName", "master", "enableHiveSupport"):
            return lambda *a: self
        raise AttributeError(name)

    def config(self, k, v):
        self.conf[k] = v
        return self

    def getOrCreate(self):
        return self

    def sql(self, _):
        return None


def _conf_for(monkeypatch, settings, **kw):
    import pipeline.common.spark as ps

    fake = _FakeBuilder()
    monkeypatch.setattr(ps.SparkSession, "builder", fake, raising=False)
    ps.get_spark(settings, **kw)
    return fake.conf


def test_get_spark_defaults_unchanged_without_extra_conf(monkeypatch, settings):
    conf = _conf_for(monkeypatch, settings)
    assert conf["spark.sql.shuffle.partitions"] == "4"
    assert conf["spark.ui.enabled"] == "false"
    assert "spark.sql.adaptive.enabled" not in conf
    assert "spark.default.parallelism" not in conf


def test_get_spark_extra_conf_overrides(monkeypatch, settings):
    conf = _conf_for(monkeypatch, settings, extra_conf={"spark.sql.shuffle.partitions": "1"})
    assert conf["spark.sql.shuffle.partitions"] == "1"


def test_jvm_timezone_is_utc(monkeypatch, settings):
    conf = _conf_for(monkeypatch, settings)
    for key in ("spark.driver.extraJavaOptions", "spark.executor.extraJavaOptions"):
        assert "-Duser.timezone=UTC" in conf[key], key
    assert "-Dderby.system.home=" in conf["spark.driver.extraJavaOptions"]


def test_quiet_console(monkeypatch, settings):
    import pipeline.common.spark as ps

    conf = _conf_for(monkeypatch, settings)
    assert ps.LOG4J_CONFIG.is_file()
    assert f"-Dlog4j2.configurationFile={ps.LOG4J_CONFIG.resolve().as_uri()}" in conf["spark.driver.extraJavaOptions"]
    assert conf["spark.ui.showConsoleProgress"] == "false"


def _jars_dir(tmp_path, recorded):
    d = tmp_path / "jars"
    d.mkdir()
    (d / "b.jar").write_bytes(b"")
    (d / "a.jar").write_bytes(b"")
    (d / "packages.txt").write_text("\n".join(recorded) + "\n")
    return d


def test_baked_jars_load_from_disk(monkeypatch, settings, tmp_path):
    from pipeline.common.spark_jars import packages

    d = _jars_dir(tmp_path, packages())
    monkeypatch.setenv("SPARK_JARS_DIR", str(d))
    conf = _conf_for(monkeypatch, settings)
    assert conf["spark.jars"] == f"{d / 'a.jar'},{d / 'b.jar'}"
    assert "spark.jars.packages" not in conf


def test_stale_or_missing_jars_fall_back_to_resolving(monkeypatch, settings, tmp_path):
    from pipeline.common.spark_jars import packages

    wanted = packages()
    assert wanted[0].startswith("io.delta:delta-spark_2.12:") and "org.postgresql:postgresql:42.7.4" in wanted
    stale = _jars_dir(tmp_path, ["io.delta:delta-spark_2.12:0.0.1", *wanted[1:]])
    for env in (str(stale), str(tmp_path / "absent"), None):
        if env is None:
            monkeypatch.delenv("SPARK_JARS_DIR", raising=False)
        else:
            monkeypatch.setenv("SPARK_JARS_DIR", env)
        conf = _conf_for(monkeypatch, settings)
        assert conf["spark.jars.packages"] == ",".join(wanted), env
        assert "spark.jars" not in conf
