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
    monkeypatch.setattr(ps, "configure_spark_with_delta_pip", lambda b, **kw: b)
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
