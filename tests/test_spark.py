def test_delta_roundtrip_and_schemas(spark):
    schemas = {r[0] for r in spark.sql("SHOW SCHEMAS").collect()}
    assert {"bronze", "silver", "gold", "meta"} <= schemas

    df = spark.createDataFrame([(1, "a"), (2, "b")], ["id", "v"])
    df.write.format("delta").mode("overwrite").saveAsTable("meta.smoke")
    assert spark.table("meta.smoke").count() == 2

    assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
