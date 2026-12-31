CATALOG = "ai_engineering_dev_catalog_1688890232235261"
SCHEMA = "amit_prasad"
DELETE_PREFIXES = ["he_demo_", "he_v4_", "he_v5_", "he_v6_"]

names = [r["tableName"] for r in spark.sql(f"SHOW TABLES IN {CATALOG}.{SCHEMA}").collect()]
to_delete = sorted(n for n in names if any(n.startswith(p) for p in DELETE_PREFIXES))
to_keep = sorted(n for n in names if n not in to_delete)

print("WILL DELETE:", len(to_delete))
for n in to_delete:
    print("   ", n)
print("WILL KEEP:", len(to_keep))
for n in to_keep:
    print("   ", n)



for n in to_delete:
    spark.sql(f"DROP TABLE IF EXISTS {CATALOG}.{SCHEMA}.{n}")
    print("deleted", n)
