SELECT 'em_layout' AS table_name, COUNT(*) AS row_count
FROM ai_engineering_dev_catalog_1688890232235261.amit_prasad.he_v4_em_layout
UNION ALL
SELECT 'em_inbound_map', COUNT(*)
FROM ai_engineering_dev_catalog_1688890232235261.amit_prasad.he_v4_em_inbound_map



for t in ["member", "provider", "enrollment"]:
    df = spark.table(tbl("cdm_" + t))
    counts = df.agg(*[F.countDistinct(F.col(f"`{c}`")).alias(c) for c in df.columns]).collect()[0].asDict()
    print(t, "rows:", df.count())
    for c, n in sorted(counts.items(), key=lambda x: -x[1]):
        if n > 0:
            print("   ", n, "different values:", c)
