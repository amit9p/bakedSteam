SELECT 'em_layout' AS table_name, COUNT(*) AS row_count
FROM ai_engineering_dev_catalog_1688890232235261.amit_prasad.he_v4_em_layout
UNION ALL
SELECT 'em_inbound_map', COUNT(*)
FROM ai_engineering_dev_catalog_1688890232235261.amit_prasad.he_v4_em_inbound_map
