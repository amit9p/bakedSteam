
# Databricks notebook source
# MAGIC %md
# MAGIC # HE common data model: claims-only reference demo (DRAFT)
# MAGIC
# MAGIC **What this shows.** One EM claims file comes in once. It is loaded as it is, turned into the claim tables of the common model, checked, and sent out in two shapes: one for Retro and one for QI (HEDIS).
# MAGIC
# MAGIC **What it is not.** All data here is made up by the code below. No client data is used. Column names are plain names, not the names in the product specs. Member and enrollment data for QI is out of scope, because the EM claims file does not carry it.
# MAGIC
# MAGIC | Step | What happens | Tables written |
# MAGIC |---|---|---|
# MAGIC | 1 | Make a test EM claims file | none |
# MAGIC | 2 | Ingest: load the file as it is | `bronze_em_claims_raw` |
# MAGIC | 3 | Transform: fill the common model | `cdm_member_on_claim`, `cdm_provider`, `cdm_claim_header`, `cdm_claim_line`, `cdm_claim_diagnosis`, `cdm_claim_procedure` |
# MAGIC | 4 | Check quality | `dq_results` |
# MAGIC | 5 | Distribute: one output per product | `out_retro_claims_data`, `out_qi_visit_in` |
# MAGIC | 6 | Summary and lineage | none |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Settings
# MAGIC Every table is written to your own schema with the prefix `he_demo_`, so nothing else is touched.

# COMMAND ----------

CATALOG = "ai_engineering_dev_catalog_1688890232235261"
SCHEMA = "amit_prasad"
PREFIX = "he_demo_"

N_MEMBERS = 20
N_CLAIMS = 60
SEED = 42


def tbl(name):
    """Full table name in Unity Catalog."""
    if CATALOG:
        return f"{CATALOG}.{SCHEMA}.{PREFIX}{name}"
    return f"{PREFIX}{name}"


def save(df, name):
    """Write a table, replacing it if it exists, and return its row count."""
    full = tbl(name)
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(full)
    n = spark.table(full).count()
    print(f"{full}: {n} rows")
    return n

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1. Make a test EM claims file
# MAGIC
# MAGIC The EM claims file is one file. Each line starts with a record type. This demo uses six of them:
# MAGIC
# MAGIC | Record | Holds |
# MAGIC |---|---|
# MAGIC | 100 | Billing provider |
# MAGIC | 150 | The member on the claim |
# MAGIC | 20P / 20I | Claim header: professional or institutional |
# MAGIC | 40P / 40I | Service lines: professional or institutional |
# MAGIC
# MAGIC The payment records (310, 431) are left out. Not every client may send them.
# MAGIC
# MAGIC Three bad records are added on purpose, so the quality checks in step 4 have something to find.

# COMMAND ----------

import random
from datetime import date, timedelta

random.seed(SEED)

FIRST = ["Maria", "John", "Asha", "David", "Lin", "Omar", "Sara", "Peter", "Nina", "Carlos"]
LAST = ["Lopez", "Smith", "Patel", "Brown", "Chen", "Haddad", "Novak", "Jones", "Rossi", "Diaz"]
DIAG = ["E119", "I10", "J449", "N183", "F329", "E785", "I509", "M545", "K219", "Z0000"]
CPT = ["99213", "99214", "93000", "80053", "36415", "99232", "71046", "85025"]
REV = ["0120", "0250", "0300", "0450", "0730"]
POS = ["11", "22", "23"]
BILL_TYPE = ["111", "131"]


def ymd(d):
    return d.strftime("%Y%m%d")


members = []
for i in range(1, N_MEMBERS + 1):
    dob = date(1940, 1, 1) + timedelta(days=random.randint(0, 9000))
    members.append({
        "member_id": f"M{i:04d}",
        "last": random.choice(LAST),
        "first": random.choice(FIRST),
        "dob": ymd(dob),
        "gender": random.choice(["M", "F"]),
        "medicare_number": f"TEST{i:07d}",
    })

providers = [{"npi": f"199900{i:04d}", "name": f"Test Clinic {i}", "tax_id": f"TAX{i:06d}
