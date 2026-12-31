# Databricks notebook source
# MAGIC %md
# MAGIC # HE common data model: claims-only reference demo, version 3 (DRAFT)
# MAGIC
# MAGIC **What this shows.** One EM claims file comes in once. It is loaded as it is, turned into the claim tables of the common model, checked, and sent out as one output each for Retro, QI (HEDIS) and EM.
# MAGIC
# MAGIC **What is new in version 3.** The mappings are not written inside the code. They sit in two tables that anyone can open and read. The code only follows them. Claims that fail a quality rule are held back and do not reach the outputs.
# MAGIC
# MAGIC **What it is not.** All data here is made up by the code below. No client data is used. Column names are plain names, not the names in the product specs. Member and enrollment data for QI is out of scope, because the EM claims file does not carry it.
# MAGIC
# MAGIC | Step | What happens | Tables written |
# MAGIC |---|---|---|
# MAGIC | 1 | The mappings | `map_inbound`, `map_tables`, `map_outbound`, `map_outputs` |
# MAGIC | 2 | Make a test EM claims file and load it as it is | `bronze_em_claims_raw` |
# MAGIC | 3 | Load job: bronze and the inbound mapping fill the common model | six `cdm_` tables |
# MAGIC | 4 | Quality checks, and hold back claims that fail | `dq_results`, `cdm_claim_dq_status` |
# MAGIC | 5 | Output job: the common model and the outbound mapping fill the outputs | `out_retro_claims_data`, `out_qi_visit_in`, `out_em_claims` |
# MAGIC | 6 | One claim followed through | none |
# MAGIC | 7 | Picture of the run | none |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Settings
# MAGIC Every table is written to your own schema with the prefix `he_demo_`, so nothing else is touched.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import Window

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
# MAGIC ## Step 1. The mappings
# MAGIC
# MAGIC This step is the design. Everything after it only follows these tables.
# MAGIC
# MAGIC | Table | What one row says |
# MAGIC |---|---|
# MAGIC | `map_inbound` | This field of this record in the source file goes to this column of this model table, using this rule |
# MAGIC | `map_tables` | How each model table is put together |
# MAGIC | `map_outbound` | This column of this product output comes from this column of this model table, using this rule |
# MAGIC | `map_outputs` | What one row of each product output stands for |
# MAGIC
# MAGIC **Inbound rules:** `copy`, `date` (CCYYMMDD text to a date), `int`, `decimal`, `constant` (a fixed value), `line_no` (the line number in the file), `slot` (one of several repeating slots that become rows).
# MAGIC
# MAGIC **Inbound roles:** `row` (this record makes the rows of the table), `lookup` (this record adds a column to those rows, matched on claim id), `key` (the key kept on every row when slots become rows).
# MAGIC
# MAGIC **Outbound rules:** `copy`, `first_filled` (this column, or another one when it is empty), `join_list` (all codes of the claim joined into one text field), `slot` (the code at one position).
# MAGIC
# MAGIC To add a field or rename one, change a row here. The code below does not change.

# COMMAND ----------

SRC = "EM"

inbound = [
    # (record, field_no, source_field, model_table, model_column, rule, rule_arg, role)
    ("150", 2, "member id", "member_on_claim", "member_id", "copy", None, "row"),
    ("150", 3, "last name", "member_on_claim", "last_name", "copy", None, "row"),
    ("150", 4, "first name", "member_on_claim", "first_name", "copy", None, "row"),
    ("150", 5, "date of birth", "member_on_claim", "date_of_birth", "date", None, "row"),
    ("150", 5, "date of birth", "member_on_claim", "date_of_birth_as_sent", "copy", None, "row"),
    ("150", 6, "gender", "member_on_claim", "gender", "copy", None, "row"),
    ("150", 7, "medicare number", "member_on_claim", "medicare_number", "copy", None, "row"),

    ("100", 2, "billing provider npi", "provider", "provider_npi", "copy", None, "row"),
    ("100", 3, "billing provider name", "provider", "provider_name", "copy", None, "row"),
    ("100", 4, "billing provider tax id", "provider", "provider_tax_id", "copy", None, "row"),
    ("20P", 6, "rendering provider npi", "provider", "provider_npi", "copy", None, "row"),
    ("20I", 6, "rendering provider npi", "provider", "provider_npi", "copy", None, "row"),

    ("20P", 1, "claim number", "claim_header", "claim_id", "copy", None, "row"),
    ("150", 2, "member id", "claim_header", "member_id", "copy", None, "lookup"),
    ("20P", None, "(fixed value)", "claim_header", "claim_type", "constant", "P", "row"),
    ("20P", 2, "service from date", "claim_header", "service_from_date", "date", None, "row"),
    ("20P", 3, "service to date", "claim_header", "service_to_date", "date", None, "row"),
    ("20P", 4, "place of service", "claim_header", "place_of_service", "copy", None, "row"),
    ("20I", 4, "bill type", "claim_header", "bill_type", "copy", None, "row"),
    ("20P", 5, "total charge", "claim_header", "total_charge", "decimal", None, "row"),
    ("100", 2, "billing provider npi", "claim_header", "billing_provider_npi", "copy", None, "lookup"),
    ("20P", 6, "rendering provider npi", "claim_header", "rendering_provider_npi", "copy", None, "row"),
    ("20I", 1, "claim number", "claim_header", "claim_id", "copy", None, "row"),
    ("20I", None, "(fixed value)", "claim_header", "claim_type", "constant", "I", "row"),
    ("20I", 2, "service from date", "claim_header", "service_from_date", "date", None, "row"),
    ("20I", 3, "service to date", "claim_header", "service_to_date", "date", None, "row"),
    ("20I", 5, "total charge", "claim_header", "total_charge", "decimal", None, "row"),
    ("20I", 6, "rendering provider npi", "claim_header", "rendering_provider_npi", "copy", None, "row"),

    ("40P", None, "(line number in the file)", "claim_line", "file_line_no", "line_no", None, "row"),
    ("40P", 1, "claim number", "claim_line", "claim_id", "copy", None, "row"),
    ("40P", 2, "service line number", "claim_line", "claim_line_number", "int", None, "row"),
    ("40I", 3, "revenue code", "claim_line", "revenue_code", "copy", None, "row"),
    ("40P", 3, "procedure code", "claim_line", "procedure_code", "copy", None, "row"),
    ("40P", 4, "modifier", "claim_line", "modifier", "copy", None, "row"),
    ("40P", 5, "service date", "claim_line", "service_date", "date", None, "row"),
    ("40P", 6, "units", "claim_line", "units", "int", None, "row"),
    ("40P", 7, "line charge", "claim_line", "line_charge", "decimal", None, "row"),
    ("40I", None, "(line number in the file)", "claim_line", "file_line_no", "line_no", None, "row"),
    ("40I", 1, "claim number", "claim_line", "claim_id", "copy", None, "row"),
    ("40I", 2, "service line number", "claim_line", "claim_line_number", "int", None, "row"),
    ("40I", 4, "procedure code", "claim_line", "procedure_code", "copy", None, "row"),
    ("40I", 5, "service date", "claim_line", "service_date", "date", None, "row"),
    ("40I", 6, "units", "claim_line", "units", "int", None, "row"),
    ("40I", 7, "line charge", "claim_line", "line_charge", "decimal", None, "row"),

    ("20P", 1, "claim number", "claim_diagnosis", "claim_id", "copy", None, "key"),
    ("20P", 7, "diagnosis slot 1", "claim_diagnosis", "diagnosis_code", "slot", "1", "row"),
    ("20P", 8, "diagnosis slot 2", "claim_diagnosis", "diagnosis_code", "slot", "2", "row"),
    ("20P", 9, "diagnosis slot 3", "claim_diagnosis", "diagnosis_code", "slot", "3", "row"),
    ("20P", 10, "diagnosis slot 4", "claim_diagnosis", "diagnosis_code", "slot", "4", "row"),
    ("20I", 1, "claim number", "claim_diagnosis", "claim_id", "copy", None, "key"),
    ("20I", 7, "diagnosis slot 1", "claim_diagnosis", "diagnosis_code", "slot", "1", "row"),
    ("20I", 8, "diagnosis slot 2", "claim_diagnosis", "diagnosis_code", "slot", "2", "row"),
    ("20I", 9, "diagnosis slot 3", "claim_diagnosis", "diagnosis_code", "slot", "3", "row"),
    ("20I", 10, "diagnosis slot 4", "claim_diagnosis", "diagnosis_code", "slot", "4", "row"),
]
inbound_rows = [(i + 1, SRC) + r for i, r in enumerate(inbound)]
save(
    spark.createDataFrame(
        inbound_rows,
        "seq INT, source_system STRING, record_type STRING, field_no INT, source_field STRING, "
        "model_table STRING, model_column STRING, rule STRING, rule_arg STRING, role STRING",
    ),
    "map_inbound",
)

tables = [
    # (model_table, builder, dedupe_key, merge_key, sequence_column, note)
    ("member_on_claim", "standard", "member_id,date_of_birth_as_sent", None, None, "One row per member as written on a claim"),
    ("provider", "standard", None, "provider_npi", None, "One row per provider. Billing and rendering providers merged on NPI"),
    ("claim_header", "standard", None, None, None, "One row per claim"),
    ("claim_line", "standard", None, None, None, "One row per service line"),
    ("claim_diagnosis", "slots_to_rows", None, None, "diagnosis_sequence", "One row per diagnosis code. Slots become rows"),
    ("claim_procedure", "from_claim_line", None, None, "procedure_sequence", "One row per procedure code. Built from claim_line"),
]
save(
    spark.createDataFrame(
        [(i + 1,) + t for i, t in enumerate(tables)],
        "seq INT, model_table STRING, builder STRING, dedupe_key STRING, merge_key STRING, "
        "sequence_column STRING, note STRING",
    ),
    "map_tables",
)

outputs = [
    # (product, output_table, one_row_per, only_good_claims)
    ("Retro", "out_retro_claims_data", "claim_header", True),
    ("QI", "out_qi_visit_in", "claim_line", True),
    ("EM", "out_em_claims", "claim_line", True),
]
save(
    spark.createDataFrame(
        outputs, "product STRING, output_table STRING, one_row_per STRING, only_good_claims BOOLEAN"
    ),
    "map_outputs",
)

outbound = [
    # (output_table, output_column, model_table, model_column, rule, rule_arg)
    ("out_retro_claims_data", "member_id", "claim_header", "member_id", "copy", None),
    ("out_retro_claims_data", "claim_id", "claim_header", "claim_id", "copy", None),
    ("out_retro_claims_data", "from_date_of_service", "claim_header", "service_from_date", "copy", None),
    ("out_retro_claims_data", "through_date_of_service", "claim_header", "service_to_date", "copy", None),
    ("out_retro_claims_data", "bill_type_or_place_of_service", "claim_header", "bill_type", "first_filled", "place_of_service"),
    ("out_retro_claims_data", "diagnosis_codes", "claim_diagnosis", "diagnosis_code", "join_list", None),
    ("out_retro_claims_data", "procedure_codes", "claim_procedure", "procedure_code", "join_list", None),
    ("out_retro_claims_data", "rendering_provider_npi", "claim_header", "rendering_provider_npi", "copy", None),
    ("out_retro_claims_data", "claim_type", "claim_header", "claim_type", "copy", None),

    ("out_qi_visit_in", "member_id", "claim_header", "member_id", "copy", None),
    ("out_qi_visit_in", "claim_id", "claim_line", "claim_id", "copy", None),
    ("out_qi_visit_in", "claim_line_number", "claim_line", "claim_line_number", "copy", None),
    ("out_qi_visit_in", "date_of_service", "claim_line", "service_date", "copy", None),
    ("out_qi_visit_in", "place_of_service", "claim_header", "place_of_service", "copy", None),
    ("out_qi_visit_in", "bill_type", "claim_header", "bill_type", "copy", None),
    ("out_qi_visit_in", "revenue_code", "claim_line", "revenue_code", "copy", None),
    ("out_qi_visit_in", "procedure_code", "claim_line", "procedure_code", "copy", None),
    ("out_qi_visit_in", "modifier", "claim_line", "modifier", "copy", None),
    ("out_qi_visit_in", "diagnosis_1", "claim_diagnosis", "diagnosis_code", "slot", "1"),
    ("out_qi_visit_in", "diagnosis_2", "claim_diagnosis", "diagnosis_code", "slot", "2"),
    ("out_qi_visit_in", "diagnosis_3", "claim_diagnosis", "diagnosis_code", "slot", "3"),
    ("out_qi_visit_in", "diagnosis_4", "claim_diagnosis", "diagnosis_code", "slot", "4"),
    ("out_qi_visit_in", "provider_id", "claim_header", "rendering_provider_npi", "copy", None),
    ("out_qi_visit_in", "source_system", "claim_line", "source_system", "copy", None),

    ("out_em_claims", "claim_id", "claim_line", "claim_id", "copy", None),
    ("out_em_claims", "claim_type", "claim_header", "claim_type", "copy", None),
    ("out_em_claims", "member_id", "claim_header", "member_id", "copy", None),
    ("out_em_claims", "last_name", "member_on_claim", "last_name", "copy", None),
    ("out_em_claims", "first_name", "member_on_claim", "first_name", "copy", None),
    ("out_em_claims", "billing_provider_npi", "claim_header", "billing_provider_npi", "copy", None),
    ("out_em_claims", "rendering_provider_npi", "claim_header", "rendering_provider_npi", "copy", None),
    ("out_em_claims", "service_from_date", "claim_header", "service_from_date", "copy", None),
    ("out_em_claims", "service_to_date", "claim_header", "service_to_date", "copy", None),
    ("out_em_claims", "claim_line_number", "claim_line", "claim_line_number", "copy", None),
    ("out_em_claims", "revenue_code", "claim_line", "revenue_code", "copy", None),
    ("out_em_claims", "procedure_code", "claim_line", "procedure_code", "copy", None),
    ("out_em_claims", "units", "claim_line", "units", "copy", None),
    ("out_em_claims", "line_charge", "claim_line", "line_charge", "copy", None),
    ("out_em_claims", "total_charge", "claim_header", "total_charge", "copy", None),
    ("out_em_claims", "source_system", "claim_line", "source_system", "copy", None),
]
save(
    spark.createDataFrame(
        [(i + 1,) + r for i, r in enumerate(outbound)],
        "seq INT, output_table STRING, output_column STRING, model_table STRING, "
        "model_column STRING, rule STRING, rule_arg STRING",
    ),
    "map_outbound",
)

print("Inbound mapping, member rows:")
display(spark.table(tbl("map_inbound")).filter("model_table = 'member_on_claim'").orderBy("seq"))
print("Outbound mapping, Retro rows:")
display(spark.table(tbl("map_outbound")).filter("output_table = 'out_retro_claims_data'").orderBy("seq"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2. Make a test EM claims file and load it as it is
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
# MAGIC One claim with three problems is added on purpose, so the quality step has something to find. The file is then loaded into bronze with nothing changed. This is the "ingest once" step.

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

providers = [
    {"npi": f"199900{i:04d}", "name": f"Test Clinic {i}", "tax_id": f"TAX{i:06d}"}
    for i in range(1, 7)
]

lines = []
for c in range(1, N_CLAIMS + 1):
    claim_no = f"CLM{c:05d}"
    m = random.choice(members)
    bill = random.choice(providers)
    rend = random.choice(providers)
    ctype = "P" if random.random() < 0.7 else "I"
    start = date(2026, 1, 1) + timedelta(days=random.randint(0, 330))
    end = start if ctype == "P" else start + timedelta(days=random.randint(1, 6))
    diags = random.sample(DIAG, random.randint(1, 4))
    diags = diags + [""] * (4 - len(diags))
    n_lines = random.randint(1, 3)
    charges = [round(random.uniform(40, 900), 2) for _ in range(n_lines)]
    total = f"{sum(charges):.2f}"

    lines.append("|".join(["100", claim_no, bill["npi"], bill["name"], bill["tax_id"]]))
    lines.append("|".join([
        "150", claim_no, m["member_id"], m["last"], m["first"], m["dob"], m["gender"], m["medicare_number"],
    ]))
    if ctype == "P":
        lines.append("|".join(["20P", claim_no, ymd(start), ymd(end), random.choice(POS), total, rend["npi"]] + diags))
        for n in range(n_lines):
            lines.append("|".join([
                "40P", claim_no, str(n + 1), random.choice(CPT), "", ymd(start),
                str(random.randint(1, 3)), f"{charges[n]:.2f}",
            ]))
    else:
        lines.append("|".join(["20I", claim_no, ymd(start), ymd(end), random.choice(BILL_TYPE), total, rend["npi"]] + diags))
        for n in range(n_lines):
            lines.append("|".join([
                "40I", claim_no, str(n + 1), random.choice(REV), random.choice(CPT), ymd(start),
                str(random.randint(1, 5)), f"{charges[n]:.2f}",
            ]))

# One claim with three problems, added on purpose for the quality step.
p0 = providers[0]
lines.append("|".join(["100", "CLM90001", p0["npi"], p0["name"], p0["tax_id"]]))
# bad date of birth: month 13
lines.append("|".join(["150", "CLM90001", "M0001", "Lopez", "Maria", "19581340", "F", "TEST0000001"]))
# no diagnosis code
lines.append("|".join(["20P", "CLM90001", "20260310", "20260310", "11", "120.00", providers[1]["npi"], "", "", "", ""]))
# the same service line twice
lines.append("|".join(["40P", "CLM90001", "1", "99213", "", "20260310", "1", "120.00"]))
lines.append("|".join(["40P", "CLM90001", "1", "99213", "", "20260310", "1", "120.00"]))

print(f"Test file: {len(lines)} lines for {N_CLAIMS + 1} claims and {N_MEMBERS} members")
for sample in lines[:6]:
    print(sample)

raw = (
    spark.createDataFrame(
        [(i + 1, line) for i, line in enumerate(lines)], "file_line_no INT, raw_line STRING"
    )
    .withColumn("record_type", F.split("raw_line", r"\|").getItem(0))
    .withColumn("source_file", F.lit("em_claims_test_file.txt"))
    .withColumn("loaded_at", F.current_timestamp())
)
save(raw, "bronze_em_claims_raw")
display(spark.table(tbl("bronze_em_claims_raw")).groupBy("record_type").count().orderBy("record_type"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3. Load job: bronze and the inbound mapping fill the common model
# MAGIC
# MAGIC This job has two inputs: the bronze table and the inbound mapping. It has no field names of its own. For each model table it reads the mapping rows and does what they say.
# MAGIC
# MAGIC Three ways of putting a table together stay in the code as named builders. The mapping says which one to use:
# MAGIC
# MAGIC | Builder | What it does |
# MAGIC |---|---|
# MAGIC | `standard` | Takes the mapped fields of each record type, stacks them as rows, and adds lookup columns matched on claim id |
# MAGIC | `slots_to_rows` | Turns repeating slots into one row per filled slot, with a sequence number |
# MAGIC | `from_claim_line` | Builds the procedure table from the service lines already loaded |
# MAGIC
# MAGIC Every row keeps `source_system` and `source_record`, so it is always clear where a value came from.

# COMMAND ----------

KEY_COLUMN = "claim_id"   # the claim number is field 1 of every record in this layout
KEY_FIELD_NO = 1

bronze = spark.table(tbl("bronze_em_claims_raw")).withColumn("f", F.split("raw_line", r"\|"))
map_in = spark.table(tbl("map_inbound")).orderBy("seq").collect()
map_tb = spark.table(tbl("map_tables")).orderBy("seq").collect()


def field_value(row):
    """The value for one mapping row, following its rule."""
    rule, n = row["rule"], row["field_no"]
    if rule == "constant":
        return F.lit(row["rule_arg"])
    if rule == "line_no":
        return F.col("file_line_no")
    if rule == "date":
        return F.expr(f"cast(try_to_timestamp(f[{n}], 'yyyyMMdd') as date)")
    if rule == "int":
        return F.col("f").getItem(n).cast("int")
    if rule == "decimal":
        return F.col("f").getItem(n).cast("decimal(12,2)")
    if rule in ("copy", "slot"):
        return F.col("f").getItem(n)
    raise ValueError(f"Unknown inbound rule: {rule}")


def column_order(rows):
    seen = []
    for r in rows:
        if r["model_column"] not in seen:
            seen.append(r["model_column"])
    return seen


def stack(frames):
    out = frames[0]
    for df in frames[1:]:
        out = out.unionByName(df, allowMissingColumns=True)
    return out


def build_standard(rows, table_def):
    record_types = []
    for r in rows:
        if r["role"] == "row" and r["record_type"] not in record_types:
            record_types.append(r["record_type"])
    frames = []
    for rt in record_types:
        cols = [field_value(r).alias(r["model_column"]) for r in rows if r["role"] == "row" and r["record_type"] == rt]
        frames.append(bronze.filter(F.col("record_type") == rt).select(*cols, F.lit(rt).alias("source_record")))
    df = stack(frames)

    lookup_types = []
    for r in rows:
        if r["role"] == "lookup" and r["record_type"] not in lookup_types:
            lookup_types.append(r["record_type"])
    for rt in lookup_types:
        cols = [field_value(r).alias(r["model_column"]) for r in rows if r["role"] == "lookup" and r["record_type"] == rt]
        look = (
            bronze.filter(F.col("record_type") == rt)
            .select(F.col("f").getItem(KEY_FIELD_NO).alias(KEY_COLUMN), *cols)
            .dropDuplicates([KEY_COLUMN])
        )
        df = df.join(look, KEY_COLUMN, "left")

    order = column_order(rows)
    df = df.select(*order, F.lit(SRC).alias("source_system"), "source_record")

    if table_def["dedupe_key"]:
        df = df.dropDuplicates(table_def["dedupe_key"].split(","))
    if table_def["merge_key"]:
        key = table_def["merge_key"]
        others = [c for c in order if c != key]
        df = df.groupBy(key).agg(
            *[F.max(c).alias(c) for c in others],
            F.lit(SRC).alias("source_system"),
            F.concat_ws(", ", F.sort_array(F.collect_set("source_record"))).alias("source_record"),
        )
    return df


def build_slots_to_rows(rows, table_def):
    seq_col = table_def["sequence_column"]
    frames = []
    for rt in sorted({r["record_type"] for r in rows}):
        keys = [field_value(r).alias(r["model_column"]) for r in rows if r["role"] == "key" and r["record_type"] == rt]
        for r in rows:
            if r["rule"] == "slot" and r["record_type"] == rt:
                frames.append(
                    bronze.filter(F.col("record_type") == rt).select(
                        *keys,
                        F.lit(int(r["rule_arg"])).alias(seq_col),
                        field_value(r).alias(r["model_column"]),
                        F.lit(SRC).alias("source_system"),
                        F.lit(rt).alias("source_record"),
                    )
                )
    value_col = [r["model_column"] for r in rows if r["rule"] == "slot"][0]
    return stack(frames).filter(F.col(value_col) != "")


def build_from_claim_line(rows, table_def):
    seq_col = table_def["sequence_column"]
    w = Window.partitionBy("claim_id").orderBy("claim_line_number", "file_line_no")
    return (
        spark.table(tbl("cdm_claim_line"))
        .filter(F.col("procedure_code").isNotNull() & (F.col("procedure_code") != ""))
        .select(
            "claim_id", F.row_number().over(w).alias(seq_col), "claim_line_number",
            "procedure_code", "modifier", "service_date", "source_system", "source_record",
        )
    )


BUILDERS = {
    "standard": build_standard,
    "slots_to_rows": build_slots_to_rows,
    "from_claim_line": build_from_claim_line,
}

for t in map_tb:
    rows = [r for r in map_in if r["model_table"] == t["model_table"]]
    save(BUILDERS[t["builder"]](rows, t), "cdm_" + t["model_table"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4. Quality checks, and hold back claims that fail
# MAGIC
# MAGIC Two things happen here.
# MAGIC
# MAGIC **1. Report.** Ten common rules run on the model tables. Each rule counts the rows that fail. The result is kept in `dq_results`.
# MAGIC
# MAGIC **2. Hold back.** Every claim gets a status in `cdm_claim_dq_status`: `good` or `held`, with the reason. The output job in step 5 passes only good claims. So a bad claim stays in the common model, where it can be looked at, and does not reach any product.
# MAGIC
# MAGIC These are common rules, true for every product. Rules that only one product cares about belong in that product's output, not here.

# COMMAND ----------

checks = [
    ("cdm_claim_header", "claim_id is filled", "claim_id IS NULL OR claim_id = ''"),
    ("cdm_claim_header", "member_id is filled", "member_id IS NULL OR member_id = ''"),
    ("cdm_claim_header", "service_from_date is a valid date", "service_from_date IS NULL"),
    ("cdm_claim_header", "service_to_date is not before service_from_date", "service_to_date < service_from_date"),
    ("cdm_member_on_claim", "date_of_birth is a valid date", "date_of_birth IS NULL"),
    (
        "cdm_claim_line", "procedure or revenue code is filled",
        "(procedure_code IS NULL OR procedure_code = '') AND (revenue_code IS NULL OR revenue_code = '')",
    ),
]
results = []
for table, rule, fail_condition in checks:
    df = spark.table(tbl(table))
    results.append((table, rule, df.count(), df.filter(fail_condition).count()))

h = spark.table(tbl("cdm_claim_header"))
l = spark.table(tbl("cdm_claim_line"))
d = spark.table(tbl("cdm_claim_diagnosis"))

dup_claims = h.groupBy("claim_id").count().filter("count > 1")
dup_lines = l.groupBy("claim_id", "claim_line_number").count().filter("count > 1")
no_diag = h.join(d.select("claim_id").distinct(), "claim_id", "left_anti")
orphan_lines = l.join(h.select("claim_id"), "claim_id", "left_anti")

results.append(("cdm_claim_header", "one row per claim_id", h.count(), dup_claims.count()))
results.append(("cdm_claim_line", "one row per claim_id and line number", l.count(), dup_lines.count()))
results.append(("cdm_claim_header", "claim has at least one diagnosis", h.count(), no_diag.count()))
results.append(("cdm_claim_line", "line belongs to a claim header", l.count(), orphan_lines.count()))

dq = (
    spark.createDataFrame(results, "table_name STRING, rule STRING, rows_checked LONG, rows_failed LONG")
    .withColumn("result", F.when(F.col("rows_failed") == 0, "pass").otherwise("fail"))
    .withColumn("checked_at", F.current_timestamp())
)
save(dq, "dq_results")
display(spark.table(tbl("dq_results")).orderBy("table_name", "rule"))

# Claim status: a claim is held when it fails a claim-level rule.
reasons = (
    no_diag.select("claim_id", F.lit("no diagnosis code").alias("reason"))
    .unionByName(dup_lines.select("claim_id", F.lit("repeated service line").alias("reason")).distinct())
    .unionByName(h.filter("service_from_date IS NULL").select("claim_id", F.lit("service date not valid").alias("reason")))
    .unionByName(h.filter("member_id IS NULL OR member_id = ''").select("claim_id", F.lit("no member id").alias("reason")))
    .groupBy("claim_id")
    .agg(F.concat_ws("; ", F.sort_array(F.collect_set("reason"))).alias("dq_reason"))
)
status = (
    h.select("claim_id").distinct()
    .join(reasons, "claim_id", "left")
    .withColumn("dq_status", F.when(F.col("dq_reason").isNull(), "good").otherwise("held"))
    .select("claim_id", "dq_status", "dq_reason")
)
save(status, "cdm_claim_dq_status")
print("Claims held back:")
display(spark.table(tbl("cdm_claim_dq_status")).filter("dq_status = 'held'"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5. Output job: the common model and the outbound mapping fill the outputs
# MAGIC
# MAGIC This job has two inputs: the model tables and the outbound mapping. For each product output it reads the mapping rows and does what they say. Only claims with status `good` are passed.
# MAGIC
# MAGIC | Output | One row is | Shaped by the mapping as |
# MAGIC |---|---|---|
# MAGIC | Retro claims | One claim | Diagnosis codes joined into one text field. Procedure codes joined into one text field. Bill type and place of service share one field. |
# MAGIC | QI visit | One service line | Diagnosis codes spread into numbered slots. |
# MAGIC | EM claims | One service line | Claim, member, both providers, dates, codes and charges together. |
# MAGIC
# MAGIC Column names are plain names. The real product field names go into the `output_column` of the outbound mapping. The separator used inside the joined fields must be confirmed against the Retro spec.

# COMMAND ----------

JOIN_KEYS = {
    "claim_header": "claim_id",
    "claim_line": "claim_id",
    "claim_diagnosis": "claim_id",
    "claim_procedure": "claim_id",
    "member_on_claim": "member_id",
}

map_out = spark.table(tbl("map_outbound")).orderBy("seq").collect()
map_op = spark.table(tbl("map_outputs")).collect()
seq_cols = {t["model_table"]: t["sequence_column"] for t in map_tb}
good_claims = spark.table(tbl("cdm_claim_dq_status")).filter("dq_status = 'good'").select("claim_id")


def build_output(out_def):
    rows = [r for r in map_out if r["output_table"] == out_def["output_table"]]
    grain = out_def["one_row_per"]

    base = spark.table(tbl("cdm_" + grain))
    if out_def["only_good_claims"]:
        base = base.join(good_claims, "claim_id", "inner")
    work = base.select(*[F.col(c).alias(f"{grain}__{c}") for c in base.columns])
    have = {(grain, c): f"{grain}__{c}" for c in base.columns}
    claim_key = have[(grain, "claim_id")]
    picks = []

    for r in rows:
        t, mc, out, rule = r["model_table"], r["model_column"], r["output_column"], r["rule"]
        if rule in ("copy", "first_filled"):
            if (t, mc) not in have:
                key = JOIN_KEYS[t]
                key_in_work = [name for (tt, c), name in have.items() if c == key][0]
                side = spark.table(tbl("cdm_" + t)).dropDuplicates([key])
                side = side.select(*[F.col(c).alias(f"{t}__{c}") for c in side.columns])
                work = work.join(side, F.col(key_in_work) == F.col(f"{t}__{key}"), "left")
                for c in spark.table(tbl("cdm_" + t)).columns:
                    have[(t, c)] = f"{t}__{c}"
            if rule == "copy":
                picks.append(F.col(have[(t, mc)]).alias(out))
            else:
                picks.append(F.coalesce(F.col(have[(t, mc)]), F.col(have[(t, r["rule_arg"])])).alias(out))
        elif rule in ("join_list", "slot"):
            src = spark.table(tbl("cdm_" + t))
            seq = seq_cols[t]
            if rule == "join_list":
                side = src.groupBy("claim_id").agg(
                    F.concat_ws(
                        ",",
                        F.transform(F.sort_array(F.collect_list(F.struct(seq, mc))), lambda x: x[mc]),
                    ).alias(f"__o__{out}")
                )
            else:
                side = (
                    src.filter(F.col(seq) == int(r["rule_arg"]))
                    .groupBy("claim_id")
                    .agg(F.first(mc).alias(f"__o__{out}"))
                )
            side = side.withColumnRenamed("claim_id", f"__k__{out}")
            work = work.join(side, F.col(claim_key) == F.col(f"__k__{out}"), "left")
            picks.append(F.col(f"__o__{out}").alias(out))
        else:
            raise ValueError(f"Unknown outbound rule: {rule}")

    return work.select(*picks)


for o in map_op:
    save(build_output(o), o["output_table"])

print("Retro output, first rows:")
display(spark.table(tbl("out_retro_claims_data")).orderBy("claim_id").limit(5))
print("QI output, first rows:")
display(spark.table(tbl("out_qi_visit_in")).orderBy("claim_id", "claim_line_number").limit(5))
print("EM output, first rows:")
display(spark.table(tbl("out_em_claims")).orderBy("claim_id", "claim_line_number").limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6. One claim followed through
# MAGIC
# MAGIC The first part follows a good claim from the file to all three outputs. The second part shows the held claim: it is in the common model with its reason, and it is not in any output.
# MAGIC
# MAGIC **Lineage.** Unity Catalog records which table was built from which. Open Catalog, find `he_demo_out_retro_claims_data` in your schema, open the Lineage tab and choose "See lineage graph". The mapping tables appear there too, because the jobs read them.

# COMMAND ----------

one = "CLM00001"
print("In the file as sent:")
display(
    spark.table(tbl("bronze_em_claims_raw"))
    .filter(F.col("raw_line").contains(one))
    .select("file_line_no", "record_type", "raw_line")
    .orderBy("file_line_no")
)
print("In the common model, claim header:")
display(spark.table(tbl("cdm_claim_header")).filter(F.col("claim_id") == one))
print("In the common model, diagnosis rows:")
display(spark.table(tbl("cdm_claim_diagnosis")).filter(F.col("claim_id") == one).orderBy("diagnosis_sequence"))
print("Sent to Retro:")
display(spark.table(tbl("out_retro_claims_data")).filter(F.col("claim_id") == one))
print("Sent to QI:")
display(spark.table(tbl("out_qi_visit_in")).filter(F.col("claim_id") == one).orderBy("claim_line_number"))
print("Sent to EM:")
display(spark.table(tbl("out_em_claims")).filter(F.col("claim_id") == one).orderBy("claim_line_number"))

held = "CLM90001"
print("The held claim, in the common model:")
display(spark.table(tbl("cdm_claim_dq_status")).filter(F.col("claim_id") == held))
in_outputs = [
    (o["output_table"], spark.table(tbl(o["output_table"])).filter(F.col("claim_id") == held).count())
    for o in map_op
]
print("Rows for the held claim in each output (should be 0):")
display(spark.createDataFrame(in_outputs, "output_table STRING, rows_for_held_claim LONG"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 7. Picture of the run
# MAGIC One picture of what just ran. Every number is read from the tables, so it changes when the data or the mappings change.

# COMMAND ----------

def n(name):
    return spark.table(tbl(name)).count()


dq_rows = spark.table(tbl("dq_results")).orderBy("table_name", "rule").collect()
n_pass = sum(1 for r in dq_rows if r["result"] == "pass")
n_fail = len(dq_rows) - n_pass
held_rows = spark.table(tbl("cdm_claim_dq_status")).filter("dq_status = 'held'").collect()
n_good = n("cdm_claim_dq_status") - len(held_rows)

BOX = "border-radius:8px;padding:10px 12px;margin-bottom:8px;"
STY = {
    "src": BOX + "background:#f3f5f8;border:1.5px solid #c9ced6;",
    "bronze": BOX + "background:#f6e6d8;border:1.5px solid #b0703a;",
    "silver": BOX + "background:#eef0f3;border:1.5px solid #7d8793;",
    "gold": BOX + "background:#fdf3cf;border:1.5px solid #c79a00;",
}
HEAD = {"src": "#e3e7ec", "bronze": "#d9a877", "silver": "#c5cbd3", "gold": "#ecc94b"}
MAPBOX = (
    "background:#e8f1fd;border:1.5px solid #257de0;border-radius:8px;"
    "padding:8px 12px;font-size:13px;color:#191919;flex:1"
)


def box(kind, title, count, unit):
    return (
        f'<div style="{STY[kind]}">'
        f'<div style="font-weight:600;font-size:14px;color:#191919">{title}</div>'
        f'<div style="font-size:22px;font-weight:700;color:#191919">{count}'
        f'<span style="font-size:12px;font-weight:400;color:#555"> {unit}</span></div>'
        f"</div>"
    )


def column(kind, name, sub, boxes):
    return (
        '<div style="flex:1;min-width:210px">'
        f'<div style="background:{HEAD[kind]};border-radius:6px;padding:8px 12px;margin-bottom:10px">'
        f'<div style="font-weight:700;letter-spacing:.06em;font-size:13px;color:#191919">{name}</div>'
        f'<div style="font-size:12px;color:#333">{sub}</div></div>'
        + "".join(boxes)
        + "</div>"
    )


ARROW = '<div style="align-self:center;font-size:26px;color:#555;padding:0 4px">&#8594;</div>'

cols = [
    column("src", "SOURCE", "What the client sends", [
        box("src", "Test EM claims file", len(lines), "lines"),
        box("src", "Claims in the file", n("cdm_claim_header"), "claims"),
    ]),
    column("bronze", "BRONZE", "As received, unchanged", [
        box("bronze", "Raw claims table", n("bronze_em_claims_raw"), "rows"),
    ]),
    column("silver", "SILVER", "Common model", [
        box("silver", "claim header", n("cdm_claim_header"), "claims"),
        box("silver", "claim line", n("cdm_claim_line"), "service lines"),
        box("silver", "claim diagnosis", n("cdm_claim_diagnosis"), "codes"),
        box("silver", "claim procedure", n("cdm_claim_procedure"), "codes"),
        box("silver", "member on claim", n("cdm_member_on_claim"), "rows"),
        box("silver", "provider", n("cdm_provider"), "providers"),
    ]),
    column("gold", "GOLD", "One output per product, good claims only", [
        box("gold", "Retro claims output", n("out_retro_claims_data"), "rows, one per claim"),
        box("gold", "QI (HEDIS) visit output", n("out_qi_visit_in"), "rows, one per line"),
        box("gold", "EM claims output", n("out_em_claims"), "rows, one per line"),
    ]),
]

mappings = (
    '<div style="display:flex;gap:10px;margin-bottom:12px">'
    f'<div style="{MAPBOX}"><b>Inbound mapping</b>: {n("map_inbound")} rows. '
    "Source field to model column. Read by the load job, bronze to silver.</div>"
    f'<div style="{MAPBOX}"><b>Outbound mapping</b>: {n("map_outbound")} rows. '
    "Model column to product column. Read by the output job, silver to gold.</div>"
    "</div>"
)

fail_items = "".join(
    f'<li>{r["rule"]} <span style="color:#555">({r["table_name"]}, {r["rows_failed"]} row)</span></li>'
    for r in dq_rows if r["result"] == "fail"
)
held_items = "".join(
    f'<li><b>{r["claim_id"]}</b>: {r["dq_reason"]}</li>' for r in held_rows
)
quality = (
    '<div style="margin-top:14px;border:1.5px solid #7d8793;border-radius:8px;padding:12px 14px;background:#fff">'
    '<div style="font-weight:700;letter-spacing:.06em;font-size:13px;color:#191919">QUALITY CHECKS ON SILVER</div>'
    '<div style="margin-top:6px;font-size:14px;color:#191919">'
    f'<b>{len(dq_rows)}</b> rules: '
    f'<span style="background:#dff3e4;border-radius:4px;padding:2px 8px"><b>{n_pass}</b> pass</span> '
    f'<span style="background:#fbe0de;border-radius:4px;padding:2px 8px"><b>{n_fail}</b> fail</span>'
    f' &nbsp; Claims: <span style="background:#dff3e4;border-radius:4px;padding:2px 8px"><b>{n_good}</b> good, sent on</span> '
    f'<span style="background:#fbe0de;border-radius:4px;padding:2px 8px"><b>{len(held_rows)}</b> held back</span></div>'
    '<div style="display:flex;gap:30px;margin-top:6px;font-size:13px;color:#191919">'
    f'<div>Failed rules:<ul style="margin:4px 0 0 18px;padding:0">{fail_items}</ul></div>'
    f'<div>Held claims, placed in the test file on purpose:<ul style="margin:4px 0 0 18px;padding:0">{held_items}</ul></div>'
    "</div></div>"
)

html = (
    '<div style="font-family:Segoe UI,Arial,sans-serif;background:#ffffff;padding:18px;border-radius:10px;max-width:1250px">'
    '<div style="font-size:20px;font-weight:600;color:#191919">Claims reference demo: what just ran</div>'
    '<div style="font-size:13px;color:#555;margin-bottom:14px">'
    "One claims file in, three product outputs out. The two mappings drive the two jobs. "
    "Made-up data. Counts are read from the tables.</div>"
    + mappings
    + '<div style="display:flex;gap:6px;align-items:flex-start">'
    + ARROW.join(cols)
    + "</div>"
    + quality
    + "</div>"
)
displayHTML(html)
