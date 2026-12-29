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
# MAGIC | 5 | Distribute: one output per product | `out_retro_claims_data`, `out_qi_visit_in`, `out_em_claims` |
# MAGIC | 6 | Summary and lineage | none |
# MAGIC | 7 | Picture of the run | none |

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

providers = [{"npi": f"199900{i:04d}", "name": f"Test Clinic {i}", "tax_id": f"TAX{i:06d}"} for i in range(1, 7)]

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

    lines.append("|".join(["100", claim_no, bill["npi"], bill["name"], bill["tax_id"]]))
    lines.append("|".join(["150", claim_no, m["member_id"], m["last"], m["first"], m["dob"], m["gender"], m["medicare_number"]]))
    if ctype == "P":
        lines.append("|".join(["20P", claim_no, ymd(start), ymd(end), random.choice(POS), f"{sum(charges):.2f}", rend["npi"]] + diags))
        for n in range(n_lines):
            lines.append("|".join(["40P", claim_no, str(n + 1), random.choice(CPT), "", ymd(start), str(random.randint(1, 3)), f"{charges[n]:.2f}"]))
    else:
        lines.append("|".join(["20I", claim_no, ymd(start), ymd(end), random.choice(BILL_TYPE), f"{sum(charges):.2f}", rend["npi"]] + diags))
        for n in range(n_lines):
            lines.append("|".join(["40I", claim_no, str(n + 1), random.choice(REV), random.choice(CPT), ymd(start), str(random.randint(1, 5)), f"{charges[n]:.2f}"]))

# Three bad records, added on purpose for the quality checks.
lines.append("|".join(["100", "CLM90001", providers[0]["npi"], providers[0]["name"], providers[0]["tax_id"]]))
lines.append("|".join(["150", "CLM90001", "M0001", "Lopez", "Maria", "19581340", "F", "TEST0000001"]))   # bad date of birth
lines.append("|".join(["20P", "CLM90001", "20260310", "20260310", "11", "120.00", providers[1]["npi"], "", "", "", ""]))  # no diagnosis
lines.append("|".join(["40P", "CLM90001", "1", "99213", "", "20260310", "1", "120.00"]))
lines.append("|".join(["40P", "CLM90001", "1", "99213", "", "20260310", "1", "120.00"]))                 # repeated service line

print(f"Test file: {len(lines)} lines for {N_CLAIMS + 1} claims and {N_MEMBERS} members")
for sample in lines[:6]:
    print(sample)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2. Ingest: load the file as it is
# MAGIC Nothing is changed here. Each line of the file becomes one row. This is the "ingest once" step.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import Window

raw = (
    spark.createDataFrame([(i + 1, line) for i, line in enumerate(lines)], "file_line_no INT, raw_line STRING")
    .withColumn("record_type", F.split("raw_line", r"\|").getItem(0))
    .withColumn("source_file", F.lit("em_claims_test_file.txt"))
    .withColumn("loaded_at", F.current_timestamp())
)
save(raw, "bronze_em_claims_raw")
display(spark.table(tbl("bronze_em_claims_raw")).groupBy("record_type").count().orderBy("record_type"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3. Transform: fill the common model
# MAGIC
# MAGIC The lines are split by record type and placed in the claim tables of the common model.
# MAGIC
# MAGIC | Change made | Example |
# MAGIC |---|---|
# MAGIC | Date format | `20260310` becomes `2026-03-10` |
# MAGIC | Diagnosis slots to rows | four slots on the claim become one row per code, with a sequence number |
# MAGIC | One claim, several records | the 100, 150 and 20 records of a claim are joined into one claim header row |
# MAGIC
# MAGIC Every row keeps `source_system` and `source_record`, so it is always clear where a value came from.

# COMMAND ----------

bronze = spark.table(tbl("bronze_em_claims_raw"))


def rec(record_type, names):
    """Rows of one record type, with the fields split into named columns."""
    parts = F.split("raw_line", r"\|")
    df = bronze.filter(F.col("record_type") == record_type)
    cols = [parts.getItem(i + 1).alias(n) for i, n in enumerate(names)]
    return df.select("file_line_no", *cols)


def to_dt(col):
    """CCYYMMDD text to a date. A value that is not a real date becomes null."""
    return F.expr(f"try_to_timestamp({col}, 'yyyyMMdd')").cast("date")


r100 = rec("100", ["claim_id", "billing_provider_npi", "billing_provider_name", "billing_provider_tax_id"])
r150 = rec("150", ["claim_id", "member_id", "last_name", "first_name", "dob_raw", "gender", "medicare_number"])
r20p = rec("20P", ["claim_id", "from_raw", "to_raw", "place_of_service", "total_charge", "rendering_provider_npi", "d1", "d2", "d3", "d4"])
r20i = rec("20I", ["claim_id", "from_raw", "to_raw", "bill_type", "total_charge", "rendering_provider_npi", "d1", "d2", "d3", "d4"])
r40p = rec("40P", ["claim_id", "line_no", "procedure_code", "modifier", "service_raw", "units", "line_charge"])
r40i = rec("40I", ["claim_id", "line_no", "revenue_code", "procedure_code", "service_raw", "units", "line_charge"])

# member as seen on the claim (this is not enrollment)
member = (
    r150.select(
        "member_id", "last_name", "first_name",
        to_dt("dob_raw").alias("date_of_birth"),
        F.col("dob_raw").alias("date_of_birth_as_sent"),
        "gender", "medicare_number",
    )
    .dropDuplicates(["member_id", "date_of_birth_as_sent"])
    .withColumn("source_system", F.lit("EM"))
    .withColumn("source_record", F.lit("150"))
)
save(member, "cdm_member_on_claim")

# provider: billing providers from the 100 record, rendering providers from the 20 records
provider = (
    r100.select(F.col("billing_provider_npi").alias("provider_npi"), F.col("billing_provider_name").alias("provider_name"),
                F.col("billing_provider_tax_id").alias("provider_tax_id"), F.lit("100").alias("source_record"))
    .unionByName(
        r20p.select("rendering_provider_npi").unionByName(r20i.select("rendering_provider_npi"))
        .select(F.col("rendering_provider_npi").alias("provider_npi"), F.lit(None).cast("string").alias("provider_name"),
                F.lit(None).cast("string").alias("provider_tax_id"), F.lit("20P/20I").alias("source_record"))
    )
    .groupBy("provider_npi")
    .agg(F.max("provider_name").alias("provider_name"), F.max("provider_tax_id").alias("provider_tax_id"),
         F.concat_ws(", ", F.sort_array(F.collect_set("source_record"))).alias("source_record"))
    .withColumn("source_system", F.lit("EM"))
)
save(provider, "cdm_provider")

# claim header: one row per claim
hdr = (
    r20p.select("claim_id", F.lit("P").alias("claim_type"), "from_raw", "to_raw", "place_of_service",
                F.lit(None).cast("string").alias("bill_type"), "total_charge", "rendering_provider_npi",
                F.lit("20P").alias("source_record"))
    .unionByName(
        r20i.select("claim_id", F.lit("I").alias("claim_type"), "from_raw", "to_raw",
                    F.lit(None).cast("string").alias("place_of_service"), "bill_type", "total_charge",
                    "rendering_provider_npi", F.lit("20I").alias("source_record"))
    )
)
claim_header = (
    hdr.join(r150.select("claim_id", "member_id").dropDuplicates(["claim_id"]), "claim_id", "left")
    .join(r100.select("claim_id", "billing_provider_npi").dropDuplicates(["claim_id"]), "claim_id", "left")
    .select(
        "claim_id", "member_id", "claim_type",
        to_dt("from_raw").alias("service_from_date"), to_dt("to_raw").alias("service_to_date"),
        "place_of_service", "bill_type",
        F.col("total_charge").cast("decimal(12,2)").alias("total_charge"),
        "billing_provider_npi", "rendering_provider_npi",
        F.lit("EM").alias("source_system"), "source_record",
    )
)
save(claim_header, "cdm_claim_header")

# claim line: one row per service line
claim_line = (
    r40p.select("file_line_no", "claim_id", F.col("line_no").cast("int").alias("claim_line_number"),
                F.lit(None).cast("string").alias("revenue_code"), "procedure_code", "modifier",
                to_dt("service_raw").alias("service_date"), F.col("units").cast("int").alias("units"),
                F.col("line_charge").cast("decimal(12,2)").alias("line_charge"), F.lit("40P").alias("source_record"))
    .unionByName(
        r40i.select("file_line_no", "claim_id", F.col("line_no").cast("int").alias("claim_line_number"),
                    "revenue_code", "procedure_code", F.lit(None).cast("string").alias("modifier"),
                    to_dt("service_raw").alias("service_date"), F.col("units").cast("int").alias("units"),
                    F.col("line_charge").cast("decimal(12,2)").alias("line_charge"), F.lit("40I").alias("source_record"))
    )
    .withColumn("source_system", F.lit("EM"))
)
save(claim_line, "cdm_claim_line")

# claim diagnosis: the four slots on the claim become one row per code
diag_src = r20p.select("claim_id", "d1", "d2", "d3", "d4", F.lit("20P").alias("source_record")).unionByName(
    r20i.select("claim_id", "d1", "d2", "d3", "d4", F.lit("20I").alias("source_record")))
claim_diagnosis = (
    diag_src.select("claim_id", "source_record", F.posexplode(F.array("d1", "d2", "d3", "d4")).alias("pos", "diagnosis_code"))
    .filter(F.col("diagnosis_code") != "")
    .select("claim_id", (F.col("pos") + 1).alias("diagnosis_sequence"), "diagnosis_code",
            F.lit("EM").alias("source_system"), "source_record")
)
save(claim_diagnosis, "cdm_claim_diagnosis")

# claim procedure: one row per procedure code, numbered within the claim
w = Window.partitionBy("claim_id").orderBy("claim_line_number", "file_line_no")
claim_procedure = (
    spark.table(tbl("cdm_claim_line"))
    .filter(F.col("procedure_code").isNotNull() & (F.col("procedure_code") != ""))
    .select("claim_id", F.row_number().over(w).alias("procedure_sequence"), "claim_line_number",
            "procedure_code", "modifier", "service_date", "source_system", "source_record")
)
save(claim_procedure, "cdm_claim_procedure")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4. Check quality
# MAGIC Each check counts the rows that fail a rule. The three bad records added in step 1 should be found here.

# COMMAND ----------

checks = [
    ("cdm_claim_header", "claim_id is filled", "claim_id IS NULL OR claim_id = ''"),
    ("cdm_claim_header", "member_id is filled", "member_id IS NULL OR member_id = ''"),
    ("cdm_claim_header", "service_from_date is a valid date", "service_from_date IS NULL"),
    ("cdm_claim_header", "service_to_date is not before service_from_date", "service_to_date < service_from_date"),
    ("cdm_member_on_claim", "date_of_birth is a valid date", "date_of_birth IS NULL"),
    ("cdm_claim_line", "procedure or revenue code is filled",
     "(procedure_code IS NULL OR procedure_code = '') AND (revenue_code IS NULL OR revenue_code = '')"),
]
results = []
for table, rule, fail_condition in checks:
    df = spark.table(tbl(table))
    results.append((table, rule, df.count(), df.filter(fail_condition).count()))

# rules that need a count across rows
h = spark.table(tbl("cdm_claim_header"))
l = spark.table(tbl("cdm_claim_line"))
d = spark.table(tbl("cdm_claim_diagnosis"))
results.append(("cdm_claim_header", "one row per claim_id", h.count(),
                h.groupBy("claim_id").count().filter("count > 1").count()))
results.append(("cdm_claim_line", "one row per claim_id and line number", l.count(),
                l.groupBy("claim_id", "claim_line_number").count().filter("count > 1").count()))
results.append(("cdm_claim_header", "claim has at least one diagnosis", h.count(),
                h.join(d.select("claim_id").distinct(), "claim_id", "left_anti").count()))
results.append(("cdm_claim_line", "line belongs to a claim header", l.count(),
                l.join(h.select("claim_id"), "claim_id", "left_anti").count()))

dq = (
    spark.createDataFrame(results, "table_name STRING, rule STRING, rows_checked LONG, rows_failed LONG")
    .withColumn("result", F.when(F.col("rows_failed") == 0, "pass").otherwise("fail"))
    .withColumn("checked_at", F.current_timestamp())
)
save(dq, "dq_results")
display(spark.table(tbl("dq_results")).orderBy("table_name", "rule"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5. Distribute: one output per product
# MAGIC
# MAGIC All three outputs are built from the same common model tables. Each one is shaped the way that product takes claims.
# MAGIC
# MAGIC | Output | Shape | Change from the model |
# MAGIC |---|---|---|
# MAGIC | Retro claims | One row per claim | Diagnosis codes joined into one text field. Procedure codes joined into one text field. Bill type and place of service share one field. |
# MAGIC | QI visit | One row per service line | Diagnosis codes spread back into numbered slots. |
# MAGIC | EM claims | One row per service line | Claim, member, both providers, dates, codes and charges together. Shows the model keeps what EM needs. |
# MAGIC
# MAGIC Column names are plain names. The separator used inside the joined fields must be confirmed against the Retro spec.

# COMMAND ----------

h = spark.table(tbl("cdm_claim_header"))
l = spark.table(tbl("cdm_claim_line"))
d = spark.table(tbl("cdm_claim_diagnosis"))
p = spark.table(tbl("cdm_claim_procedure"))

diag_list = d.groupBy("claim_id").agg(
    F.concat_ws(",", F.transform(F.sort_array(F.collect_list(F.struct("diagnosis_sequence", "diagnosis_code"))),
                                 lambda x: x["diagnosis_code"])).alias("diagnosis_codes"))
proc_list = p.groupBy("claim_id").agg(
    F.concat_ws(",", F.transform(F.sort_array(F.collect_list(F.struct("procedure_sequence", "procedure_code"))),
                                 lambda x: x["procedure_code"])).alias("procedure_codes"))

out_retro = (
    h.join(diag_list, "claim_id", "left").join(proc_list, "claim_id", "left")
    .select(
        "member_id", "claim_id",
        F.col("service_from_date").alias("from_date_of_service"),
        F.col("service_to_date").alias("through_date_of_service"),
        F.coalesce("bill_type", "place_of_service").alias("bill_type_or_place_of_service"),
        "diagnosis_codes", "procedure_codes",
        F.col("rendering_provider_npi").alias("rendering_provider_npi"),
        "claim_type",
    )
)
save(out_retro, "out_retro_claims_data")

diag_slots = d.groupBy("claim_id").pivot("diagnosis_sequence", [1, 2, 3, 4]).agg(F.first("diagnosis_code"))
for i in [1, 2, 3, 4]:
    diag_slots = diag_slots.withColumnRenamed(str(i), f"diagnosis_{i}")

out_qi = (
    l.join(h, "claim_id", "inner").join(diag_slots, "claim_id", "left")
    .select(
        "member_id", "claim_id", "claim_line_number",
        F.col("service_date").alias("date_of_service"),
        "place_of_service", "bill_type", "revenue_code",
        F.col("procedure_code").alias("procedure_code"), "modifier",
        "diagnosis_1", "diagnosis_2", "diagnosis_3", "diagnosis_4",
        F.col("rendering_provider_npi").alias("provider_id"),
        l["source_system"].alias("source_system"),
    )
)
save(out_qi, "out_qi_visit_in")

m = spark.table(tbl("cdm_member_on_claim")).dropDuplicates(["member_id"]).select("member_id", "last_name", "first_name")
out_em = (
    l.join(h, "claim_id", "inner").join(m, "member_id", "left")
    .select(
        "claim_id", "claim_type", "member_id", "last_name", "first_name",
        "billing_provider_npi", "rendering_provider_npi",
        "service_from_date", "service_to_date",
        "claim_line_number", "revenue_code", "procedure_code", "units",
        "line_charge", "total_charge",
        l["source_system"].alias("source_system"),
    )
)
save(out_em, "out_em_claims")

print("Retro output, first rows:")
display(spark.table(tbl("out_retro_claims_data")).orderBy("claim_id").limit(5))
print("QI output, first rows:")
display(spark.table(tbl("out_qi_visit_in")).orderBy("claim_id", "claim_line_number").limit(5))
print("EM output, first rows:")
display(spark.table(tbl("out_em_claims")).orderBy("claim_id", "claim_line_number").limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6. Summary and lineage
# MAGIC
# MAGIC **One claim, followed through.** The cell below shows one claim in the raw file, in the model, and in both outputs.
# MAGIC
# MAGIC **Lineage.** Unity Catalog records which table was built from which. To see it: open Catalog in the left menu, find `out_retro_claims_data` in your schema, and open the Lineage tab. Then choose "See lineage graph". It can take a few minutes after the run to appear.

# COMMAND ----------

one = "CLM00001"
print("In the file as sent:")
display(spark.table(tbl("bronze_em_claims_raw")).filter(F.col("raw_line").contains(one)).select("file_line_no", "record_type", "raw_line").orderBy("file_line_no"))
print("In the common model, claim header:")
display(spark.table(tbl("cdm_claim_header")).filter(F.col("claim_id") == one))
print("In the common model, diagnosis rows:")
display(spark.table(tbl("cdm_claim_diagnosis")).filter(F.col("claim_id") == one).orderBy("diagnosis_sequence"))
print("Sent to Retro:")
display(spark.table(tbl("out_retro_claims_data")).filter(F.col("claim_id") == one))
print("Sent to QI:")
display(spark.table(tbl("out_qi_visit_in")).filter(F.col("claim_id") == one).orderBy("claim_line_number"))

summary = [(t, spark.table(tbl(t)).count()) for t in [
    "bronze_em_claims_raw", "cdm_member_on_claim", "cdm_provider", "cdm_claim_header", "cdm_claim_line",
    "cdm_claim_diagnosis", "cdm_claim_procedure", "dq_results", "out_retro_claims_data", "out_qi_visit_in",
    "out_em_claims"]]
display(spark.createDataFrame(summary, "table_name STRING, row_count LONG"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 7. Picture of the run
# MAGIC One picture of what just ran. Every number is read from the tables, so it changes when the data changes.

# COMMAND ----------

def n(name):
    return spark.table(tbl(name)).count()


dq_rows = spark.table(tbl("dq_results")).orderBy("table_name", "rule").collect()
n_pass = sum(1 for r in dq_rows if r["result"] == "pass")
n_fail = len(dq_rows) - n_pass

BOX = "border-radius:8px;padding:10px 12px;margin-bottom:8px;"
STY = {
    "src": BOX + "background:#f3f5f8;border:1.5px solid #c9ced6;",
    "bronze": BOX + "background:#f6e6d8;border:1.5px solid #b0703a;",
    "silver": BOX + "background:#eef0f3;border:1.5px solid #7d8793;",
    "gold": BOX + "background:#fdf3cf;border:1.5px solid #c79a00;",
}
HEAD = {"src": "#e3e7ec", "bronze": "#d9a877", "silver": "#c5cbd3", "gold": "#ecc94b"}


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
    column("gold", "GOLD", "One output per product", [
        box("gold", "Retro claims output", n("out_retro_claims_data"), "rows, one per claim"),
        box("gold", "QI (HEDIS) visit output", n("out_qi_visit_in"), "rows, one per line"),
        box("gold", "EM claims output", n("out_em_claims"), "rows, one per line"),
    ]),
]

fail_items = "".join(
    f'<li>{r["rule"]} <span style="color:#555">({r["table_name"]}, {r["rows_failed"]} row)</span></li>'
    for r in dq_rows if r["result"] == "fail"
)
quality = (
    '<div style="margin-top:14px;border:1.5px solid #7d8793;border-radius:8px;padding:12px 14px;background:#fff">'
    '<div style="font-weight:700;letter-spacing:.06em;font-size:13px;color:#191919">QUALITY CHECKS ON SILVER</div>'
    '<div style="margin-top:6px;font-size:14px;color:#191919">'
    f'<b>{len(dq_rows)}</b> rules: '
    f'<span style="background:#dff3e4;border-radius:4px;padding:2px 8px"><b>{n_pass}</b> pass</span> '
    f'<span style="background:#fbe0de;border-radius:4px;padding:2px 8px"><b>{n_fail}</b> fail</span></div>'
    '<div style="margin-top:6px;font-size:13px;color:#191919">Failed rules. These are the bad records placed in the test file on purpose:'
    f'<ul style="margin:4px 0 0 18px;padding:0">{fail_items}</ul></div></div>'
)

html = (
    '<div style="font-family:Segoe UI,Arial,sans-serif;background:#ffffff;padding:18px;border-radius:10px;max-width:1250px">'
    '<div style="font-size:20px;font-weight:600;color:#191919">Claims reference demo: what just ran</div>'
    '<div style="font-size:13px;color:#555;margin-bottom:14px">'
    "One claims file in, three product outputs out. Made-up data. Counts are read from the tables.</div>"
    '<div style="display:flex;gap:6px;align-items:flex-start">'
    + ARROW.join(cols)
    + "</div>"
    + quality
    + "</div>"
)
displayHTML(html)
