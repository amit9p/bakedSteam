# Databricks notebook source
# MAGIC %md
# MAGIC # HE common data model: claims reference demo, version 7 (DRAFT)
# MAGIC
# MAGIC **What this shows.** One EM claims file comes in once. It is loaded as it is, turned into the common model, checked, and sent out as product files for QI (HEDIS), Retro and EM. The file layout, the mapping in, and the product layouts out are not written in this notebook. They are read from two tables that were exported from the analysis workbook. Both tables cover all three products:
# MAGIC
# MAGIC | Table | What one row says | Comes from |
# MAGIC |---|---|---|
# MAGIC | `he_layout` | This file of this product has this field at this position | sheet `he_layout` |
# MAGIC | `he_map` | This field is linked to this column of this model table, using this rule. Direction `in` fills the model, direction `out` fills a product file | sheet `he_map` |
# MAGIC
# MAGIC **What it is not.** All values are made up by the code below. No client data is used. Only the EM claims file is loaded, so product fields that need other sources stay empty. The notebook counts them.
# MAGIC
# MAGIC | Step | What happens | Tables written |
# MAGIC |---|---|---|
# MAGIC | 1 | Read the layout and the mapping, and decide what can be loaded now | `layout_used`, `map_inbound` |
# MAGIC | 2 | Make a test EM claims file from the layout and load it as it is | `bronze_em_claims_raw` |
# MAGIC | 3 | Load job: bronze and the mapping fill the common model | seven `cdm_` tables, `load_coverage` |
# MAGIC | 4 | Quality checks, and mark claims that fail | `dq_results`, `cdm_claim_dq_status` |
# MAGIC | 5 | Output job: the common model and the output layouts fill the product outputs | one `out_` table per product file, `out_em_claims_file`, `out_em_round_trip`, `out_field_status`, `out_coverage` |
# MAGIC | 6 | One claim followed through | none |
# MAGIC | 7 | Picture of the run | none |
# MAGIC
# MAGIC **Assumptions to confirm with the EM team.** They are settings in the next cell.
# MAGIC 1. The file is delimited, one record per line.
# MAGIC 2. The first field of every record is the record type and the second field is a key.
# MAGIC 3. The key has the same value on every record of one claim.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Settings
# MAGIC Every table is written to your own schema with the prefix `he_v7_`, so the tables of earlier versions are not touched. The two uploaded tables are `he_layout` and `he_map`.

# COMMAND ----------

import random
import re
from datetime import date, timedelta

from pyspark.sql import functions as F

CATALOG = "ai_engineering_dev_catalog_1688890232235261"
SCHEMA = "amit_prasad"
PREFIX = "he_v7_"

LAYOUT_TABLE = "he_layout"        # uploaded from the sheet he_layout: every field of every file, all products
MAP_TABLE = "he_map"              # uploaded from the sheet he_map: field to model column, in and out
SOURCE_PRODUCT = "EM"             # the product whose file is loaded in this run

DELIM = "|"                       # assumption 1
RECORD_TYPE_POSITION = 1          # assumption 2
CLAIM_KEY_POSITION = 2            # assumptions 2 and 3

N_MEMBERS = 20
N_CLAIMS = 60
SEED = 42

# How each model table is put together.
#   claim    : one row per claim
#   line     : one row per service line
#   slot     : repeating code slots become rows
#   distinct : one row per key in TABLE_KEY (member, enrollment, provider); without a key, one row per different set of values
TABLE_GRAIN = {
    "member": "distinct",
    "enrollment": "distinct",
    "provider": "distinct",
    "claim_header": "claim",
    "claim_line": "line",
    "claim_diagnosis": "slot",
    "claim_procedure": "slot",
}
# The column that identifies one person or one provider. Rows with the same key become one row.
# The first filled value of each column is kept. Values that disagree are counted in Step 4.
TABLE_KEY = {
    "member": "member_id",
    "enrollment": "member_id",
    "provider": "provider_tax_id",
}
SIMPLE_RULES = {"copy", "date", "int", "decimal", "lookup_code"}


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
# MAGIC ## Step 1. Read the layout and the mapping
# MAGIC
# MAGIC The two uploaded tables are read and tidied (extra spaces and line breaks in names are removed). Then every mapping row gets a status:
# MAGIC
# MAGIC | Status | Meaning |
# MAGIC |---|---|
# MAGIC | `loaded` | The load job in Step 3 handles it |
# MAGIC | `not loaded yet` | It needs logic that this version does not have. The reason is in `load_note` |
# MAGIC
# MAGIC Rules handled now: `copy`, `date`, `int`, `decimal`, `lookup_code` (the code is kept as it is), and `slot` for the diagnosis and procedure tables.

# COMMAND ----------

def clean_name(s):
    return re.sub(r"[^a-z0-9]+", "_", str(s).strip().lower()).strip("_")


def text(v):
    """Any cell as tidy text. Empty when missing."""
    if v is None:
        return ""
    s = re.sub(r"\s+", " ", str(v)).strip()
    return "" if s.lower() in ("none", "nan", "null") else s


def whole(v):
    """First whole number in a cell, or None."""
    m = re.search(r"\d+", text(v))
    return int(m.group()) if m else None


def rec_code(v):
    s = text(v).upper()
    return re.sub(r"\.0$", "", s)


def read_rows(table, needed):
    full = f"{CATALOG}.{SCHEMA}.{table}" if CATALOG else table
    df = spark.table(full)
    rows = [{clean_name(k): v for k, v in r.asDict().items()} for r in df.collect()]
    have = set(rows[0].keys()) if rows else set()
    missing = [c for c in needed if c not in have]
    if missing:
        raise ValueError(f"{full} is missing columns: {missing}. It has: {sorted(have)}")
    return rows


all_layout = read_rows(
    LAYOUT_TABLE,
    ["product", "file", "record_type", "field_position", "field_name", "required", "fixed_value", "is_field",
     "is_record_key", "generator", "one_row_per"],
)
all_map = read_rows(
    MAP_TABLE,
    ["product", "direction", "file", "record_type", "field_name", "field_position", "model_table", "model_column", "rule", "rule_arg"],
)
# The file that comes in: its layout, and the mappings that fill the model.
layout_raw = [r for r in all_layout if text(r["product"]).upper() == SOURCE_PRODUCT]
map_raw = [r for r in all_map if text(r["product"]).upper() == SOURCE_PRODUCT and text(r["direction"]).lower() == "in"]
# The product files that go out: their layout, and the mappings that fill them from the model.
out_fields = {}
for r in all_layout:
    if text(r["product"]).upper() != SOURCE_PRODUCT and whole(r["field_position"]):
        out_fields[(text(r["product"]), text(r["file"]), whole(r["field_position"]))] = r
out_files_raw, seen_files = [], set()
for (p, f, _), r in sorted(out_fields.items(), key=lambda x: (x[0][0], x[0][1], x[0][2])):
    if (p, f) not in seen_files:
        seen_files.add((p, f))
        out_files_raw.append({"product": p, "output_file": f, "one_row_per": r["one_row_per"]})
out_layout_raw = []
for r in all_map:
    if text(r["direction"]).lower() == "out":
        lay = out_fields.get((text(r["product"]), text(r["file"]), whole(r["field_position"])), {})
        out_layout_raw.append({**r, "output_file": r["file"], "required": lay.get("required"), "format": lay.get("format"),
                               "field_name": lay.get("field_name") or r["field_name"]})
mapped_out = {(text(r["product"]), text(r["output_file"]), whole(r["field_position"])) for r in out_layout_raw}
for (p, f, pos), r in out_fields.items():   # a field with no mapping row is a field nothing fills
    if (p, f, pos) not in mapped_out:
        out_layout_raw.append({"product": p, "output_file": f, "field_position": pos, "field_name": r["field_name"],
                               "required": r["required"], "format": r.get("format"), "model_table": None,
                               "model_column": None, "rule": "not_available", "rule_arg": None})

# ---- layout: one entry per field, keyed by record type and position
layout = []
for r in layout_raw:
    rt, pos = rec_code(r["record_type"]), whole(r["field_position"])
    if not rt or pos is None or text(r["is_field"]).lower() == "no":
        continue
    layout.append({
        "record_type": rt,
        "field_position": pos,
        "field_name": text(r["field_name"]),
        "description": text(r.get("description")),
        "length": whole(r.get("length")),
        "required": text(r["required"]).upper(),
        "fixed_value": text(r["fixed_value"]),
        "is_record_key": text(r["is_record_key"]).lower() == "yes",
        "generator": text(r["generator"]).lower() or "text",
        "entity": text(r.get("entity")).lower(),
    })
layout.sort(key=lambda x: (x["record_type"], x["field_position"]))
by_pos = {(f["record_type"], f["field_position"]): f for f in layout}
by_name = {}
for f in layout:
    by_name.setdefault((f["record_type"], f["field_name"].lower()), f["field_position"])

RECORD_TYPES = []
for f in layout:
    if f["record_type"] not in RECORD_TYPES:
        RECORD_TYPES.append(f["record_type"])

# Records that repeat per service line: they carry a line number as a key.
LINE_POSITION = {}
for f in layout:
    if f["is_record_key"] and f["field_position"] > CLAIM_KEY_POSITION:
        if f["generator"] == "line_number" or "line" in f["field_name"].lower():
            LINE_POSITION.setdefault(f["record_type"], f["field_position"])
LINE_RECORDS = set(LINE_POSITION)

# ---- mapping: tidy, find the position, give a status
# A table has no row order, so the mapping is put in a steady order first.
map_raw.sort(key=lambda r: (clean_name(text(r["model_table"])), clean_name(text(r["model_column"])), rec_code(r["record_type"]),
                            whole(r.get("source_priority")) or 99, whole(r["field_position"]) or 0, text(r["field_name"])))
mapping = []
for i, r in enumerate(map_raw):
    rt = rec_code(r["record_type"])
    table, column = clean_name(text(r["model_table"])), clean_name(text(r["model_column"]))
    if not rt or not table or not column:
        continue
    rule = text(r["rule"]).lower()
    pos = whole(r["field_position"])
    fname = text(r["field_name"])
    if (rt, pos) not in by_pos:
        pos = by_name.get((rt, fname.lower()))
    status, note = "loaded", ""
    if pos is None:
        status, note = "not loaded yet", "field not found in the layout"
    elif table not in TABLE_GRAIN:
        status, note = "not loaded yet", "model table not known to this notebook"
    elif rule == "slot" and TABLE_GRAIN[table] != "slot":
        status, note = "not loaded yet", "repeating slot outside the diagnosis and procedure tables"
    elif rule == "slot":
        pass
    elif rule == "lookup_code":
        note = "code kept as it is, no lookup applied"
    elif rule not in SIMPLE_RULES:
        status, note = "not loaded yet", "needs its own logic (rule: " + (rule or "blank") + ")"
    mapping.append({
        "seq": i + 1,
        "model_table": table,
        "model_column": column,
        "record_type": rt,
        "field_position": pos,
        "field_name": fname,
        "source_priority": whole(r.get("source_priority")) or 99,
        "rule": rule,
        "slot_no": (whole(r["rule_arg"]) or 1) if rule == "slot" else None,
        "level": "line" if rt in LINE_RECORDS else "claim",
        "load_status": status,
        "load_note": note,
        "em_transform": text(r.get("em_transform")),
    })

MAP_SCHEMA = (
    "seq INT, model_table STRING, model_column STRING, record_type STRING, field_position INT, "
    "field_name STRING, source_priority INT, rule STRING, slot_no INT, level STRING, "
    "load_status STRING, load_note STRING, em_transform STRING"
)
LAYOUT_SCHEMA = (
    "record_type STRING, field_position INT, field_name STRING, description STRING, length INT, "
    "required STRING, fixed_value STRING, is_record_key BOOLEAN, generator STRING, entity STRING"
)
save(spark.createDataFrame([tuple(f.values()) for f in layout], LAYOUT_SCHEMA), "layout_used")
save(spark.createDataFrame([tuple(m.values()) for m in mapping], MAP_SCHEMA), "map_inbound")

print("Record types in the layout:", ", ".join(RECORD_TYPES))
print("Records that repeat per service line:", ", ".join(sorted(LINE_RECORDS)) or "none found")

# COMMAND ----------

# MAGIC %md
# MAGIC **The layout, per record type**

# COMMAND ----------

display(
    spark.table(tbl("layout_used")).groupBy("record_type").agg(
        F.count("*").alias("fields"),
        F.sum(F.when(F.col("required") == "M", 1).otherwise(0)).alias("required_fields"),
    ).orderBy("record_type")
)

# COMMAND ----------

# MAGIC %md
# MAGIC **The mapping, by model table and status**

# COMMAND ----------

display(
    spark.table(tbl("map_inbound")).groupBy("model_table", "load_status", "load_note").count()
    .orderBy("model_table", "load_status", "load_note")
)

# COMMAND ----------

# MAGIC %md
# MAGIC **Model columns that have a choice of source.** One record carries the same thing more than once, for example for the subscriber and for the patient. The mapping gives the order. The first one that is filled wins.

# COMMAND ----------

m = spark.table(tbl("map_inbound")).filter("load_status = 'loaded' and rule <> 'slot'")
choice = m.groupBy("model_table", "model_column", "record_type").count().filter("count > 1").drop("count")
display(
    m.join(choice, ["model_table", "model_column", "record_type"])
    .select("model_table", "model_column", "record_type", "source_priority", "field_position", "field_name", "rule")
    .orderBy("model_table", "model_column", "record_type", "source_priority", "field_position")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2. Make a test EM claims file from the layout and load it as it is
# MAGIC
# MAGIC Every record is written with every field of the layout, in its position. The `generator` column of the layout says what kind of made-up value each field gets. One bad claim is placed in the file on purpose, so the quality checks have something to find:
# MAGIC a date that is not a real date, no diagnosis code, and a service line that is sent twice.

# COMMAND ----------

rng = random.Random(SEED)

LAST = ["Garcia", "Nguyen", "Patel", "Johnson", "Kim", "Brown", "Lopez", "Miller", "Davis", "Wilson"]
FIRST = ["Maria", "John", "Asha", "David", "Linh", "Robert", "Elena", "James", "Sara", "Michael"]
CITIES = [("Dallas", "TX", "75201"), ("Plano", "TX", "75024"), ("Austin", "TX", "78701"), ("Tulsa", "OK", "74103")]
DX = ["E119", "I10", "E785", "J449", "N183", "I509", "F329", "M545", "E6601", "I2510"]
PX = ["99213", "99214", "99396", "80053", "83036", "93000", "36415", "G0439"]

members = []
for i in range(N_MEMBERS):
    city = rng.choice(CITIES)
    members.append({
        "member_id": f"M{100000 + i}",
        "last": rng.choice(LAST), "first": rng.choice(FIRST),
        "gender": rng.choice(["M", "F"]),
        "dob": date(1940 + rng.randint(0, 25), rng.randint(1, 12), rng.randint(1, 28)),
        "address": f"{rng.randint(100, 9999)} Test St", "city": city[0], "state": city[1], "zip": city[2],
        "since": date(2015, 1, 1) + timedelta(days=37 * i),
    })
providers = []
for i in range(6):
    city = rng.choice(CITIES)
    providers.append({
        "npi": str(1000000000 + rng.randint(0, 899999999)), "tax_id": str(750000000 + i),
        "last": "Clinic" + str(i + 1), "first": rng.choice(FIRST), "gender": rng.choice(["M", "F"]),
        "address": f"{rng.randint(100, 9999)} Care Ave", "city": city[0], "state": city[1], "zip": city[2],
        "since": date(2010, 1, 1) + timedelta(days=91 * i),
    })

# Slot number of every field that is one of the repeating code slots.
slot_of = {}
for m_ in mapping:
    if m_["rule"] == "slot" and m_["load_status"] == "loaded":
        slot_of[(m_["record_type"], m_["field_position"])] = (m_["model_table"], m_["slot_no"])

# Model table, column and rule of every mapped field, so the made-up value fits what the model expects.
target_of = {}
for m_ in sorted(mapping, key=lambda x: x["seq"]):
    if m_["load_status"] == "loaded":
        target_of.setdefault((m_["record_type"], m_["field_position"]), (m_["model_table"], m_["model_column"], m_["rule"]))
ENDS = ("death", "deactivat", "terminat", "end_date", "expir")

# A date field to break in the bad claim: a mapped date, the birth date if there is one.
date_maps = [m_ for m_ in mapping if m_["rule"] == "date" and m_["load_status"] == "loaded" and m_["level"] == "claim"]
date_maps.sort(key=lambda m_: (0 if "birth" in (m_["field_name"] + m_["model_column"]).lower() else 1, m_["seq"]))
BAD_DATE_FIELD = (date_maps[0]["record_type"], date_maps[0]["field_position"]) if date_maps else None


def make_value(f, c):
    """One made-up value for one field of one record."""
    rt, pos, g = f["record_type"], f["field_position"], f["generator"]
    if pos == RECORD_TYPE_POSITION:
        return rt
    if pos == CLAIM_KEY_POSITION:
        return c["claim_id"]
    if c["bad"] and (rt, pos) == BAD_DATE_FIELD:
        return "19581340"
    if (rt, pos) in slot_of:
        table, slot = slot_of[(rt, pos)]
        if slot > c["slots"].get((table, "line" if rt in LINE_RECORDS else "claim"), 0):
            return ""
    who = c["provider"] if "provider" in f["entity"] else c["member"]
    t_table, t_column, t_rule = target_of.get((rt, pos), ("", "", ""))
    label = (f["field_name"] + " " + f["description"] + " " + t_column).lower()
    if g == "blank":
        v = ""
    elif g == "fixed" or f["fixed_value"]:
        v = f["fixed_value"]
    elif g == "record_type":
        v = rt
    elif g == "claim_id":
        v = c["claim_id"]
    elif g == "line_number":
        v = str(c.get("line_no", 1))
    elif g == "member_id":
        v = c["member"]["member_id"]
    elif g == "person_last_name":
        v = who["last"]
    elif g == "person_first_name":
        v = who["first"]
    elif g == "gender":
        v = who["gender"]
    elif g == "date" or t_rule == "date":
        if "birth" in label:
            v = c["member"]["dob"].strftime("%Y%m%d")
        elif TABLE_GRAIN.get(t_table) == "distinct":
            # a date about the person, not about the claim: the same on every claim; end dates stay empty
            v = "" if any(w in label for w in ENDS) else who["since"].strftime("%Y%m%d")
        else:
            v = c["service_date"].strftime("%Y%m%d")
    elif g == "npi":
        v = c["provider"]["npi"]
    elif g == "tax_id":
        v = c["provider"]["tax_id"]
    elif g == "diagnosis_code":
        v = c["dx"][(slot_of.get((rt, pos), ("", 1))[1] - 1) % len(c["dx"])] if c["dx"] else ""
    elif g == "procedure_code":
        v = c["px"][(c.get("line_no", 1) + slot_of.get((rt, pos), ("", 1))[1]) % len(c["px"])]
    elif g == "revenue_code":
        v = "0450"
    elif g == "place_of_service":
        v = "11"
    elif g == "bill_type":
        v = "111"
    elif g == "amount":
        v = f"{c['amount'] + c.get('line_no', 0)}.00"
    elif g == "units":
        v = "1"
    elif g in ("state", "zip", "city", "address"):
        v = who[g]
    else:
        v = "TEST"
    if t_rule == "int" and v and not v.isdigit():
        v = "1"
    if t_rule == "decimal" and v and not re.fullmatch(r"\d+(\.\d+)?", v):
        v = "100.00"
    if f["length"] and len(v) > f["length"]:
        v = v[: f["length"]]
    return v.replace(DELIM, " ")


fields_of = {rt: [f for f in layout if f["record_type"] == rt] for rt in RECORD_TYPES}


def make_record(rt, c):
    """One line of the file: every position of the record, in order."""
    last = fields_of[rt][-1]["field_position"]
    vals = [""] * last
    for f in fields_of[rt]:
        vals[f["field_position"] - 1] = make_value(f, c)
    return DELIM.join(vals)


def records_for(kind):
    """Record types that a professional (P) or institutional (I) claim carries."""
    other = "I" if kind == "P" else "P"
    return [rt for rt in RECORD_TYPES if not rt.endswith(other)]


lines = []
start = date(2026, 1, 5)
for i in range(N_CLAIMS + 1):
    bad = i == N_CLAIMS
    kind = "P" if (bad or rng.random() < 0.7) else "I"
    c = {
        "claim_id": "CLM90001" if bad else f"CLM{i + 1:05d}",
        "bad": bad,
        "member": rng.choice(members), "provider": rng.choice(providers),
        "service_date": start + timedelta(days=rng.randint(0, 300)),
        "amount": rng.randint(60, 900),
        "dx": [] if bad else rng.sample(DX, rng.randint(1, 4)),
        "px": rng.sample(PX, 3),
    }
    c["slots"] = {
        ("claim_diagnosis", "claim"): len(c["dx"]), ("claim_diagnosis", "line"): min(1, len(c["dx"])),
        ("claim_procedure", "claim"): rng.randint(0, 2), ("claim_procedure", "line"): 1,
    }
    n_lines = rng.randint(1, 4)
    for rt in records_for(kind):
        if rt in LINE_RECORDS:
            for ln in range(1, n_lines + 1):
                c["line_no"] = ln
                lines.append(make_record(rt, c))
                if bad and ln == 1:
                    lines.append(make_record(rt, c))   # the same service line, sent twice
            c.pop("line_no")
        else:
            lines.append(make_record(rt, c))

bronze_rows = [(i + 1, "EM", ln) for i, ln in enumerate(lines)]
save(
    spark.createDataFrame(bronze_rows, "line_no INT, source_system STRING, raw_line STRING")
    .withColumn("loaded_at", F.current_timestamp()),
    "bronze_em_claims_raw",
)
print(f"Test file: {len(lines)} lines, {N_CLAIMS + 1} claims (one of them bad on purpose).")

# COMMAND ----------

# MAGIC %md
# MAGIC **The file as it arrived, counted by record type.** It is one table. The record type is the first field of each line.

# COMMAND ----------

display(
    spark.table(tbl("bronze_em_claims_raw"))
    .withColumn("record_type", F.split("raw_line", "\\" + DELIM).getItem(RECORD_TYPE_POSITION - 1))
    .groupBy("record_type").agg(F.count("*").alias("lines"), F.max(F.size(F.split("raw_line", "\\" + DELIM))).alias("fields_per_line"))
    .orderBy("record_type")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3. Load job: bronze and the mapping fill the common model
# MAGIC
# MAGIC The job has no field names in it. It does three things:
# MAGIC 1. Cuts every line into its fields, so each value has a record type and a position.
# MAGIC 2. Looks up each value in `map_inbound` to find its model table and column.
# MAGIC 3. Puts the values of one claim (or one service line, or one code slot) side by side as one row.
# MAGIC
# MAGIC Columns that start with `src_` are added by the job to say where a row came from. They are not part of the model.

# COMMAND ----------

bronze = spark.table(tbl("bronze_em_claims_raw"))
line_pos = spark.createDataFrame(
    [(rt, p) for rt, p in LINE_POSITION.items()] or [("", 0)], "record_type STRING, line_position INT"
)

parsed = (
    bronze.withColumn("f", F.split("raw_line", "\\" + DELIM))
    .withColumn("record_type", F.upper(F.trim(F.col("f").getItem(RECORD_TYPE_POSITION - 1))))
    .withColumn("src_claim_key", F.trim(F.col("f").getItem(CLAIM_KEY_POSITION - 1)))
    .join(F.broadcast(line_pos), "record_type", "left")
    .withColumn("src_line_counter", F.expr("try_cast(trim(element_at(f, line_position)) as int)"))
    .withColumn("src_line_no", F.when(F.col("line_position").isNotNull(), F.col("line_no")).otherwise(F.lit(0)))
)

# Which records each claim arrived with. The output job uses it to rebuild the EM file.
save(parsed.select("src_claim_key", "record_type", "line_no", "src_line_no", "src_line_counter"), "xref_claim_record")

# One row per value: where it sits in the file.
values = (
    parsed.select("src_claim_key", "record_type", "src_line_counter", "src_line_no", F.posexplode("f").alias("p", "value"))
    .withColumn("field_position", F.col("p") + 1)
    .withColumn("value", F.trim("value"))
    .filter("value <> ''")
    .drop("p")
)

# The same values with their model table and column, from the mapping.
loaded_map = (
    spark.table(tbl("map_inbound")).filter("load_status = 'loaded'")
    .withColumn("prio", F.col("source_priority") + F.col("field_position") / 100000.0)
    .select("record_type", "field_position", "model_table", "model_column", "rule", "slot_no", "level", "prio")
)
mapped = values.join(F.broadcast(loaded_map), ["record_type", "field_position"])

RULE_OF = {}
for m_ in sorted(mapping, key=lambda x: x["seq"]):
    if m_["load_status"] == "loaded":
        RULE_OF.setdefault((m_["model_table"], m_["model_column"]), m_["rule"])


def side_by_side(df, keys, columns):
    """One row per key. The first filled source of each column wins."""
    if not columns:
        return df.select(*keys).distinct()
    return df.groupBy(*keys).pivot("model_column", columns).agg(F.min_by("value", "prio"))


def columns_in(table, where):
    rows = [m_ for m_ in mapping if m_["model_table"] == table and m_["load_status"] == "loaded" and where(m_)]
    out = []
    for m_ in sorted(rows, key=lambda x: x["seq"]):
        if m_["model_column"] not in out:
            out.append(m_["model_column"])
    return out


def add_columns(base, extra, keys):
    """Join extra columns to base. When both have a column, base wins."""
    both = [c for c in extra.columns if c in base.columns and c not in keys]
    for c in both:
        extra = extra.withColumnRenamed(c, c + "__x")
    out = base.join(extra, keys, "left")
    for c in both:
        out = out.withColumn(c, F.coalesce(F.col(c), F.col(c + "__x"))).drop(c + "__x")
    return out


disagree = {}     # filled while merging: keys whose rows carry different values in the same column
bad_values = []   # filled while typing: values that are not a real date or number


def typed(df, table, model_cols):
    """Turn text into dates and numbers where the mapping says so, and count what does not convert."""
    checks = []
    for c in model_cols:
        rule = RULE_OF.get((table, c))
        if rule == "date":
            new = F.expr(f"cast(coalesce(try_to_timestamp(`{c}`, 'yyyyMMdd'), try_to_timestamp(`{c}`, 'yyyy-MM-dd')) as date)")
        elif rule == "int":
            new = F.expr(f"try_cast(`{c}` as int)")
        elif rule == "decimal":
            new = F.expr(f"try_cast(`{c}` as decimal(18,2))")
        else:
            continue
        df = df.withColumn(c + "__t", new)
        checks.append((c, rule))
    if checks:
        counts = df.agg(*[
            F.sum(F.when(F.col(c).isNotNull() & F.col(c + "__t").isNull(), 1).otherwise(0)).alias(c) for c, _ in checks
        ]).collect()[0]
        for c, rule in checks:
            if counts[c]:
                bad_values.append((table, c, rule, int(counts[c])))
            df = df.withColumn(c, F.col(c + "__t")).drop(c + "__t")
    return df


def build(table):
    grain = TABLE_GRAIN[table]
    src = mapped.filter(F.col("model_table") == table)
    all_cols = columns_in(table, lambda m_: True)
    if grain in ("claim", "distinct"):
        df = side_by_side(src, ["src_claim_key"], all_cols)
        lead = ["src_claim_key"]
    elif grain == "line":
        df = side_by_side(src.filter("level = 'line'"), ["src_claim_key", "src_line_counter", "src_line_no"],
                          columns_in(table, lambda m_: m_["level"] == "line"))
        claim_cols = columns_in(table, lambda m_: m_["level"] == "claim")
        if claim_cols:
            df = add_columns(df, side_by_side(src.filter("level = 'claim'"), ["src_claim_key"], claim_cols), ["src_claim_key"])
        lead = ["src_claim_key", "src_line_counter", "src_line_no"]
    else:  # slot
        slots = src.filter("rule = 'slot'").withColumn("src_line_counter", F.coalesce("src_line_counter", F.lit(0)))
        keys = ["src_claim_key", F.col("record_type").alias("src_record"), "src_line_counter", "src_line_no",
                F.col("slot_no").alias("src_slot_no")]
        df = side_by_side(slots, keys, columns_in(table, lambda m_: m_["rule"] == "slot"))
        rest = src.filter("rule <> 'slot'")
        line_cols = columns_in(table, lambda m_: m_["rule"] != "slot" and m_["level"] == "line")
        claim_cols = columns_in(table, lambda m_: m_["rule"] != "slot" and m_["level"] == "claim")
        if line_cols:
            df = add_columns(df, side_by_side(rest.filter("level = 'line'"), ["src_claim_key", "src_line_no"], line_cols),
                             ["src_claim_key", "src_line_no"])
        if claim_cols:
            df = add_columns(df, side_by_side(rest.filter("level = 'claim'"), ["src_claim_key"], claim_cols), ["src_claim_key"])
        lead = ["src_claim_key", "src_record", "src_line_counter", "src_line_no", "src_slot_no"]
    for c in all_cols:
        if c not in df.columns:
            df = df.withColumn(c, F.lit(None).cast("string"))
    df = typed(df, table, all_cols)
    if grain == "distinct":
        per_claim_rows = df
        df = df.select(*all_cols).distinct() if all_cols else df.limit(0)
        lead = []
        key = TABLE_KEY.get(table)
        rest = [c for c in all_cols if c != key]
        if key in all_cols and rest:
            df = df.filter(F.col(key).isNotNull())
            save(per_claim_rows.select("src_claim_key", key).filter(F.col(key).isNotNull()).distinct(), "xref_claim_" + table)
            per_key = df.groupBy(key).agg(
                F.greatest(*[F.countDistinct(F.col(f"`{c}`")) for c in rest]).alias("most_values")
            )
            disagree[table] = (per_key.count(), per_key.filter("most_values > 1").count())
            df = df.groupBy(key).agg(*[F.min(F.col(f"`{c}`")).alias(c) for c in rest])
    return df.select(*[F.col(c) for c in lead], F.lit("EM").alias("src_system"), *[F.col(f"`{c}`") for c in all_cols])


silver_counts = {}
for table in TABLE_GRAIN:
    silver_counts[table] = save(build(table), "cdm_" + table)

# COMMAND ----------

# MAGIC %md
# MAGIC **How much of the mapping is loaded.** `mappings` is the number of rows in `map_inbound`. `model_columns_filled` is how many columns of the table have at least one value in this run.

# COMMAND ----------

coverage = []
for table in TABLE_GRAIN:
    rows = [m_ for m_ in mapping if m_["model_table"] == table]
    n_loaded = sum(1 for m_ in rows if m_["load_status"] == "loaded")
    df = spark.table(tbl("cdm_" + table))
    model_cols = [c for c in df.columns if not c.startswith("src_")]
    filled = 0
    if model_cols:
        counts = df.agg(*[F.count(F.col(f"`{c}`")).alias(c) for c in model_cols]).collect()[0]
        filled = sum(1 for c in model_cols if counts[c])
    coverage.append((table, TABLE_GRAIN[table], len(rows), n_loaded, len(rows) - n_loaded, len(model_cols), filled, silver_counts[table]))
save(
    spark.createDataFrame(
        coverage,
        "model_table STRING, grain STRING, mappings INT, mappings_loaded INT, mappings_not_loaded_yet INT, "
        "model_columns INT, model_columns_filled INT, rows_in_table LONG",
    ),
    "load_coverage",
)
display(spark.table(tbl("load_coverage")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4. Quality checks, and mark claims that fail
# MAGIC
# MAGIC The checks run on the common model, after it is loaded. Two of them hold a claim back: a service line that is sent twice, and a claim with no diagnosis code. The others are reported only.

# COMMAND ----------

header = spark.table(tbl("cdm_claim_header"))
line = spark.table(tbl("cdm_claim_line"))
diag = spark.table(tbl("cdm_claim_diagnosis"))
claims = header.select("src_claim_key").distinct()

repeated_lines = line.groupBy("src_claim_key", "src_line_counter").count().filter("count > 1")
no_diag = claims.join(diag.select("src_claim_key").distinct(), "src_claim_key", "left_anti")
no_line = claims.join(line.select("src_claim_key").distinct(), "src_claim_key", "left_anti")
header_twice = header.groupBy("src_claim_key").count().filter("count > 1")

# Required fields of the spec that are empty in the file (repeating slots are left out).
required = spark.createDataFrame(
    [(f["record_type"], f["field_position"]) for f in layout
     if f["required"] == "M" and f["generator"] != "blank" and (f["record_type"], f["field_position"]) not in slot_of]
    or [("", 0)],
    "record_type STRING, field_position INT",
)
records = parsed.select("line_no", "record_type")
required_cells = records.join(F.broadcast(required.groupBy("record_type").count()), "record_type")
n_required_cells = required_cells.agg(F.sum("count")).collect()[0][0] or 0
n_required_filled = (
    parsed.select("line_no", "record_type", F.posexplode("f").alias("p", "value"))
    .withColumn("field_position", F.col("p") + 1).filter("trim(value) <> ''")
    .join(F.broadcast(required), ["record_type", "field_position"]).count()
)

results = [
    ("cdm_claim_header", "one row per claim", header.count(), header_twice.count(), "reported"),
    ("cdm_claim_line", "a service line is not sent twice", line.count(), repeated_lines.count(), "holds the claim"),
    ("cdm_claim_line", "every claim has at least one service line", claims.count(), no_line.count(), "reported"),
    ("cdm_claim_diagnosis", "every claim has at least one diagnosis code", claims.count(), no_diag.count(), "holds the claim"),
    ("file", "required fields of the spec are filled", int(n_required_cells), int(n_required_cells - n_required_filled), "reported"),
]
for table, (n_keys, n_disagree) in disagree.items():
    results.append(("cdm_" + table, f"one {TABLE_KEY[table]} has the same values on every claim", n_keys, n_disagree, "reported"))
checked = {}
for table in TABLE_GRAIN:
    for kind in ("date", "int", "decimal"):
        n_cols = sum(1 for (t, c), r in RULE_OF.items() if t == table and r == kind)
        if n_cols:
            n_bad = sum(b[3] for b in bad_values if b[0] == table and b[2] == kind)
            label = "dates are real dates" if kind == "date" else "numbers are numbers"
            key = ("cdm_" + table, label)
            checked[key] = (checked.get(key, (0, 0))[0] + n_cols, checked.get(key, (0, 0))[1] + n_bad)
for (table, label), (n_cols, n_bad) in checked.items():
    results.append((table, f"{label} ({n_cols} columns)", silver_counts[table[4:]], n_bad, "reported"))

save(
    spark.createDataFrame(results, "table_name STRING, rule STRING, rows_checked LONG, rows_failed LONG, effect STRING")
    .withColumn("result", F.when(F.col("rows_failed") == 0, "pass").otherwise("fail"))
    .withColumn("checked_at", F.current_timestamp()),
    "dq_results",
)

reasons = (
    repeated_lines.select("src_claim_key", F.lit("service line sent twice").alias("reason"))
    .unionByName(no_diag.select("src_claim_key", F.lit("no diagnosis code").alias("reason")))
    .groupBy("src_claim_key").agg(F.concat_ws("; ", F.sort_array(F.collect_set("reason"))).alias("dq_reason"))
)
save(
    claims.join(reasons, "src_claim_key", "left")
    .withColumn("dq_status", F.when(F.col("dq_reason").isNull(), "good").otherwise("held")),
    "cdm_claim_dq_status",
)
display(spark.table(tbl("dq_results")).drop("checked_at").orderBy("table_name", "rule"))

# COMMAND ----------

# MAGIC %md
# MAGIC **Values that are not a real date or number, by column**

# COMMAND ----------

display(
    spark.createDataFrame(bad_values or [("none", "", "", 0)], "model_table STRING, model_column STRING, rule STRING, values_not_converted INT")
)

# COMMAND ----------

# MAGIC %md
# MAGIC **Claims held back**

# COMMAND ----------

display(spark.table(tbl("cdm_claim_dq_status")).filter("dq_status = 'held'"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5. Output job: the common model and the output layouts fill the product outputs
# MAGIC
# MAGIC The same two tables drive this step. The `he_layout` rows of QI and Retro say which fields each product file has and what one row of it stands for. The `he_map` rows with direction `out` say which model column fills each field.
# MAGIC
# MAGIC **Rules:** `copy`, `date_text` (a date written as text), `first_filled` (several model columns in order), `join_list` (all codes of the claim in one field), `slot` (the code at one position), `constant`, `not_available` (no model column fills it, so it stays empty).
# MAGIC
# MAGIC Only good claims go to the outputs. A field stays empty when the EM claims file does not carry it. That is the gap, shown in `out_field_status`.
# MAGIC
# MAGIC **The EM output** needs no extra rows. The EM claims file is rebuilt from the common model by reading the inbound mapping backwards, in the same layout as the file that arrived. Fields that are not in the common model come back empty. `out_em_round_trip` compares the rebuilt file with the file that arrived, value by value.

# COMMAND ----------

from pyspark.sql import Window


SILVER = {t: spark.table(tbl("cdm_" + t)) for t in TABLE_GRAIN}
SILVER_TYPES = {t: dict(df.dtypes) for t, df in SILVER.items()}
SLOT_TABLES = [t for t, g in TABLE_GRAIN.items() if g == "slot"]
good_claims = spark.table(tbl("cdm_claim_dq_status")).filter("dq_status = 'good'").select("src_claim_key")
REQUIRED_FLAGS = {"Y", "M", "R", "YES", "REQUIRED"}
GRAINS = {"claim": "claim", "line": "line", "service line": "line", "claim line": "line", "provider": "provider", "member": "member"}


def date_pattern(fmt):
    """The spec's date format as a pattern. yyyy-MM-dd when the spec gives none we know."""
    f = text(fmt).upper().replace("CC", "YY")
    known = {"YYYYMMDD": "yyyyMMdd", "MM/DD/YYYY": "MM/dd/yyyy", "YYYY-MM-DD": "yyyy-MM-dd", "MMDDYYYY": "MMddyyyy", "YYYY/MM/DD": "yyyy/MM/dd"}
    for k, v in known.items():
        if k in f:
            return v
    return "yyyy-MM-dd"


def numbered(table):
    """Code rows of a claim in a steady order, numbered 1, 2, 3."""
    w = Window.partitionBy("src_claim_key").orderBy("src_record", "src_line_counter", "src_line_no", "src_slot_no")
    return SILVER[table].withColumn("rn", F.row_number().over(w))


def per_claim(requests):
    """One row per good claim with every requested value. A request is (alias, table, column, kind, arg)."""
    frame = good_claims
    by_table = {}
    for r in requests:
        by_table.setdefault(r[1], []).append(r)
    for table, reqs in by_table.items():
        if table == "claim_header":
            part = SILVER[table].select("src_claim_key", *[F.col(f"`{c}`").alias(a) for a, _, c, _, _ in reqs])
        elif table == "claim_line":
            part = SILVER[table].groupBy("src_claim_key").agg(
                *[F.min_by(F.col(f"`{c}`"), F.col("src_line_counter")).alias(a) for a, _, c, _, _ in reqs]
            )
        elif table in SLOT_TABLES:
            aggs = []
            for a, _, c, kind, arg in reqs:
                col = F.col(f"`{c}`")
                if kind == "join_list":
                    sep = arg if arg else ","
                    aggs.append(F.concat_ws(sep, F.transform(F.sort_array(F.collect_list(F.struct("rn", col.cast("string").alias("v")))), lambda x: x["v"])).alias(a))
                else:
                    n = (whole(arg) or 1) if kind == "slot" else 1
                    aggs.append(F.max(F.when(F.col("rn") == n, col)).alias(a))
            part = numbered(table).groupBy("src_claim_key").agg(*aggs)
        else:  # member, enrollment, provider: reached through the claim's key
            key = TABLE_KEY.get(table)
            link = spark.table(tbl("xref_claim_" + table)).groupBy("src_claim_key").agg(F.min(key).alias(key))
            part = link.join(SILVER[table], key).select("src_claim_key", *[F.col(f"`{c}`").alias(a) for a, _, c, _, _ in reqs])
        frame = frame.join(part, "src_claim_key", "left")
    return frame


def safe_name(name, used):
    n = re.sub(r"[^A-Za-z0-9_]+", "_", text(name)).strip("_") or "field"
    base, i = n, 2
    while n.lower() in used:
        n, i = f"{base}_{i}", i + 1
    used.add(n.lower())
    return n


out_counts, field_status = {}, []
for of in out_files_raw:
    product, out_file = text(of["product"]), text(of["output_file"])
    if not out_file:
        continue
    grain = GRAINS.get(text(of["one_row_per"]).lower(), "claim")
    fields = [r for r in out_layout_raw if text(r["product"]) == product and text(r["output_file"]) == out_file and whole(r["field_position"])]
    fields.sort(key=lambda r: whole(r["field_position"]))
    own = {"line": "claim_line", "provider": "provider", "member": "member"}.get(grain)

    requests, plan, used = [], [], set()
    for r in fields:
        pos = whole(r["field_position"])
        rule, arg = text(r["rule"]).lower(), text(r["rule_arg"])
        sources = []
        if rule == "first_filled":
            for part in arg.split(";"):
                if "." in part:
                    t, c = part.strip().split(".", 1)
                    sources.append((clean_name(t), clean_name(c)))
        elif rule in ("copy", "date_text", "slot", "join_list"):
            sources.append((clean_name(text(r["model_table"])), clean_name(text(r["model_column"]))))
        exprs, why = [], ""
        for i, (t, c) in enumerate(sources):
            if t not in SILVER or c not in SILVER_TYPES[t]:
                why = "model column not filled from the EM claims file"
            elif t == own and rule in ("copy", "date_text", "first_filled"):
                exprs.append((F.col(f"`{c}`"), SILVER_TYPES[t][c]))
            elif grain in ("provider", "member"):
                why = "not on a " + grain + " row"
            elif t not in ("claim_header", "claim_line") and t not in SLOT_TABLES and t not in TABLE_KEY:
                why = "model table has no key to reach it from a claim"
            else:
                alias = f"f{pos}_{i}"
                kind = rule if rule in ("slot", "join_list") else "copy"
                requests.append((alias, t, c, kind, arg))
                exprs.append((F.col(alias), "string" if kind == "join_list" else SILVER_TYPES[t][c]))
        if rule == "constant":
            value = F.lit(arg)
        elif rule == "not_available" or not rule:
            value, why = F.lit(None).cast("string"), "no model column"
        elif not exprs:
            value = F.lit(None).cast("string")
            why = why or "rule not known: " + rule
        else:
            shaped = [F.date_format(e, date_pattern(r.get("format"))) if (rule == "date_text" and ty == "date") else e.cast("string") for e, ty in exprs]
            value, why = F.coalesce(*shaped), ""
        plan.append((pos, safe_name(r["field_name"], used), text(r["required"]).upper() in REQUIRED_FLAGS, rule, value, why))

    if grain == "claim":
        base = per_claim(requests)
    elif grain == "line":
        base = SILVER["claim_line"].join(good_claims, "src_claim_key").join(per_claim(requests), "src_claim_key", "left")
    else:
        base = SILVER[grain]
    out = base.select(*[value.alias(name) for _, name, _, _, value, _ in plan])
    table_name = "out_" + clean_name(product) + "_" + clean_name(out_file)
    out_counts[(product, out_file)] = (table_name, grain, save(out, table_name))
    filled = spark.table(tbl(table_name)).agg(*[F.count(F.col(f"`{name}`")).alias(name) for _, name, _, _, _, _ in plan]).collect()[0]
    for pos, name, req, rule, _, why in plan:
        status = "filled" if filled[name] else ("empty: " + (why or "no value in this run"))
        field_status.append((product, out_file, pos, name, req, rule, status))

# ---- EM: the EM claims file, rebuilt from the common model by reading the inbound mapping backwards
first_map = {}
for m_ in sorted(mapping, key=lambda x: x["seq"]):
    if m_["field_position"] is not None:
        k = (m_["record_type"], m_["field_position"])
        if m_["load_status"] == "loaded":
            if k not in first_map or first_map[k]["load_status"] != "loaded":
                first_map[k] = m_
        else:
            first_map.setdefault(k, m_)

records_in = spark.table(tbl("xref_claim_record")).join(good_claims, "src_claim_key")
em_parts, em_reason = [], {}
for rt in RECORD_TYPES:
    base = records_in.filter(F.col("record_type") == rt)
    is_line = rt in LINE_RECORDS
    by_table, exprs = {}, {}
    for f in fields_of[rt]:
        pos = f["field_position"]
        m_ = first_map.get((rt, pos))
        if pos == RECORD_TYPE_POSITION:
            exprs[pos] = F.lit(rt)
        elif pos == CLAIM_KEY_POSITION:
            exprs[pos] = F.col("src_claim_key")
        elif is_line and pos == LINE_POSITION[rt]:
            exprs[pos] = F.col("src_line_counter").cast("string")
        elif m_ is None:
            em_reason[(rt, pos)] = "not in the common model"
        elif m_["load_status"] != "loaded":
            em_reason[(rt, pos)] = "mapping not loaded yet"
        elif m_["model_column"] not in SILVER_TYPES[m_["model_table"]]:
            em_reason[(rt, pos)] = "model column missing"
        elif TABLE_GRAIN[m_["model_table"]] == "distinct" and m_["model_table"] not in TABLE_KEY:
            em_reason[(rt, pos)] = "model table has no key to reach it from a claim"
        else:
            by_table.setdefault(m_["model_table"], []).append((f"p{pos}", m_["model_column"], m_["slot_no"]))
            exprs[pos] = F.col(f"p{pos}")

    def shaped(table, c):
        col = F.col(f"`{c}`")
        return F.date_format(col, "yyyyMMdd") if SILVER_TYPES[table][c] == "date" else col.cast("string")

    for table, reqs in by_table.items():
        grain = TABLE_GRAIN[table]
        if grain == "claim":
            part, on = SILVER[table].select("src_claim_key", *[shaped(table, c).alias(a) for a, c, _ in reqs]), ["src_claim_key"]
        elif grain == "line" and is_line:
            part = SILVER[table].select("src_claim_key", "src_line_no", *[shaped(table, c).alias(a) for a, c, _ in reqs])
            on = ["src_claim_key", "src_line_no"]
        elif grain == "line":
            part = SILVER[table].groupBy("src_claim_key").agg(*[F.min_by(shaped(table, c), F.col("src_line_counter")).alias(a) for a, c, _ in reqs])
            on = ["src_claim_key"]
        elif grain == "slot":
            part = SILVER[table].filter(F.col("src_record") == rt).groupBy("src_claim_key", "src_line_no").agg(
                *[(F.max(F.when(F.col("src_slot_no") == n, shaped(table, c))) if n else F.max(shaped(table, c))).alias(a) for a, c, n in reqs]
            )
            on = ["src_claim_key", "src_line_no"]
        else:
            key = TABLE_KEY[table]
            link = spark.table(tbl("xref_claim_" + table)).groupBy("src_claim_key").agg(F.min(key).alias(key))
            part, on = link.join(SILVER[table], key).select("src_claim_key", *[shaped(table, c).alias(a) for a, c, _ in reqs]), ["src_claim_key"]
        base = base.join(part, on, "left")
    last = fields_of[rt][-1]["field_position"]
    cells = [F.coalesce(exprs[p], F.lit("")) if p in exprs else F.lit("") for p in range(1, last + 1)]
    em_parts.append(base.select("line_no", "record_type", "src_claim_key", F.array_join(F.array(*cells), DELIM).alias("raw_line")))

em_out = em_parts[0]
for part in em_parts[1:]:
    em_out = em_out.unionByName(part)
n_em = save(em_out, "out_em_claims_file")

# Which positions carry a value, and how the rebuilt file compares with the file that arrived.
def cells_of(df):
    return (
        df.withColumn("record_type", F.split("raw_line", "\\" + DELIM).getItem(RECORD_TYPE_POSITION - 1))
        .select("line_no", "record_type", F.posexplode(F.split("raw_line", "\\" + DELIM)).alias("p", "value"))
        .withColumn("field_position", F.col("p") + 1).withColumn("value", F.trim("value")).filter("value <> ''").drop("p")
    )

rebuilt = cells_of(spark.table(tbl("out_em_claims_file")))
arrived = cells_of(bronze.join(spark.table(tbl("out_em_claims_file")).select("line_no"), "line_no"))
em_filled = {(r["record_type"], r["field_position"]) for r in rebuilt.select("record_type", "field_position").distinct().collect()}
cmp = arrived.alias("a").join(rebuilt.alias("b"), ["line_no", "field_position"], "left").agg(
    F.count("*").alias("values_in_the_file"),
    F.sum(F.when(F.col("a.value") == F.col("b.value"), 1).otherwise(0)).alias("same_after_rebuild"),
    F.sum(F.when(F.col("b.value").isNotNull() & (F.col("a.value") != F.col("b.value")), 1).otherwise(0)).alias("different_after_rebuild"),
    F.sum(F.when(F.col("b.value").isNull(), 1).otherwise(0)).alias("missing_after_rebuild"),
)
save(cmp, "out_em_round_trip")

em_file = "EM claims file"
for i, f in enumerate(layout):
    k = (f["record_type"], f["field_position"])
    m_ = first_map.get(k)
    status = "filled" if k in em_filled else "empty: " + em_reason.get(k, "no value in this run")
    field_status.append(("EM", em_file, i + 1, f["record_type"] + ": " + f["field_name"], f["required"] == "M", m_["rule"] if m_ else "", status))
out_counts[("EM", em_file)] = ("out_em_claims_file", "record", n_em)

save(
    spark.createDataFrame(field_status, "product STRING, output_file STRING, field_position INT, field_name STRING, required BOOLEAN, rule STRING, status STRING"),
    "out_field_status",
)

# COMMAND ----------

# MAGIC %md
# MAGIC **Each product output: how many fields are filled.** This is the overlap finding, now measured on real tables.

# COMMAND ----------

fs = spark.table(tbl("out_field_status"))
out_summary_rows = (
    fs.groupBy("product", "output_file").agg(
        F.count("*").alias("fields"),
        F.sum(F.when(F.col("status") == "filled", 1).otherwise(0)).alias("fields_filled"),
        F.sum(F.when(F.col("required"), 1).otherwise(0)).alias("required_fields"),
        F.sum(F.when(F.col("required") & (F.col("status") == "filled"), 1).otherwise(0)).alias("required_filled"),
    ).orderBy("product", "output_file").collect()
)
out_summary = [
    (r["product"], r["output_file"], out_counts[(r["product"], r["output_file"])][1], out_counts[(r["product"], r["output_file"])][2],
     r["fields"], r["fields_filled"], r["required_fields"], r["required_filled"])
    for r in out_summary_rows
]
save(
    spark.createDataFrame(out_summary, "product STRING, output_file STRING, one_row_per STRING, rows LONG, fields LONG, fields_filled LONG, required_fields LONG, required_filled LONG"),
    "out_coverage",
)
display(spark.table(tbl("out_coverage")).orderBy("product", "output_file"))

# COMMAND ----------

# MAGIC %md
# MAGIC **The EM file rebuilt from the common model, compared with the file that arrived** (good claims only)

# COMMAND ----------

display(spark.table(tbl("out_em_round_trip")))

# COMMAND ----------

# MAGIC %md
# MAGIC **Why fields are empty**

# COMMAND ----------

display(fs.filter("status <> 'filled'").groupBy("product", "output_file", "status").count().orderBy("product", "output_file", "status"))

# COMMAND ----------

# MAGIC %md
# MAGIC **Required fields that are empty**

# COMMAND ----------

display(fs.filter("required and status <> 'filled'").orderBy("product", "output_file", "field_position"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6. One claim followed through
# MAGIC The first claim of the file: its lines as they arrived (shortened), then its rows in the common model.

# COMMAND ----------

ONE = "CLM00001"
display(
    parsed.filter(F.col("src_claim_key") == ONE)
    .select("line_no", "record_type", F.size("f").alias("fields"), F.substring("raw_line", 1, 150).alias("start_of_line"))
    .orderBy("line_no")
)

# COMMAND ----------

display(spark.table(tbl("cdm_claim_header")).filter(F.col("src_claim_key") == ONE))

# COMMAND ----------

display(spark.table(tbl("cdm_claim_line")).filter(F.col("src_claim_key") == ONE).orderBy("src_line_counter"))

# COMMAND ----------

display(spark.table(tbl("cdm_claim_diagnosis")).filter(F.col("src_claim_key") == ONE).orderBy("src_record", "src_line_counter", "src_slot_no"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 7. Picture of the run
# MAGIC Every number is read from the tables, so it changes when the layout, the mapping or the data change.

# COMMAND ----------

def n(name):
    return spark.table(tbl(name)).count()


dq_rows = spark.table(tbl("dq_results")).orderBy("table_name", "rule").collect()
n_pass = sum(1 for r in dq_rows if r["result"] == "pass")
n_fail = len(dq_rows) - n_pass
held_rows = spark.table(tbl("cdm_claim_dq_status")).filter("dq_status = 'held'").collect()
n_good = n("cdm_claim_dq_status") - len(held_rows)
n_map = len(mapping)
n_map_loaded = sum(1 for m_ in mapping if m_["load_status"] == "loaded")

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


def note_box(kind, title, body):
    return (
        f'<div style="{STY[kind]}">'
        f'<div style="font-weight:600;font-size:14px;color:#191919">{title}</div>'
        f'<div style="font-size:12px;color:#555">{body}</div></div>'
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
UNIT = {"claim": "claims", "line": "service lines", "slot": "codes", "distinct": "rows"}

cols = [
    column("src", "SOURCE", "What the client sends", [
        box("src", "EM claims layout", len(layout), f"fields in {len(RECORD_TYPES)} record types"),
        box("src", "Test EM claims file", len(lines), "lines"),
        box("src", "Claims in the file", N_CLAIMS + 1, "claims"),
    ]),
    column("bronze", "BRONZE", "As received, unchanged", [
        box("bronze", "Raw claims table", n("bronze_em_claims_raw"), "rows"),
    ]),
    column("silver", "SILVER", "Common model", [
        box("silver", t.replace("_", " "), silver_counts[t], UNIT[TABLE_GRAIN[t]]) for t in TABLE_GRAIN
    ]),
    column("gold", "GOLD", "Product files, good claims only", [
        box("gold", f"{p} {f}", rows, f"rows &nbsp;|&nbsp; {filled} of {n_fields} fields filled")
        for p, f, _, rows, n_fields, filled, _, _ in out_summary
    ]),
]

mappings_html = (
    '<div style="display:flex;gap:10px;margin-bottom:12px">'
    f'<div style="{MAPBOX}"><b>Layout table</b>: {len(all_layout)} fields of all three products. {len(layout)} are the EM claims file. '
    "The test file is made from it, field by field.</div>"
    f'<div style="{MAPBOX}"><b>Mapping table, direction in</b>: {n_map} rows. '
    f"<b>{n_map_loaded}</b> loaded by the load job, <b>{n_map - n_map_loaded}</b> not loaded yet.</div>"
    f'<div style="{MAPBOX}"><b>Mapping table, direction out</b>: {len(field_status)} fields in {len(out_summary)} product files. '
    f"<b>{sum(1 for x in field_status if x[6] == 'filled')}</b> filled from the EM claims file.</div>"
    "</div>"
)

fail_items = "".join(
    f'<li>{r["rule"]} <span style="color:#555">({r["table_name"]}, {r["rows_failed"]} failed, {r["effect"]})</span></li>'
    for r in dq_rows if r["result"] == "fail"
) or "<li>none</li>"
held_items = "".join(f'<li><b>{r["src_claim_key"]}</b>: {r["dq_reason"]}</li>' for r in held_rows) or "<li>none</li>"
quality = (
    '<div style="margin-top:14px;border:1.5px solid #7d8793;border-radius:8px;padding:12px 14px;background:#fff">'
    '<div style="font-weight:700;letter-spacing:.06em;font-size:13px;color:#191919">QUALITY CHECKS ON SILVER</div>'
    '<div style="margin-top:6px;font-size:14px;color:#191919">'
    f'<b>{len(dq_rows)}</b> rules: '
    f'<span style="background:#dff3e4;border-radius:4px;padding:2px 8px"><b>{n_pass}</b> pass</span> '
    f'<span style="background:#fbe0de;border-radius:4px;padding:2px 8px"><b>{n_fail}</b> fail</span>'
    f' &nbsp; Claims: <span style="background:#dff3e4;border-radius:4px;padding:2px 8px"><b>{n_good}</b> good</span> '
    f'<span style="background:#fbe0de;border-radius:4px;padding:2px 8px"><b>{len(held_rows)}</b> held back</span></div>'
    '<div style="display:flex;gap:30px;margin-top:6px;font-size:13px;color:#191919">'
    f'<div>Failed rules:<ul style="margin:4px 0 0 18px;padding:0">{fail_items}</ul></div>'
    f'<div>Held claims, placed in the test file on purpose:<ul style="margin:4px 0 0 18px;padding:0">{held_items}</ul></div>'
    "</div></div>"
)

html = (
    '<div style="font-family:Segoe UI,Arial,sans-serif;background:#ffffff;padding:18px;border-radius:10px;max-width:1250px">'
    '<div style="font-size:20px;font-weight:600;color:#191919">Claims reference demo, version 7: what just ran</div>'
    '<div style="font-size:13px;color:#555;margin-bottom:14px">'
    "One EM claims file in, product files out for QI (HEDIS), Retro and EM. Two tables drive everything: the layout and the mapping. "
    "Made-up values. Counts are read from the tables.</div>"
    + mappings_html
    + '<div style="display:flex;gap:6px;align-items:flex-start">'
    + ARROW.join(cols)
    + "</div>"
    + quality
    + "</div>"
)
displayHTML(html)
