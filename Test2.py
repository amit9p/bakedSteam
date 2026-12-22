Work in this workbook. Use "field_detail" (285 rows, one per QI field) and "catalog_all".

Part 1. In field_detail, add one new column at the end named gap_type. Do not change any existing column.
- For rows where status is Common or Derivable: leave blank.
- For rows where status is QI only, set one of:
  placeholder: client-defined fields such as FIELD1 to FIELD20.
  file control: FILE_ID and similar file-level fields.
  extra slot: a repeat slot beyond what EM carries, for example DIAG_I_28 to DIAG_I_50, or a second procedure code such as CPT_2 and HCPCS_2.
  real gap: everything else. Information QI needs that EM does not carry.

Part 2. Add a sheet named "overview". Do not change other sheets.

At the top:
- Title: "EM and QI input overlap: first pass (DRAFT)"
- One line: "Scope: Medicare Advantage, HEDIS. From specs only. Matches not yet reviewed."

Table A, by QI file. One row per QI file plus a total row. Columns:
QI file, total fields, Common, Derivable, real gap, extra slot, placeholder, file control, coverage %
- coverage % = (Common + Derivable) / (Common + Derivable + real gap).
- Use COUNTIFS formulas on field_detail so the numbers update when I correct a row.

Table B, by entity. Same columns, one row per entity.

Chart: one stacked bar per QI file with three parts: Common, Derivable, real gap. Show the count on each part. Use three clearly different colours. Add a note under the chart: "Placeholder, file control and extra slot fields are left out of the chart. See Table A."

Table C, the delta: list every field where gap_type = real gap, grouped by QI file, with columns QI file, QI field_name, common_name. Give a count per file. Title it "What an EM client would still need to send for QI".

Table D, the EM side: of the EM rows in catalog_all with scope = in, count how many are named in field_detail, in the EM field_name column or in the other EM matches column. Show: EM fields in scope, EM fields used by QI, EM fields not used by QI. These can be fixed values. Say so in a note.

Table E, review list: count of rows in field_detail by confidence (high, medium, low).

At the bottom, a short "Assumptions" list:
- EM records in scope: 100, 150, 20I, 20P, 40I, 40P, 310, 431.
- Left out for now: dental records, repeated other-insurance records, file header and trailer, the ACA Member CSV.
- QI files loaded: MEMBER_IN, ENROLLMENT_IN, VISIT_IN, PROVIDER_IN, PROV_PRAC_TYPE_IN. RX_IN and LAB_IN are not loaded yet.
- Retro is not included yet.

When done, show me Table A and Table D, and the count of real gap fields per QI file.
