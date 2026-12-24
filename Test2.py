Add review columns and a required-only summary. Do not delete or reorder any rows. Do not change existing columns or the existing tables on "overview".

1. In "field_detail_retro", add three columns in the first empty columns to the right of the last used column:
- retro_source: "chart or encounter" for Chart Metadata, Encounter OCR Metadata and Encounter Metadata. "claims" for Claims Data. "membership" for Membership. "provider" for Rendering Provider V2. "accepted conditions" for Accepted Conditions.
- cross_source: "confirm with product" when retro_source is "chart or encounter" and the overall match is All three, Retro and EM, or Retro and QI. Otherwise blank.
- retro_required: from the Retro required flag in "catalog_all". C = critical, S = situational, O = optional. If the flag is blank or has another value, write "not stated" and keep the original value in brackets.

2. In "field_detail", add two columns in the first empty columns to the right of the last used column:
- qi_required: the QI required flag from "catalog_all", written as required, optional, or "not stated".
- em_required: the required flag of the matched EM field from "catalog_all", written the same way. Blank when there is no matched EM field.

3. On "overview", below the last used row, add:
- Table J "QI required fields only": one row per QI file with: required fields, of those Common, Derivable, real gap, other, and coverage % using the same formula as Table A.
- Table K "Retro critical fields only": one row per Retro file with: critical fields, of those in EM, in QI, in both, real gap. Leave out rows with ma_applicable = no.
- Table L "Matches to confirm with product": one row per Retro file with the count of rows where cross_source = "confirm with product".
Use formulas that count from the detail sheets, so the tables update when a row is corrected.

4. On "README":
- Add to "What the labels mean": confirm with product, critical, situational, optional, not stated.
- Add to "Known limits": "A match means the specs carry the same information. It does not mean the values agree across sources. Retro chart and encounter fields matched to EM or QI are marked confirm with product." and "The EM spec gives no required flag for many fields. These show as not stated."

When done, tell me: the last row number of catalog_all, field_detail and field_detail_retro, the count of each retro_required value, the count of each qi_required and em_required value, the count of confirm with product rows, and show me Tables J, K and L.
