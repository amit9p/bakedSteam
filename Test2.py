Build a first draft of a common data model from "field_detail" and "field_detail_retro". Do not change existing sheets.

Add a sheet "model_v0_1" with one row per model column, and these columns:
table, column_name, description, data_type, length, key, tier, used_by_EM, used_by_QI, used_by_Retro, EM source, QI source, Retro source, EM transform, QI transform, Retro transform, criticality_EM, criticality_QI, criticality_Retro, note

Tables to use: member, enrollment, provider, claim_header, claim_line, claim_diagnosis, claim_procedure.

Rules:
- One model column per distinct common_name. Use the same common_name for the same information across both detail sheets. If two names mean the same thing, merge them and say so in note.
- tier = core when all three products carry it (Common or Derivable). shared when two do. supplementary when only one does.
- Leave out: placeholder, file control, extra slot, document handling, and Retro rows with ma_applicable = no.
- Sources = the record or file and the field name, copied exactly. Blank when that product does not carry it.
- Transform = what is needed to move between that product's field and the model column: none, a format or length change, a split or join, a lookup, or a calculation. For example, Retro holds procedure codes in one string and the model holds one row per code.
- data_type = string, date, integer or decimal. length = the largest length among the sources.
- key = PK or FK where it applies. Use member_id, provider_id, claim_id, and line or sequence numbers for the child tables.
- claim_diagnosis and claim_procedure hold one row per code with a sequence number, so repeat slots in QI and EM and the single string in Retro all map to them.
- criticality_QI = qi_required from "field_detail". criticality_Retro = retro_required from "field_detail_retro". criticality_EM = em_required from "field_detail", or the EM required flag in "catalog_all" when the EM field is matched only on the Retro sheet. Write "not used" when that product does not carry the column. Do not guess beyond the spec.
- When the Retro source row has cross_source = "confirm with product", start the note with "confirm with product: Retro value comes from a chart or encounter file".
- Put any other doubt in note. Do not invent fields.

Add a sheet "model_summary": one row per table with the number of core, shared and supplementary columns, the number of columns required or critical for at least one product, and the list of key columns.

Add a sheet "supplementary_feeds": the files or field groups that stay outside the core model, by product, with a field count and one line on why.

When done, show me model_summary and tell me how many columns each table has.
