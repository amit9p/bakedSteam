Build export sheets for a Databricks demo. Do not change any existing sheet.

1. Sheet "em_layout": one row per field of the EM claims spec, for the records that have scope = in on "catalog_all" (100, 150, 20I, 20P, 40I, 40P, 310, 431). Keep the spec order.
Columns:
- record_type: the short code, such as 150 or 20P.
- field_position: 1, 2, 3 and so on within the record, in spec order. Count every field of that record, including ones marked out of scope, so the position matches the real file.
- field_name: exactly as in catalog_all.
- description, data_type, length, format, required, code_values, entity, scope: as in catalog_all.
- fixed_value: the code value when the spec gives exactly one fixed value for the field. Otherwise blank.
- is_field: no for rows that are titles or notes and not a field in the file. Otherwise yes.
- is_record_key: yes for fields that identify the record type or link the record to its claim or service line, such as the record key, claim number or line number. Otherwise no.
- generator: a hint for making test values. Use one of: record_type, claim_id, line_number, member_id, person_last_name, person_first_name, date, gender, npi, tax_id, diagnosis_code, procedure_code, revenue_code, place_of_service, bill_type, amount, units, state, zip, city, address, fixed, text, blank. Use fixed when fixed_value is filled. Use blank for optional fields that model_v0_1 does not use. Use text only for required fields that fit nothing else.

2. Sheet "em_inbound_map": one row per pair of EM field and model column, taken from the "EM source" column of "model_v0_1". Split the cells that list several sources.
Columns: model_table, model_column, record_type, field_name (must match em_layout exactly), field_position (from em_layout), source_priority, rule, rule_arg, em_transform (the text from model_v0_1), criticality_EM, note.
- source_priority: 1, 2, 3 when one model column has several sources in the same record type. 1 is the preferred one. Say why in note.
- rule: one of copy, date, int, decimal, slot, lookup_code, other. Use slot for repeating code slots that become rows, with the slot number in rule_arg. Use other when the transform needs logic that is not on this list, and explain in note.

3. Sheet "em_layout_summary" with these small tables:
- per record_type: total rows, rows with is_field = yes, rows mapped to the model.
- per record_type: the field names with is_record_key = yes.
- em_inbound_map rows by model_table and rule.
- number of model columns with more than one source in the same record type.
- mappings whose field_name was not found in em_layout.

Do not invent fields. Put any doubt in note. When done, show me em_layout_summary.
