Build export sheets for the output side of a Databricks demo. Do not change any existing sheet.

Scope: the product input files that claim data can fill. For QI that is the visit file. For Retro, the files whose fields map to the model tables claim_header, claim_line, claim_diagnosis, claim_procedure, provider or member in "model_v0_1". Leave out files that hold only enrollment or membership data.

1. Sheet "out_files": one row per file in scope.
Columns: product, output_file, one_row_per (claim or line, as the spec describes one row of the file), fields (count), note.

2. Sheet "out_layout": one row per field of each file in scope, in spec order, taken from "catalog_all".
Columns:
- product, output_file.
- field_position: 1, 2, 3 and so on within the file.
- field_name: exactly as in catalog_all.
- description, data_type, length, format, required: as in catalog_all.
- model_table, model_column: the model column that fills this field, from the QI source or Retro source column of model_v0_1. Blank when no model column fills it.
- rule: one of copy, date_text, first_filled, join_list, slot, constant, not_available.
  copy: the value as it is.
  date_text: a date written as text in the format column.
  first_filled: several model columns in order; put them in rule_arg separated by semicolons, as table.column.
  join_list: all codes of the claim in one field; put the separator in rule_arg.
  slot: the code at one position, for repeating code fields; put the position number in rule_arg.
  constant: a fixed value; put it in rule_arg.
  not_available: no model column fills this field.
- rule_arg, note.

3. Sheet "out_summary" with these small tables:
- per product and output_file: fields, required fields, fields with a model column, required fields with a model column.
- rows by product and rule.
- the model tables used by each output_file.
- required fields with rule not_available, listed by file.

Do not invent mappings. Put any doubt in note. When done, show me out_summary.
