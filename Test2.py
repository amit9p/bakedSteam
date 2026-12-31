Combine existing sheets into two export sheets. Do not change any existing sheet.

1. Sheet "he_layout": every field of every file, all products.
Columns: product, file, record_type, field_position, field_name, description, data_type, length, format, required, code_values, entity, fixed_value, is_field, is_record_key, generator, one_row_per, note.
- EM rows: every row of "em_layout". product = EM, file = EM claims file, one_row_per blank.
- QI and Retro rows: every row of "out_layout". file = output_file. one_row_per comes from "out_files" for that file. record_type, code_values, entity, fixed_value, is_record_key and generator blank. is_field = yes.

2. Sheet "he_map": every link between a field and a model column, all products.
Columns: product, direction, file, record_type, field_name, field_position, model_table, model_column, source_priority, rule, rule_arg, note.
- EM rows: every row of "em_inbound_map". product = EM, direction = in, file = EM claims file.
- QI and Retro rows: every row of "out_layout", including the not_available ones. direction = out, file = output_file. record_type and source_priority blank.

Write values, not formulas. Keep field_name exactly as in the source sheets.

When done, show me the row counts of both sheets by product and direction. I expect he_layout 2,448 EM and 293 QI and Retro, and he_map 615 in and 293 out.
