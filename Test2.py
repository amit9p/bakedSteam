Add the EM-only fields to the data model. Do not delete or reorder the existing rows in "model_v0_1". Do not change other sheets except where stated below.

1. Find the candidates. From "catalog_all", take the EM rows with scope = in whose record and field name do not appear in any "EM source" cell of "model_v0_1". Leave out the entities pharmacy, lab and control.

2. Group the repeats. Many EM fields repeat across record types (for example 20I and 20P, 40I and 40P) and across provider roles (billing, attending, rendering, referring and so on). Treat rows that carry the same information as one field. Give each group one common_name in snake_case.

3. Add a sheet "em_only_review" with one row per group and these columns: common_name, description, entity, proposed table, EM sources (every record and field name in the group, written as "record | field" and separated by "; "), catalog rows in the group, EM required flag (the strongest in the group: required, situational, optional, not used, not stated), data_type, largest length, added to model (yes or no), note.

4. Add rows to "model_v0_1", below the existing rows, for each group whose EM required flag is required. Fill the same 20 columns as the existing rows. tier = supplementary. used_by_EM = yes, used_by_QI = no, used_by_Retro = no. Leave the QI and Retro source and transform cells blank. criticality_QI and criticality_Retro = not used. Start the note with "EM only".
- If a group carries the same information as an existing model column, do not add a new row. Add its sources to that column's "EM source" cell and say so in that row's note and in "em_only_review".
- If a field does not fit any of the seven tables, do not force it. Keep it in "em_only_review" with proposed table = none and say why.
- Groups that are situational or optional stay in "em_only_review" only, with added to model = no.

5. Update "model_summary" so its counts include the new rows. In "supplementary_feeds", replace the EM row "In-scope fields with no QI or Retro match" with three rows: EM only and required, added to the model. EM only, situational or optional, not added. EM only, fits no table. Give the catalog row count for each.

6. Do not invent fields. Do not guess beyond the spec. Put any doubt in note.

When done, tell me: the number of candidate catalog rows, the number of groups, groups by required flag, rows added to model_v0_1, groups merged into existing columns, groups that fit no table, the new column count per table, and show me model_summary.
