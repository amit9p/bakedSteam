

This workbook has three sheets, cat_em_member, cat_em_claims and cat_qi, with the same columns.

1. Add a sheet "catalog_all" with all rows from the three sheets, one header row. Do not drop any row.

2. Add three columns at the end of catalog_all: scope, scope_reason, repeat.

   scope = in or out. Rules, in this order:
   - All QI rows: in.
   - EM rows from the Member CSV file (cat_em_member): out. Reason: "ACA only, not Medicare Advantage".
   - EM claims rows where file_or_record is 00 Header or 01 Trailer: out. Reason: "file control record".
   - EM claims rows from 20D Record or 40D Record: out. Reason: "dental, later phase".
   - EM claims rows from 320, 330, 340, 350, 432, 433, 434 or 435: out. Reason: "repeated other-insurance record".
   - EM claims rows whose field_name is a Record row, a KEY row or Filler: out. Reason: "control or filler".
   - All other EM claims rows (100, 150, 20I, 20P, 40I, 40P, 310, 431): in.

   repeat = yes or no, for EM rows with scope = in only. Compare field_name after trimming spaces and ignoring case. The first time a field_name appears, repeat = no. If the same field_name appears again in a later record, repeat = yes. For all other rows leave repeat blank.

3. Add a sheet "entity_grid": one row per entity, with columns
   entity, EM fields in scope (repeat = no), EM records, QI fields, QI files, note.
   Count from catalog_all. Do not estimate.

Do not change the three cat_ sheets.

When done, tell me:
- total rows in catalog_all
- EM rows by scope_reason
- EM rows with scope = in, split by repeat = no and repeat = yes
- the entity_grid table

^^^^^^^^^
Step 1. Member CSV file

1. Open Member_CSV_Layout_v2.6 from 01_specs_copies. (You have this open now.)
2. Paste this prompt and send.
This workbook is an input file specification. I want a clean catalog of its fields.

Add one new sheet named "catalog". Do not change, clear or delete any existing sheet.

Put one row per field, with these columns in this order:
product, file_or_record, field_name, description, data_type, length, format, required, code_values, lob_applicability, entity, source_sheet, source_row

Values for this run:
- product = EM
- lob_applicability = ACA
- Read the fields from: all sheets that define fields (Layout, the header and trailer sheets). Skip the CSV sample sheet.
- file_or_record = Member CSV, followed by the record name if the sheet is a header or trailer record.

Rules:
- Copy field_name, description, data_type, length and format exactly as written. Do not reword.
- In this spec: "Usage" is the required column, "Comments" is the description, and "Sample/Valid Values" holds the format and code values. Use the "Category" column to help choose the entity.
- code_values = the allowed values if the spec lists them, otherwise blank.
- entity = one of: member, enrollment, claim header, claim line, diagnosis, procedure, provider, payer, pharmacy, lab, control, other. Choose from the meaning of the field.
- If something is not stated in the spec, leave the cell blank. Do not guess.

When done, tell me how many rows you wrote per file_or_record, and list any fields you were unsure about.
3. Check: a sheet "catalog" exists, with about 41 rows for the main layout. Compare three fields with the Layout sheet.
4. Save with Ctrl+S. Close the file.

Step 2. Claims file

1. Open CSV_Medical_with_Dental_1.5.3.41 from 01_specs_copies.
2. Open Claude. Start a fresh chat.
3. Paste this prompt and send.
This workbook is an input file specification. I want a clean catalog of its fields.

Add one new sheet named "catalog". Do not change, clear or delete any existing sheet.

Put one row per field, with these columns in this order:
product, file_or_record, field_name, description, data_type, length, format, required, code_values, lob_applicability, entity, source_sheet, source_row

Values for this run:
- product = EM
- lob_applicability = all
- Read the fields from: every sheet that defines the fields of a record type. Skip cover, change history, instruction and sample sheets.
- file_or_record = the record type the field belongs to, as the spec names it (for example the record number and name).

Rules:
- Copy field_name, description, data_type, length and format exactly as written. Do not reword.
- The column names in this spec may differ from mine. Map them by meaning, and tell me which spec column you used for each of my columns.
- required = as the spec says.
- code_values = the allowed values if the spec lists them, otherwise blank.
- entity = one of: member, enrollment, claim header, claim line, diagnosis, procedure, provider, payer, pharmacy, lab, control, other. Choose from the meaning of the field.
- If something is not stated in the spec, leave the cell blank. Do not guess.

When done, tell me how many rows you wrote per file_or_record, which sheets you skipped, and list any fields you were unsure about.
4. Check: the row count per record type looks right. Compare three fields with the original.
5. Save. Close the file.

Step 3. QI file

1. Open MY 2025 Quality Engine Input Specifications V3 (the Excel one) from 01_specs_copies.
2. Open Claude. Start a fresh chat.
3. Paste this prompt and send.
This workbook is an input file specification. I want a clean catalog of its fields.

Add one new sheet named "catalog". Do not change, clear or delete any existing sheet.

Put one row per field, with these columns in this order:
product, file_or_record, field_name, description, data_type, length, format, required, code_values, lob_applicability, entity, source_sheet, source_row

Values for this run:
- product = QI
- lob_applicability = all
- Read the fields from only these input files: MEMBER_IN, ENROLLMENT_IN, VISIT_IN, PROVIDER_IN, PROV_PRAC_TYPE_IN. If a sheet name is slightly different, use the closest match and tell me.
- file_or_record = the input file name, for example MEMBER_IN.

Rules:
- Copy field_name, description, data_type, length and format exactly as written. Do not reword.
- The column names in this spec may differ from mine. Map them by meaning, and tell me which spec column you used for each of my columns.
- required = as the spec says.
- code_values = the allowed values if the spec lists them, otherwise blank.
- entity = one of: member, enrollment, claim header, claim line, diagnosis, procedure, provider, payer, pharmacy, lab, control, other. Choose from the meaning of the field.
- If something is not stated in the spec, leave the cell blank. Do not guess.

When done, tell me how many rows you wrote per file_or_record, and list any fields you were unsure about.
4. Check: five file names appear in the file_or_record column. Compare three fields with the original.
5. Save.

Step 4. Put the three catalogs in one new workbook (by hand, no prompt)

1. In Excel: File, New, Blank workbook. Save it as HE_Spec_Catalog_v0.1.xlsx in 02_catalog. Keep it open.
2. Open the member CSV copy. Right-click the "catalog" tab, then Move or Copy. In "To book" choose HE_Spec_Catalog_v0.1.xlsx. Tick "Create a copy". OK.
3. In the new workbook, rename that tab to cat_em_member.
4. Do the same from the claims copy. Rename the tab to cat_em_claims.
5. Do the same from the QI copy. Rename the tab to cat_qi.
6. Save the new workbook. Close the three spec files.

From here on, everything happens in HE_Spec_Catalog_v0.1.xlsx.

Step 5. Combine and entity grid

Open Claude in the new workbook. Paste and send.

This workbook has three sheets, cat_em_member, cat_em_claims and cat_qi, with the same columns.

1. Add a sheet "catalog_all" with all rows from the three sheets, one header row.
2. Add a sheet "entity_grid": one row per entity, with columns
   entity, EM field count, EM files or records, QI field count, QI files, note.
   Count from catalog_all. Do not estimate.

Do not change the three cat_ sheets.

Step 6. Field matching: member and enrollment

Use "catalog_all". Work only on rows where entity is one of: member, enrollment.

Write to a sheet named "field_detail". Create it if it does not exist. If it exists, add rows below the existing ones. Do not change other sheets.

One row per field or matched pair, with these columns:
entity, common_name, status, EM file_or_record, EM field_name, QI file, QI field_name, difference, confidence, reason

- status = Common (EM and QI both carry this information), EM only, or QI only.
- Match on meaning, using the description, not only the name.
- common_name = a plain name, for example member_id or date_of_birth.
- difference = what differs between the two: format, length, code values, required flag. Blank if none.
- confidence = high, medium or low. If unsure, still list the pair, mark it low and say why in reason.
- Every row of catalog_all for these entities must appear exactly once. Do not invent fields.

When done, give me the counts of Common, EM only and QI only per entity.

Step 7. Field matching: claims

Use "catalog_all". Work only on rows where entity is one of: claim header, claim line, diagnosis, procedure.

Write to the sheet named "field_detail". Add rows below the existing ones. Do not change the rows already there, and do not change other sheets.

One row per field or matched pair, with these columns:
entity, common_name, status, EM file_or_record, EM field_name, QI file, QI field_name, difference, confidence, reason

- status = Common (EM and QI both carry this information), EM only, or QI only.
- Match on meaning, using the description, not only the name.
- common_name = a plain name, for example claim_id or service_from_date.
- difference = what differs between the two: format, length, code values, required flag. Blank if none.
- confidence = high, medium or low. If unsure, still list the pair, mark it low and say why in reason.
- Every row of catalog_all for these entities must appear exactly once. Do not invent fields.

When done, give me the counts of Common, EM only and QI only per entity.

Step 8. Field matching: provider and the rest

Use "catalog_all". Work only on rows whose entity is NOT one of: member, enrollment, claim header, claim line, diagnosis, procedure. That means provider, payer, pharmacy, lab, control and other.

Write to the sheet named "field_detail". Add rows below the existing ones. Do not change the rows already there, and do not change other sheets.

One row per field or matched pair, with these columns:
entity, common_name, status, EM file_or_record, EM field_name, QI file, QI field_name, difference, confidence, reason

- status = Common (EM and QI both carry this information), EM only, or QI only.
- Match on meaning, using the description, not only the name.
- common_name = a plain name, for example provider_npi.
- difference = what differs between the two: format, length, code values, required flag. Blank if none.
- confidence = high, medium or low. If unsure, still list the pair, mark it low and say why in reason.
- Every row of catalog_all for these entities must appear exactly once. Do not invent fields.

When done, give me the counts of Common, EM only and QI only per entity.

After steps 6 to 8, filter field_detail on confidence = medium or low and read those rows.

Step 9. Overview page

Add a sheet named "overview". Do not change other sheets.

1. A table with one row per entity: entity, Common, EM only, QI only, total, percent common.
   Use COUNTIFS formulas on "field_detail", so the numbers update if I correct a row.
2. A total row.
3. A stacked bar chart from the table: one bar per entity, three parts (Common, EM only, QI only).
4. Under the chart, list the QI only fields grouped by QI file, with a count per file.

Save. That workbook is your analysis: overview is the summary page and field_detail is the detail page.

If something goes wrong

• Claude asks to clear or overwrite a range: say no, and tell it "Do not clear anything. Only add."
• A run stops halfway: tell it "Continue from where you stopped. Do not repeat rows already written."
• Row counts look too low: ask "Which sheets and rows did you read? Which did you skip?"

The same steps are saved as he-overlap-analysis-one-day-steps.md in your folder and in Project-ARIA, replacing the earlier version. You are on step 1 now. Send the prompt and tell me the row count.
