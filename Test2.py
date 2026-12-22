Step 0. Set up (10 minutes)

1. On the office laptop, create a folder named HE_Analysis.
2. Inside it, create three folders:
   ◦ 01_specs_copies
   ◦ 02_catalog
   ◦ 03_analysis
3. Copy these three files into 01_specs_copies. Copy, don't move, and don't work on the SharePoint originals.
   ◦ Member_CSV_Layout_v2.6 (EM member spec)
   ◦ CSV_Medical_with_Dental_1.5.3.41 (EM claims spec)
   ◦ The QI input spec Excel file
4. If the folder is in OneDrive, turn AutoSave off when you open each copy. Or keep the folder on the local disk.
5. Open one of the copies and check that Claude in Excel opens.

Steps 1 to 5 are unchanged from my last message. I added one small line to step 1: save each spec copy after its run.

The complete version is in your folder as claude_output\aria\he-overlap-analysis-one-day-steps.md, and in Project-ARIA. It also shows in the chat sidebar.


---------

Step 1. Catalog the three specs (3 runs, about 1 hour)

Open each spec copy, paste this prompt, and change only the three values.

This workbook is an input file specification. I want a clean catalog of its fields.

Add one new sheet named "catalog". Do not change, clear or delete any existing sheet.

Put one row per field, with these columns in this order:
product, file_or_record, field_name, description, data_type, length, format, required, code_values, lob_applicability, entity, source_sheet, source_row

Values for this run:
- product = [PRODUCT]
- lob_applicability = [LOB]
- Read the fields from: [SHEETS]
- file_or_record = the name of the file or record type the field belongs to, as the spec names it.

Rules:
- Copy field_name, description, data_type, length and format exactly as written. Do not reword.
- required = as the spec says.
- code_values = the allowed values if the spec lists them, otherwise blank.
- entity = one of: member, enrollment, claim header, claim line, diagnosis, procedure, provider, payer, pharmacy, lab, control, other. Choose from the meaning of the field.
- If something is not stated in the spec, leave the cell blank. Do not guess.

When done, tell me how many rows you wrote per file_or_record, and list any fields you were unsure about.
Run 	Spec 	PRODUCT 	LOB 	SHEETS
1 	EM member spec 	EM 	ACA 	all sheets
2 	EM claims spec 	EM 	all 	all record layout sheets
3 	QI spec 	QI 	all 	MEMBER_IN, ENROLLMENT_IN, VISIT_IN, PROVIDER_IN, PROV_PRAC_TYPE_IN

Check each run: row counts look right (run 1 = 41), and three random fields match the original.

Step 2. Put the three catalogs in one workbook (10 minutes)

1. Create a new workbook HE_Spec_Catalog_v0.1.xlsx in 02_catalog.
2. In each spec, right-click the "catalog" sheet, choose Move or Copy, pick the new workbook, and tick "Create a copy".
3. Rename them cat_em_member, cat_em_claims, cat_qi.

Step 3. Combine and make the entity grid (run 4)

This workbook has three sheets, cat_em_member, cat_em_claims and cat_qi, with the same columns.

1. Add a sheet "catalog_all" with all rows from the three sheets, one header row.
2. Add a sheet "entity_grid": one row per entity, with columns
   entity, EM field count, EM files or records, QI field count, QI files, note.
   Count from catalog_all. Do not estimate.

Do not change the three cat_ sheets.

Step 4. Field matching, the detail page (run 5, repeated per group)

Run this three times. Change the entity list each time: first member, enrollment, then claim header, claim line, diagnosis, procedure, then provider.

Use "catalog_all". Work only on rows where entity is one of: [ENTITY LIST].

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

Step 5. The overview page (run 6)

Add a sheet named "overview". Do not change other sheets.

1. A table with one row per entity: entity, Common, EM only, QI only, total, percent common.
   Use COUNTIFS formulas on "field_detail", so the numbers update if I correct a row.
2. A total row.
3. A stacked bar chart from the table: one bar per entity, three parts (Common, EM only, QI only).
4. Under the chart, list the QI only fields grouped by QI file, with a count per file.

That last list is the delta: what an EM client would still have to send to use QI.

What you have at the end of today

One workbook with: catalog_all, entity_grid, field_detail (the detail page) and overview (the numbers and chart).

How to showcase it

1. Open overview. Say: "Across EM and QI, this share of fields is common, this much is EM only, this much is QI only."
2. Point at one entity, say member, and switch to field_detail filtered on member. Show one matched pair with a difference in format. That is Surya's "a and a prime".
3. Go back to the QI only list. Say: "An EM client adding QI would send only this."
4. Close with: "This is a first pass from the specs. Yelena is reviewing the matches."

Two things to keep in mind

• The matches are Claude's draft. Review the low and medium rows yourself before showing anyone, and label the workbook "draft" until Yelena has looked.
• The EM member CSV is ACA only. For Medicare Advantage, EM gets member details from the member record on the claim. So expect the member overlap for Medicare to come from that record, not from the member CSV. The lob_applicability column keeps this visible.

Tomorrow we start the model from field_detail, and I'll walk you through that and the synthetic data then. Send me the counts after each run and I'll help you check them.
