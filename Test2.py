This workbook is an input file specification. I want a clean catalog of the fields that apply to Retro Review.

Add one new sheet named "catalog". Do not change, clear or delete any existing sheet.

Read the fields from only these nine sheets:
Chart Metadata, Encounter OCR Metadata, Encounter Metadata, Membership, Claims Data, Rendering Provider, Rendering Provider V2, Accepted Conditions, Disposition File.

Put one row per field, with these columns in this order:
product, file_or_record, field_name, description, data_type, length, format, required, code_values, lob_applicability, entity, source_sheet, source_row

Values:
- product = Retro
- lob_applicability = all
- file_or_record = the sheet name.

How to map this spec's columns:
- field_name = "Column Name"
- description = "Data to represent". If "Comments" has text, add it after the description, starting with "Note:".
- data_type = "Data Type"
- length = "Max Length"
- required = "Required ?", copied as written
- format = a date or number pattern, if the Example or Comments column states one
- code_values = the allowed values, if the Comments or Example column lists them. Otherwise blank.

entity = one of: member, enrollment, claim header, claim line, diagnosis, procedure, provider, payer, pharmacy, lab, clinical record, control, other. Choose from the meaning of the field. Use "clinical record" for fields that describe the chart or encounter document itself, such as file name, document type or page count.

Rules:
- Copy field names and descriptions exactly as written. Do not reword.
- If something is not stated in the spec, leave the cell blank. Do not guess.

When done, tell me how many rows you wrote per file_or_record, and list any fields you were unsure about.
