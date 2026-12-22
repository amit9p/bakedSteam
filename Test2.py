--step 8

Use "catalog_all".

QI side: rows where product = QI and file_or_record is PROVIDER_IN or PROV_PRAC_TYPE_IN.
EM side (candidates): rows where product = EM, scope = in, and entity is provider. Read all of these candidates before matching.

Write to the sheet named "field_detail". Add rows below the existing ones. Do not change the rows already there, and do not change other sheets.

One row per QI field, in the QI spec order, with these columns:
QI file, QI field_name, QI description, entity, common_name, status, EM record, EM field_name, other EM matches, difference, confidence, reason

- status = Common, Derivable or QI only, with the same meaning as the rows already in field_detail.
- EM record and EM field_name = the best matching EM field. Copy the names exactly from catalog_all.
- other EM matches = other EM fields carrying the same information. Separate with semicolons.
- common_name = a plain name, for example provider_npi.
- difference = what differs: data type, length, format, code values, required flag. Blank if none.
- confidence = high, medium or low. If unsure, mark low and say why.
- Match on meaning, using the descriptions. Do not invent EM fields.

When done, give me the counts of Common, Derivable and QI only for each QI file, and the total number of rows now in field_detail.
