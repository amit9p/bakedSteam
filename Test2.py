Use "catalog_all".

QI side: rows where product = QI and file_or_record is VISIT_IN.
EM side (candidates): rows where product = EM, scope = in, and entity is not control. Read all of these candidates before matching. If that is too much for one pass, work through the QI fields in groups by entity, and tell me you did.

Write to the sheet named "field_detail". Add rows below the existing ones. Do not change the rows already there, and do not change other sheets.

One row per QI field, in the QI spec order, with these columns:
QI file, QI field_name, QI description, entity, common_name, status, EM record, EM field_name, other EM matches, difference, confidence, reason

- status = one of:
  Common: an EM field carries the same information.
  Derivable: no direct EM field, but it can be worked out from EM fields. Say how in reason.
  QI only: EM does not carry it.
- EM record and EM field_name = the best matching EM field. Copy the names exactly from catalog_all. Prefer the professional claim record when the same field is in both institutional and professional, and list the institutional one in other EM matches.
- other EM matches = other EM fields carrying the same information. Separate with semicolons.
- common_name = a plain name, for example claim_id or service_from_date.
- difference = what differs: data type, length, format, code values, required flag. Blank if none.
- confidence = high, medium or low. If unsure, mark low and say why.
- Match on meaning, using the descriptions. Do not invent EM fields.

When done, give me the counts of Common, Derivable and QI only, split by entity.
