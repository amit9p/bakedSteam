Use "catalog_all".

Retro side: rows where product = Retro, scope = in, and file_or_record is one of: Membership, Claims Data, Rendering Provider V2, Accepted Conditions.
EM side (candidates): rows where product = EM, scope = in, and entity is not control.
QI side (candidates): rows where product = QI.
Read the candidates before matching. You can also look at "field_detail" to see which EM field was already matched to each QI field, and reuse the same common_name for the same information.

Write to a new sheet named "field_detail_retro". Do not change other sheets.

One row per Retro field, in the spec order, with these columns:
Retro file, Retro field_name, Retro description, entity, common_name, EM status, EM record, EM field_name, QI status, QI file, QI field_name, overall, difference, confidence, reason

- EM status and QI status = one of:
  Common: that product has a field carrying the same information.
  Derivable: no direct field, but it can be worked out from that product's fields. Say how in reason.
  None: that product does not carry it.
- EM record, EM field_name, QI file, QI field_name = the best matching field. Copy the names exactly from catalog_all. Blank when the status is None.
- overall = one of:
  All three: EM status and QI status are both Common or Derivable.
  Retro and EM: only EM has it.
  Retro and QI: only QI has it.
  Retro only: neither has it.
- difference = what differs between the products: data type, length, format, code values, required flag, or shape. For example, when Retro holds several codes in one string and the others use separate fields, say so.
- confidence = high, medium or low. If unsure, mark low and say why.
- Match on meaning, using the descriptions. Do not invent fields.

When done, give me the count of each overall value, per Retro file.
