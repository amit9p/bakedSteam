No need to reword those. Next, two parts. Do not change the existing Tables A to E or the existing chart on "overview".

Part 1. In "field_detail_retro", add one new column at the end named gap_type. Do not change existing columns.
- Leave blank unless overall = Retro only.
- For Retro only rows, set one of:
  placeholder: custom or reserved fields with no fixed meaning.
  document handling: fields that describe the chart or encounter document itself or its processing, such as file name, page count, sent date, image flag, run ID, project name, chart ID.
  real gap: everything else. Information Retro needs that neither EM nor QI carries.

Part 2. On "overview":
- Change the title in A1 to "EM, QI and Retro input overlap: first pass (DRAFT)".
- Below everything already on the sheet, add a section titled "Retro Review compared with EM and QI".

Table F, by Retro file. One row per Retro file plus a total. Columns:
Retro file, total fields, All three, Retro and EM, Retro and QI, real gap, document handling, placeholder, in EM %, in QI %
- in EM % = fields where EM status is Common or Derivable, divided by total fields minus document handling minus placeholder.
- in QI % = the same for QI status.
- Use COUNTIFS formulas on field_detail_retro.

Table G, by entity. Same columns, one row per entity.

Chart: one stacked bar per Retro file with four parts: All three, Retro and EM, Retro and QI, Retro only. Show the count on each part. Use four clearly different colours.

Table H, titled "What an EM client would still need to send for Retro": list every row where EM status = None and gap_type is real gap or document handling, grouped by Retro file, with columns Retro file, Retro field_name, common_name, gap_type. Give a count per file.

Table I, titled "Candidate core fields: in all three products": list the distinct common_name values where overall = All three, with their entity, sorted by entity. Give a count per entity.

In the Assumptions list at the bottom, replace the line "Retro is not included yet." with:
- Retro files in scope: Chart Metadata, Encounter OCR Metadata, Encounter Metadata, Membership, Claims Data, Rendering Provider V2, Accepted Conditions.
- Retro left out for now: the older Rendering Provider layout, and the Disposition File (pilot).

When done, show me Table F and the counts per entity from Table I.
