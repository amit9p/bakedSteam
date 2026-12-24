Work in "field_detail_retro" and "overview". Our scope is Medicare Advantage.

Part 1. In field_detail_retro, add two columns at the end: ma_applicable and ma_note. Do not change existing columns except gap_type as described below.
- Read each row's Retro description. Set ma_applicable = no when the spec says the field is left blank or not used for MA or Medicare, is for ACA, HHS or Commercial only, or is unused or obsolete. Put the spec's wording in ma_note.
- Otherwise ma_applicable = yes and ma_note blank.
- For rows where ma_applicable = no and gap_type = real gap, change gap_type to "not used for MA".

Part 2. On overview, in the Retro section:
- Tables F and G: add a column "not used for MA" that counts rows with ma_applicable = no. Real gap should now count only rows with gap_type = real gap.
- in EM % and in QI %: leave rows with ma_applicable = no out of both the top and the bottom of the division, as well as document handling and placeholder.
- Table H: leave out rows with ma_applicable = no.
- Table I: leave out a common_name if its Retro row has ma_applicable = no.
- Add one line to Assumptions: "Retro fields the spec marks as ACA only, or unused, are excluded for Medicare Advantage."
Do not change Tables A to E.

When done, list the rows you marked ma_applicable = no, and show Table F before and after.
