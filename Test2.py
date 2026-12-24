Add a new sheet named "README" and make it the first tab. Then move "overview" to be the second tab. Do not change the contents of any other sheet.

On README, in plain short sentences:

1. Title: "EM, QI and Retro input overlap: first pass (DRAFT)". One line under it: "Built from the specs with Claude. Matches are not yet reviewed. Scope: Medicare Advantage, HEDIS."

2. A table "What each tab is", one row per tab in the workbook, with a one-line description.

3. A table "What the labels mean", with one line and one example each for:
   Common, Derivable, QI only, real gap, extra slot, placeholder, file control,
   All three, Retro and EM, Retro and QI, Retro only, document handling, not used for MA,
   confidence (high, medium, low), scope (in, out).
   Take the examples from rows that are in the detail sheets.
   For "not used for MA", say it covers fields the Retro spec marks as ACA only, unused, or not used by Retro Review.

4. "How to review":
   - Start with overview.
   - In field_detail and field_detail_retro, filter confidence on low and medium first.
   - To correct a row, change its status or gap_type. The overview numbers update by themselves.
   - Add comments in the note or reason column.

5. "Specs used": the file name and version of each spec, taken from the catalog sheets.

6. "Known limits": copy the Assumptions lines from overview. Add: "In Table F, the 'not used for MA' column overlaps the other columns, so a row does not add up to its total."

Keep it to one screen if possible.
