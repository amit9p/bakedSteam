Merge A14:F14 and wrap the note so it runs across the table width.

Add one new sheet named "Entity summary" and move it to the first position. Do not change any other sheet.
Put this table in it starting at A1, with a bold header row, borders, wrapped text and sensible column widths:

Entity | EM | QI | Retro (Edifecs / Cotiviti) | Tab in sheet | Note
Member | Partial (11 + 6 address) | Yes, MEMBER_IN (28) | Yes (16 / 16) | Member, Member Address | EM has member details only as carried on the claim
Enrollment | No | Yes, ENROLLMENT_IN | Start and end dates only | Inside Member tab | No separate tab in the sheet
Member PCP | No | Not marked | 3 / 0 | Member_PCP |
Provider | IDs on the claim only | Yes, PROVIDER_IN | Not marked | Provider | Tab has no marks for any product
Medical claim header | Yes (71) | Yes, VISIT_IN (68) | 7 / 0 | Medical Claim Header | Biggest overlap
Medical claim service line | Yes (20) | Yes (14) | 5 / 0 | Medical Claim Service |
Pharmacy claim | No (0) | Yes, RX_IN (9) | 0 / 0 | Pharmacy Claim Inbound |
Lab results | No | Yes, LAB_IN | To confirm | No tab | From the EM-to-QI gap deck
Immunization | No | Yes (CVX) | To confirm | No tab | From the EM-to-QI gap deck
CMS files (LIS, TRR, PDE) | No | Yes, passed through | To confirm | No tab | May not belong in the model
Plan | To confirm | To confirm | To confirm | Inside Member tab | Needs a look

Below the table, add one line: "Numbers in brackets = fields marked in HE DataSpec_Comparison. Other entries from the QI spec and the EM-to-QI gap deck. Draft, not confirmed with product owners."
