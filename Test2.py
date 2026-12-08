On the "Entity summary" sheet only. Do not clear any cells or ranges. Do not change any other sheet.
1. In cell D26, replace the text with: Numbers 'marked'; first seven entities
2. Set the fill colour of cells D5, D7 and D8 to the same light green used for the "Yes" cells. Do not change their text.
Tell me the text of D5, D7, D8 and D26 after the change.



Do not clear any cells or ranges. Do not delete or rewrite any cell text. Only set fill colour and font formatting on the existing cells, one step at a time, exactly as I asked. If a step would need clearing anything, skip it and tell me.

On the "Entity summary" sheet only. Do not change any text except where stated. Do not change any other sheet.
In the EM, QI and Retro columns of the entity table (rows 2 to 21): fill cells that start with "Yes" light green; cells that start with "No" followed by a space, a bracket or nothing light red; cells that say "To confirm" or start with "Not marked", "0 / 0" or "Optional" light yellow; leave the rest unfilled.
Make the header row of the entity table and the header row of the sources table dark blue with white bold text. Freeze the top row.
In the sources table, change the "Used for" cell of the HE DataSpec_Comparison row to "Numbers 'marked'; first seven entities".



On the "Entity summary" sheet only. Keep the formatting. Do not change any other sheet.

1. Change these cells in the QI column:
Member: "Yes, MEMBER_IN (28 marked; 70 in spec)"
Enrollment: "Yes, ENROLLMENT_IN (46 in spec)"
Member PCP: "Yes, ENROLLMENT_PCP_IN (7 in spec); 0 marked"
Provider: "Yes, PROVIDER_IN (31 in spec), PROV_PRAC_TYPE_IN (5); 0 marked"
Medical claim header: "Yes, VISIT_IN (68 marked; 145 in spec)"
Pharmacy claim: "Yes, RX_IN (9 marked; 33 in spec)"
Lab results: "Yes, LAB_IN (29 in spec)"
Immunization: "Yes (CVX in VISIT_IN and EMR_IN)"
CMS files: "Yes: LISHIST_IN, MONTHLY_MBR_IN, PDE_IN, TRR_IN"
Plan: "Yes, PRODUCT_IN (13), PRODUCT_ROLLUP_IN (5)"

2. Rename the entity "Plan" to "Plan / product".

3. Add these rows at the end of the entity table, directly after the last entity row. Columns are Entity | EM | QI | Retro | Tab in sheet | Note:
Clinical (EMR) data | No | Yes, EMR_IN (96 in spec) | To confirm | No tab | Required for ECDS measures
Provider organization and groups | To confirm | Yes: ORGANIZATION_IN (16), PROVIDER_GROUP_IN, PROVIDER_GROUP_MAPPING_IN, PROVIDER_PARENT_SYSTEM_IN | To confirm | No tab | May merge into Provider
Provider location | Billing address on claim only | Yes: LOCATION_IN (33), PROVIDER_LOCATION_IN (6) | To confirm | No tab | Needed for chases, not for measure runs
Employer | To confirm | Optional, EMPLOYER_IN (21) | To confirm | No tab | Optional in QI
Pregnancy delivery | To confirm | DELIVERY_IN (18), not required | To confirm | No tab | Not required for measure runs
Survey sample (QHP) | No | QHP_IN (17), only for Exchange survey clients | To confirm | No tab | May not belong in the model
QI control and mapping files | Not applicable | CODE_MAP_IN, CUSTOM_DESC_IN, COT_FILE, FILE_ID_IN, EHR mapping files, SUBMISSION_IN | Not applicable | No tab | Probably not in the common model

4. Replace the note line under the entity table with: "Numbers marked = fields marked in HE DataSpec_Comparison. Numbers 'in spec' = field counts from the product's own spec. Draft, not confirmed with product owners."

5. In the sources table, change the QI spec row to: Source = "MY 2026 Quality Engine Input Specifications.xlsx (V1, 4/3/2026)"; What it is = "QI input spec"; Where it is = "Consolidated Data Spec > Cross Product Integration > EM to Quality"; Used for = "QI column: all 31 input files".

Keep the note line and the sources table below the entity table, with one blank row between them. Tell me the final row count of the entity table.
