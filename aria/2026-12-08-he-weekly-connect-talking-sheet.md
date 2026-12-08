# Talking sheet — Data Models weekly connect, Tue Dec 8, 12:30 PM

Screen to share: `HE_Common_Model_Draft_v0.1.xlsx`, tab "Entity summary". Let Yelena open. Then: "I have the entity view ready. Shall I share my screen?"

## Say this (about 2 minutes)
1. "I'm working on the entities first, as Yelena suggested. This is work in progress."
2. "I took a copy of the comparison sheet and added this summary tab. Each row is one kind of data, a candidate table for the common model. The columns show whether EM, QI and Retro need it."
3. "Seven rows are the tabs of the comparison sheet. The rest I added where a product's spec needs data the sheet has no tab for. The sources are listed under the table."
4. "Claims are the shared core. EM and QI both need about 70 claim header fields."
5. "I read both EM input specs. EM carries member, PCP and provider details on every claim, and has a member enrollment file for Marketplace. The comparison sheet does not show these. EM also has payment records for up to five payers, which no tab covers."
6. "EM has no pharmacy or lab data, so QI needs its own files. EM is not a superset."
7. "Open items: the Retro spec, which Retro is meant, a few smaller QI files, and the product contacts."
8. "Is this the right level for now? Yelena, shall I share the file with you?"

## How to read a cell
- **Yes, FILE_NAME** = the product takes a file for this data (MEMBER_IN, VISIT_IN…).
- **Number in brackets** = fields marked for that product on that tab of the comparison sheet. (71) = 71 fields.
- **16 / 16, 7 / 0** in the Retro column = Edifecs Retro count / Cotiviti Retro count.
- **150 record, 100 record, 310 to 350** = names of EM record types, not counts.
- **41 fields** = size of EM's Member CSV file.
- **828 / 402 / 218** = fields in EM's hospital / professional / dental claim records.
- **Not marked** = the sheet has no X for it. Not needed, or not filled in yet.
- **No** = the spec shows the product does not take this data.
- **To confirm** = not checked yet.
- **No tab** = the comparison sheet does not cover this entity.

## If they ask
- **How did you decide the rows?** "If a product takes that kind of data, as its own file or as fields on the claim, it gets a row."
- **Are these the final tables?** "No. Candidates. Some may merge, like plan into member, and a few more may come from QI's smaller files."
- **Which Retro?** "The sheet has two columns, Edifecs and Cotiviti. I kept both. Which one do we mean?"
- **Why is EM's enrollment 'Marketplace'?** "EM's member file is titled Marketplace CSV and goes to the HHS Edge Server. I need an EM expert to confirm whether other clients send it."
- **Is the QI column complete?** "It covers the main files. QI has 31; I still need to add the smaller ones, and move to the MY 2026 spec."
- **Anything else:** "I haven't checked that yet. I'll add it to the open items."

## Not known
Retro Review spec · which Retro · QI or Engagement Hub · whether QI or Retro need payment data · whether EM's Member CSV is Marketplace only · product contacts (Surya has asked).

## Next
Add the remaining QI files · go to field level for the claim tables first · one question list with Yelena for the product calls.
