# EM intro call: one-page sheet

**Friday Dec 11, 2026, 3:00–3:30 PM CT.** "HE Common Data Model : intro (Encounter Management)"
**With:** John Wilhelm (EM product manager), Yelena Shulga. Optional: Surya, Nikhil, Preston, Saravanan.
**Have open:** the one-picture slide, tab "Entity summary v2", tab "Entity detail" filtered to EM.

## Who does what

- **Amit:** opens, shows the picture and the EM column, closes.
- **Yelena:** leads the data questions (specs and lines of business). Agreed with her on Dec 10.

## 1. Open (1 min)

"Thanks for making time, John. I'm Amit, a data engineer on Surya's team, and Yelena leads our data mapping."

## 2. The picture (2 min)

"Today each Health Enablement product gets client data in its own layout, so a client with two products sends its data twice. We are defining one common model, so data comes in once and feeds several products. EM is one of the first three. Nothing changes in EM itself: it keeps getting the same file. We just need to understand what EM takes in today, and you know that best."

## 3. The EM column (3 min)

"This is our reading of what EM takes in, from your two input specs."

- Green: we found it. Claims, member, address, PCP, provider, other payers.
- Red: we did not find it. Pharmacy, lab, immunization, clinical.
- Yellow: not sure. Provider groups, employer, pregnancy delivery.

"Please correct anything that is wrong."

## 4. Hand over

"Yelena, anything you'd like to add or ask?"

## 5. Questions

**Specs**

- Are claims CSV 1.5.3.41 and Member CSV v2.6 the current specs?
- Is the input based on the 837 and 835?
- Do all clients send this CSV, or do some send other formats?

**Lines of business**

- Which does EM serve: Medicare Advantage, ACA, Medicaid?
- How does EM use the Member CSV? Is it for ACA clients only?
- For Medicare and Medicaid clients, does member data come only from the claim file?

**Coverage**

- Are the reds right: no pharmacy, lab or clinical data?
- Does EM take provider group, employer or delivery data anywhere?

**Small ones, if time**

- What is the "ECHCF mapping" column in the claims spec?
- The "Field Type" column is blank in the claims spec. Where are the data types?

## 6. Close (last 5 min)

- "Who on your team should we go to for field-level questions?"
- "Are there other documents we should read?"
- "We'll send a short summary of what we noted. Thank you."

## Do not say

- "Raw zone", "bronze, silver, gold". These are our design words, not his.
- "Products will talk to the common model." Say "EM keeps getting the same file."
- Anything about how EM processes data inside. He knows that better.

## If asked something you don't know

"Good question. Let me note it and come back to you." Then write it down.

## After the call

- Update the three yellow cells and any red that John corrects.
- Send John and Yelena a short summary with the follow-up contact.
- QI call with Jamison: Monday Dec 14, 3:30 PM CT.
