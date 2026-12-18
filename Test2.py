Subject: HE common data model - update on EM and QI

Hi Surya, Nikhil,

Sharing where we are after the intro calls with John (EM, Dec 11) and Jamison (QI, Dec 14). I also have a few questions at the end where I need your input.

EM

One claims layout for all LOBs. It is a flat CSV (flattened 837) and most clients send that. A few send 837 and the services team converts it. A couple send the Edifecs XML.
Separate member file (CSV), only for ACA / Marketplace clients.
LOBs are Medicare Advantage (biggest), ACA and Medicaid. Medicaid is the most complex, around 40 states.
John suggested we start with Medicare. He also said roughly 60% of the fields in the claims layout are really needed.
Each client has its own install. The biggest clients run it on their own servers.

QI

Clients send flat files in QI's layouts over FTP. There are 31 input files in the spec, around 10 are needed for every run.
QI covers Medicare, Medicaid, commercial and exchange.
Same engine as Star Intelligence and Engagement Hub, but QI has far more customers. Jamison suggested starting with QI and HEDIS.
He feels the QI layout is already stable. The benefit of a common model is mainly for clients who have more than one product.

So the overlap is members and claims, which go to both products today in two different layouts. Medicare Advantage is common to both, so it looks like the right place to start.

Next steps

Retro intro call with Sneha on Dec 23.
Intro calls for Pre-Visit (Wendy) and Engagement Hub (Tuan), which RS added yesterday.
Field-level comparison for EM and QI, Medicare first. I am targeting a first draft of the main entities (member, enrollment, claims, provider) by mid Jan.
After that, the reference build as we discussed at kickoff. I can generate test files from the specs so we don't have to wait for samples.

Questions for you

Are we good to start with Medicare?
RS's list has five products now. Do we still start with EM, QI and Retro and take the other two later?
How does the common model fit with CDX? Once our reference build is working, does the CDX team take it forward from there?
For EM clients on their own servers the data does not come to us. How should we treat them?

Yelena is back on the 22nd. Surya, we can go over this on our call today.

Thanks,
Amit

-----------------------------------------------------------------------------------------------------------------------------------------------------


"Hi Surya, thanks for the time. I sent the update by email a little while back. Let me quickly tell you where we are, and then I have a few things I need your input on."

Update

Say it in your own flow. These are the points:

"So we are done with the intro calls for EM and QI. Retro is on the 23rd with Sneha."
"What I understood is, a client who has more than one product is sending the same member and claims data again and again, in a different format for each product. That is the problem we are solving."
"EM takes one claims file for all LOBs, mostly CSV. QI takes a set of flat files in its own layouts."
"John said start with Medicare. Jamison said start with QI and HEDIS. So both are pointing the same way."
"Next I am starting the field-level comparison for EM and QI. I am targeting a first draft of the main entities by mid Jan."

Then: "Anything you want to add or correct before I go to my questions?"

If he reacts
He says	You say
"Can it be faster?"	"The EM layout is very big, Surya. So I am keeping the first draft to member, enrollment, claims and provider."
"RS wants all five."	"My suggestion is EM, QI and Retro first. Engagement Hub is on the same engine as QI, so most of it gets covered anyway."
"Start building."	"Yes, I can. I will generate test files from the specs. I can use ai-engineering-dev, same as I did for ARIA."
"Work with CDX team."	"Sure. Should I reach out to Gopal and Swayam directly?"
Something you don't know	"I don't have that yet, let me check and get back."
Questions

One at a time. Let him finish.

"Are we good to start with Medicare?"
"RS's mail has five products now. Do we still start with EM, QI and Retro, and take the other two later?"
"In your all-hands slide, data lands in the lakehouse on a common model. Is that the same model we are defining, for HE?"
"For the reference build, I can do it in ai-engineering-dev like ARIA. Is that the right place?"
"After the reference build works, how do we work with the CDX team on it?"
"The biggest EM clients are on their own servers, so that data does not come to us. Do we focus on hosted clients first?"
"Should I connect with Gopal and Swayam to see how pre-pay was done?"
"I still need Lakehouse access. Can you help with that?"

Short on time? Ask 1 to 5. Send the rest on Teams.
