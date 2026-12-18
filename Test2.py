Open

"Hi Surya, hi Nikhil. Thanks for the time. Nikhil, hope you are feeling better."

"I sent the update by email a little while back. Let me quickly say where we are, and then I have a few things I need your input on."

Update

Keep it short. Nikhil heard the QI call himself.

"We are done with the intro calls for EM and QI. Retro is on the 23rd with Sneha."
"What I understood is, a client with more than one product sends the same member and claims data again and again, in a different format for each product."
"EM takes one claims file for all LOBs, mostly CSV. QI takes a set of flat files in its own layouts."
"John said start with Medicare. Jamison said start with QI and HEDIS. So both point the same way."
"Next I am starting the field-level comparison for EM and QI. I am targeting a first draft of the main entities by mid Jan."

Then: "Anything you want to add or correct before my questions?"

If they react
They say	You say
"Can it be faster?"	"The EM layout is very big. So I am keeping the first draft to member, enrollment, claims and provider."
"RS wants all five."	"My suggestion is EM, QI and Retro first. Engagement Hub is on the same engine as QI, so most of it gets covered anyway."
"Start building."	"Yes, I can. I will generate test files from the specs. I can use ai-engineering-dev, same as I did for ARIA."
"Use the Lakehouse tables" (Nikhil)	"Yes, that will help most for Retro, since it is loaded and we don't have a spec yet. For EM I saw it is still planned, so I am using the specs there."
Something you don't know	"I don't have that yet, let me check and get back."
Questions

For both

"Are we good to start with Medicare?"
"RS's mail has five products now. Do we still start with EM, QI and Retro, and take the other two later?"

Mainly for Surya

"In your all-hands slide, data lands in the lakehouse on a common model. Is that the same model we are defining, for HE?"
"For the reference build, I can do it in ai-engineering-dev like ARIA. Is that the right place?"

Mainly for Nikhil

"After the reference build works, how do we work with the CDX team on it? Should I connect with Gopal and Swayam?"
"I still need Lakehouse access. Can you help with that? Sudesh also mentioned a data catalog in the all-hands."
"The all-hands slide showed HEDIS data as fully hydrated. Is QI data available in the Lakehouse now for all clients?"

For both, if time allows

"The biggest EM clients are on their own servers, so that data does not come to us. Do we focus on hosted clients first?"

Short on time? Ask 1 to 6.

Play it back

"Let me repeat so I have it right."

"We start with …"
"First products are …"
"I build it in …"
"I connect with …"
Close

"Okay. I will reply to RS on these lines, and I will share the first draft by mid Jan. Thanks, Surya. Thanks, Nikhil."

Two things to keep in mind with Nikhil there
He may answer for Surya, or they may disagree. If they do, don't pick a side. Say: "Okay, I'll go with whatever you both decide. Just let me know."
Don't say "nothing changes for the client". On Dec 11 Nikhil said that is still to be explored. Say "the aim is no change for the client".
