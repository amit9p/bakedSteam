Subject: HE common data model: EM and QI findings and next steps

Hi Surya, Nikhil,

Summary: the intro calls with EM and QI are done. Both point to Medicare as the place to start, and I'd like your direction on four points at the end.

Encounter Management (John Wilhelm, Dec 11)

One claims layout for all lines of business: a flat CSV, which is a flattened 837. Most clients use it. A few send 837, which the services team converts, and a couple send the Edifecs XML format.
There is also a separate member file (CSV), which only ACA (Marketplace) clients send.
Lines of business: Medicare Advantage (largest), ACA, and Medicaid (most complex, about 40 states).
John suggests starting with Medicare. His rough estimate is that about 60% of the fields in the claims layout are really needed.
Each client has its own install, and the largest clients run it on their own servers.

Quality Intelligence (Jamison Gillitzer, Dec 14)

Clients send flat files in QI's own layouts by FTP. The spec defines 31 input files, and roughly 10 are needed for every run.
QI serves Medicare, Medicaid, commercial and exchange.
QI shares its engine with Star Intelligence and Engagement Hub, and has far more customers than either. Jamison suggests starting with QI and the HEDIS measures.
His view: the QI layout is stable. The value of a common model is for clients who buy more than one product.

What this means

Members and claims go to both products today, in two different layouts. Each product also needs some data the other does not.
Medicare Advantage is the line of business both products serve at scale.

Next steps

Retro Review intro call with Sneha Kalakonda, Dec 23.
Intro calls for the two products added in RS's note yesterday: Pre-Visit (Wendy Nguyen) and Engagement Hub (Tuan Pham).
Field-level comparison for EM and QI, starting with Medicare. First draft of the core entities (member, enrollment, claims, provider) by mid January.
After that, a reference build in Databricks for the core entities, using test files generated from the specs so we are not blocked while waiting for sample files.

Where I need your direction

Is Medicare first agreed?
RS's list now has five products. Do we still start with EM, QI and Retro, and bring in Pre-Visit and Engagement Hub after?
How the common model should fit with CDX, and who owns the mappings once the model is defined.
How to treat EM clients that run on their own servers, since their data does not come to us.

Yelena is back on Dec 22. Happy to go through any of this on our call today, Surya.

Thanks,
Amit
