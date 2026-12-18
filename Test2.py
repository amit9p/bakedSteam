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
