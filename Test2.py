Opening (if Nikhil asks you to introduce yourself / ARIA)

"Thanks Nikhil. Quick context from my side. I'm on Surya's data team, building the data hub for ARIA — the AI coding engine going into Medical Record Coding. We take CIS's NLP output per chart, keep it versioned, standardise it, hand it to Reva's AI components, and write the determination back for the coder in CIS. Working slice is on Databricks — bronze and silver running, gold and the handoff designed. Surya's direction is keep it on Databricks for now and keep it portable. I'm here to understand the ingestion problem and where ARIA fits in it."

If he asks "what do you think of this path"

"Makes sense in principle — one front door and one standard shape is what we did at Capital One too; otherwise every downstream re-implements the same parsing. Before I say more I'd want to understand a few things: how many sources and which are documents versus structured; where a bad file stops and whether it can be replayed; whether we keep the raw file as received before GDF mapping; how GDF changes flow to old loads; batch or event; and which hop is the first PHI-approved store. From the ARIA side the one thing I'd ask for is the raw-as-received copy plus an event per unit of work — that's what gives me replay and audit."

If he asks for ARIA's output in the lakehouse

"Yes. Gold — determinations with evidence and version keys — and the performance tables, on a schedule. Tell me the format and catalog. Bronze and silver are working layers with PHI; those stay with the hub."

If he asks whether ARIA can take input through the unified ingestion

"If charts and NLP output come through it, I'd rather consume that than build my own. Does it cover unstructured and clinical data today? If not, my input stays the CIS feed."

If "why not build the hub in the lakehouse"

"Could — tables are Delta/Parquet and config-driven, so the landing zone is a config change. What I care about is replay, versioning and audit, not the bucket. Where it lives is Surya's call."

Your questions — Nikhil

• "What's the problem in one sentence — which HE sources come in their own way today, and what breaks?"
• "What's the current path, source to lakehouse, and the target path with Edifecs?"
• "Is unstructured in scope — charts, PDFs, NLP output — or structured only?"
• "Which lakehouse and account is the target? Is Databricks in the picture, or AWS-native?"
• "What do you want from me — design input, build help, ARIA's feed, or ARIA's results? By when?"
• "What's the next step after today, and who owns it?"

Your questions — Yelena

• "I'm new — what does GDF stand for, and what does it cover today?"
• "Any clinical entities — encounter, date of service, diagnosis with code version?"
• "Where's the data dictionary? Which space?"
• "How does a new source get added — change request to you, and how long?"

Close

"Useful — thanks. If you can share the deck or any page on the current ingestion path, I'll read it and come back with specific input. I'll write up what I heard and send it round."
