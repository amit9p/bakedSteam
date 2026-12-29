Talking notes

Open (one sentence).

"This is the reference demo I'm building in Databricks. It is claims only, as you suggested, and it follows the medallion layers."

Walk the picture, left to right.

Point at 	Say
Source 	"The notebook makes a test EM claims file. The data is made up: 61 claims for 20 members, with six of the EM record types."
Bronze 	"The file is loaded exactly as it is, one row per line. This is the ingest-once step."
Silver 	"The lines are sorted into the claim tables of the common model. Dates are fixed, and the diagnosis slots become rows. Each row keeps where it came from."
Quality checks 	"Ten rules run on the silver tables. I planted three bad records in the test file, and the checks find them."
Gold 	"The same silver tables feed two outputs. Retro gets one row per claim with the codes joined in one field. QI gets one row per service line with the codes in slots."
Lineage strip 	"All tables are Delta tables in Unity Catalog, so Databricks draws the lineage itself."

Her three questions.

She asked 	Say
Prerequisites 	"Only my access to the dev workspace and my own schema. No client data and no Lakehouse access is needed."
Related to the data lake? 	"Same platform and same table format as the Lakehouse, but it does not read or write Lakehouse data. It uses made-up data in my dev schema."
Medallion? 	"Yes. Raw is bronze, the common model is silver, and the product outputs are gold."

Close.

"It shows the pattern, not a production design. Using real Lakehouse data would be the next stage, after we get the direction from Nikhil and Surya."

Be open about where it stands

If you haven't run it in Databricks yet, add: "The notebook is written and tested outside Databricks. I'm running it in the workspace today."

Two questions she may ask

Question 	Answer
"Where would the common model sit in the real Lakehouse?" 	"I'd expect the silver layer, but that is a decision for the Lakehouse team and Nikhil."
"Why only claims?" 	"Because claims is the part that fits all three products. Member and enrollment need their own sources."

=========///////
Option A. You have time to run the notebook before the connect

It takes about 15 minutes.

1. In Databricks, import he_claims_demo_notebook.py into your workspace folder.
2. Attach it to compute.
3. Run the cells one by one, top to bottom.

Then you can show her three things:

Show 	Where 	Say
The tables 	Catalog > your catalog > amit_prasad > tables starting with he_demo_ 	"These are the ten tables the demo created."
The lineage graph 	Click he_demo_out_retro_claims_data > Lineage tab > "See lineage graph" 	"Databricks recorded this by itself. The raw table feeds the model tables, and they feed the output."
One claim followed through 	The last cell of the notebook 	"Here is one claim in the file, in the model, and in both outputs."

The lineage graph can take a few minutes to appear after the run. So run the notebook at least 15 minutes before the call, and check that the graph shows.

Option B. No time before the connect

Show only the medallion picture, and say:

"The notebook is written and tested outside Databricks. I'm running it in the workspace today, and I'll send you a screenshot of the Unity Catalog lineage after."

That is a perfectly good answer. She asked to understand the plan and the prerequisites, not to see a finished demo.

If something fails while running

Don't try to fix it live in the call. Take a photo of the error and send it to me. The most likely cause is a permission on your schema, which is quick to sort out.

What time is the connect? That tells us which option is realistic.

