1. Open with the slide (2 min)

"Hi John, thanks for making time. I'm Amit, a data engineer on Surya's team, and Yelena leads our data mapping.

We are working on a common data model for Health Enablement.

On the left is today. Each product takes in client data separately, in its own layout.

On the right is the plan. We bring the data into one common model and feed the products from there. EM would keep getting data in the layout it uses today.

We are in analysis mode, starting with EM, Quality and Retro. Today we would like to understand three things about EM: how the data flows in, what the data specs are, and how it differs by line of business."

2. Show the Excel sheet (2 min)

Switch your share to Excel, "Entity summary v2" tab. Point at the EM column.

"Before the questions, let me show you what we understood so far. We read the two EM input specs we found: the claims CSV spec and the Member CSV spec. This EM column is our reading of what EM takes in. Green we found, red we did not find, yellow we are not sure. Please tell us if anything looks wrong."

Pause and let him react. Don't go row by row.

• If he asks about the QI or Retro columns: "Those are for the other product teams. Today we are only confirming EM with you."
• If he is short on time, skip this step.

3. The questions (20 min)

A. Data flow (you ask)

• "Can you walk us through what happens from the moment a client's file arrives until EM uses it?"
• "Is the data changed or standardized when it is loaded, or stored as it comes?"
• "Is there a data flow diagram you can share?"

B. Data specs (hand to Yelena)

"Yelena, would you like to take the questions on the specs and lines of business?"

If she wants you to continue:

• "Are claims CSV 1.5.3.41 and Member CSV v2.6 the current specs? Are these what you give to clients?"
• "Do all clients send the same layout, or are there variations, like 837 files?"
• "Does EM also take the 835 payment file and chart review data?"

C. Lines of business (Yelena)

• "Which lines of business does EM serve?"
• "Roughly how much of the business is each one?"
• "How does the data differ by line of business? Is the Member CSV for ACA only?"

D. Samples and contact (you ask)

• "Could you share sample files, or point us to a test database we could look at?"
• "Who on your team should we go to for field-level questions?"

4. Close (last 5 min)

"Thank you, John, this was very helpful. To confirm, you will share..." then repeat what he offered.

"We'll send a short summary of what we noted, and I can share this sheet with you as well."

If you get stuck

• A question you can't answer: "Good question. Let me note it and come back to you."
• "Why are you doing this?": "So client data is mapped once and can feed several products, instead of each product handling it separately."

Do not say

• "Nothing changes for the client."
• "The client sends data in EM's layout." We don't know that yet.
• "Bronze, silver, gold" or "lakehouse".
• "EM has no pharmacy or lab." Say "we did not find it in the two specs."





=====
If he asks "but why, what problem does it solve?"

"Three things.

One, when a client uses more than one product, the same data is handled several times, in different layouts. We want to do that work once.

Two, products need each other's data. For example, there is already work on using EM data for Quality. A common model makes that kind of sharing much easier.

Three, bringing on a new client or a new product should get faster, because the mapping to the common model already exists."

If he asks "what does it mean for EM?"

"Nothing changes for EM right now. We are only in analysis. EM would keep getting data in the layout it uses today. All we need at this stage is to understand what EM takes in."

If he still does not follow

Go back to the slide and point: "Left is three separate pipes. Right is one pipe in, then out to each product. We are designing the box in the middle."

If he pushes on strategy or priorities

Don't defend it yourself. Say: "That is a fair question. Surya and Nikhil are leading the direction, and I can set up a follow-up with them. Today I mainly want to learn how EM's data works."

That last line matters. Your job in this call is to gather information, not to sell the project. If John is sceptical, note what he says and pass it to Surya. His doubts are useful input too.
