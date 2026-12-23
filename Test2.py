This workbook has a sheet "catalog_all" with EM and QI fields, and a new sheet "cat_retro" with Retro fields in the same first 13 columns.

1. Add all rows from cat_retro to the bottom of catalog_all. Do not change or remove any existing row in catalog_all.

2. For the new Retro rows, fill the scope, scope_reason and repeat columns:
   - Rows from "Rendering Provider": scope = out, scope_reason = "older provider layout, V2 is used".
   - Rows from "Disposition File": scope = out, scope_reason = "pilot, not used by any client yet".
   - All other Retro rows: scope = in, scope_reason blank.
   - repeat: leave blank.

3. In "entity_grid", add two columns to the right of the existing ones: "Retro fields in scope" and "Retro files". Count from catalog_all. If Retro has an entity that is not in the grid yet, such as "clinical record", add a row for it. Keep the existing numbers and formulas as they are.

Do not change cat_retro or any other sheet.

When done, tell me:
- total rows now in catalog_all
- Retro rows by scope
- the Retro counts per entity
