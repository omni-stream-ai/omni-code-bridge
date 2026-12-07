---
name: design-draft
description: Create or update an OpenPencil design draft in the current project, verify the saved .op document with project and design checks, and return a link to the draft. Use for creating screens and flows, editing existing design files, or delivering checked design variants.
---

# Design draft

1. Read the applicable `AGENTS.md`, `DESIGN.md`, design index, and existing design checks. Find the project's editable `.op` files and select the document and page that match the request. Preserve established source locations, reusable components, design tokens, and variants. Follow any project conventions for a new document or page.
2. Read the accompanying `openpencil-design` skill for the OpenPencil authoring and export workflow. Work on the requested boards, resolve icons and layout as appropriate, and save the resulting `.op` document in the project.
3. Check the exact file saved for delivery. Run `node /path/to/design-draft/scripts/check-op.mjs /path/to/saved.op`, resolving the script relative to this skill and substituting the actual document path. The script needs Node.js and uses no npm dependencies. Fix structural errors and rerun it. Run OpenPencil's `design:lint` against the same document and the affected boards when available. Write down any checks that could not run.
4. Run the current project's applicable design checker as documented. For example, Omni Code checks `designs/main.op` with `node scripts/check-openpencil-layout.mjs` from its repository root, then checks representative exported boards at 100%. A project checker may assume particular pages, component IDs, and screen sizes. Apply it only to the documents it covers.
5. When the project needs repeatable enforcement and has no checker, derive a small, read-only script from measurable project rules. Examples include a shared component that each mobile board must reference or a documented minimum touch target. Keep the project checker alongside the project's other scripts, identify the source of each rule, and run it against the saved draft. Keep qualitative rules as visual checks on the exported boards.
6. Export and inspect representative affected boards in OpenPencil. Check layout, text, icons, shared components, and any relevant viewport or theme variants. After fixes, recheck and re-export the final version.
7. Deliver a Markdown link to the actual saved `.op` path in the current project, for example `[设计稿](designs/main.op)`. Name the changed pages or boards and report completed checks, exported previews, and any uncovered checks.
