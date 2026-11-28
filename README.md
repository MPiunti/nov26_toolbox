# nov26_toolbox
Coding toolbox — agent skills for Databricks Genie Code, focused on live coding interviews (Senior Software Architect level) plus Databricks data-engineering conventions.

## Skills

Assistant skills live under [`skills/`](skills/), one folder per skill (each with its own `SKILL.md`).

### General coding / interview

* [`skills/michele_pref`](skills/michele_pref/SKILL.md) — **personal preferences, fast path (take priority).** When given a schema, output the DDL immediately (comments, PK, FK with the same column name, NOT NULL; keys inferred and marked `-- assumed`), then ask whether to insert synthetic data. Agile loop in the current notebook (write cell → user runs → fix → redo). No files, no file searches, no tests or checks unless asked. Also covers join defaults (LEFT from A to B on the FK, otherwise on same-named columns) and communication style.
* [`skills/interview_workflow_skill`](skills/interview_workflow_skill/SKILL.md) — **start here.** The live-interview loop: clarify → examples → approach & complexity → API → implement → try & fix iteratively → extensions; time budget and senior-level signals.
* [`skills/algorithms_skill`](skills/algorithms_skill/SKILL.md) — pattern recognition table (problem signal → pattern → target complexity) with tested templates in [`patterns.py`](skills/algorithms_skill/patterns.py).
* [`skills/design_coding_skill`](skills/design_coding_skill/SKILL.md) — design-in-code problems (transactional / versioned KV stores, snapshot iterators, LRU+TTL, rate limiters, blocking queue, CIDR firewall, consistent hashing) with tested implementations in [`reference_designs.py`](skills/design_coding_skill/reference_designs.py), plus the architect extension checklist (concurrency, durability, MVCC, distribution).
* [`skills/python_coding_skill`](skills/python_coding_skill/SKILL.md) — general Python conventions: style, dataclasses/enums, stdlib toolbox, error handling, notebook-friendly testing when asked.

### Databricks project conventions

* [`skills/database_skill`](skills/database_skill/SKILL.md) — database schema conventions: DDL in notebook cells (no `.sql` files), declarative SQL, commented fields, natural primary/foreign keys as explicit constraints; key checks only when asked.
* [`skills/coding_skill`](skills/coding_skill/SKILL.md) — PySpark / data engineering coding conventions: Spark-native transformations, composable pure helpers, and reusable `patterns/`.

## Working mode

* [`notebooks/`](notebooks/) is the default folder for coding sessions and test notebooks, one notebook per session. Cells mix markdown, SQL and PySpark (Delta, serverless, SQL-first).
* Genie Code writes cells; the user decides what runs and when. In a session no auxiliary `.sql`/`.py` files are created, and no code is run from files (`%run`, file-reading helpers).
* Genie Code can also adjust and tune the skills under [`skills/`](skills/) when asked.

Repo layout: `skills/` (one folder per skill) and `notebooks/` (sessions and tests).

## Maintaining the reference code

`patterns.py` and `reference_designs.py` are reference material the skills point to, not code to execute in a session. When editing them, re-check locally (standard library only):

```bash
python skills/algorithms_skill/patterns.py              # -> all pattern tests passed
python skills/design_coding_skill/reference_designs.py  # -> all design tests passed
```

## Using these skills in Databricks Genie Code

1. Clone this repo as a **Git folder** in the workspace.
2. Make Genie Code load the skills, using one of:
   * **Register the folder (personal):** register this repo's `skills/` folder as an extra skills folder in Genie Code settings. It contains only skill subfolders (no `SKILL.md` directly), which is the layout registration expects.
   * **Copy to a standard location:** copy the skill subfolders to `/Users/<you>/.assistant/skills/` (personal) or `/Workspace/.assistant/skills/` (whole workspace).
3. Check that they're picked up by asking Genie Code something like *"let's practise a coding interview problem"* — it should follow `interview_workflow_skill`.

For the local Genie Code CLI, copy the skill folders into `~/.genie/skills/` or `.agents/skills/` in the project.

See Databricks docs: [Extend Genie Code with agent skills](https://docs.databricks.com/aws/en/genie-code/skills).
