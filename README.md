# nov26_toolbox
Coding toolbox — agent skills for Databricks Genie Code, focused on live coding interviews (Senior Software Architect level) plus Databricks data-engineering conventions.

## Skills

Assistant skills live under [`skills/`](skills/), one folder per skill (each with its own `SKILL.md`).

### General coding / interview

* [`skills/michele_pref`](skills/michele_pref/SKILL.md) — **personal preferences (take priority).** Soft skills, default stack (Databricks SQL on serverless, then PySpark), join defaults (LEFT from A to B on the FK, otherwise on same-named columns), and the dataset-first workflow: ask for keys, DDL with comments/PK/FK, constraint-respecting synthetic data, tests, then DataFrames. Worked example: POS retail `sales` + `stores`.
* [`skills/interview_workflow_skill`](skills/interview_workflow_skill/SKILL.md) — **start here.** The live-interview loop: clarify → examples → approach & complexity → API → implement → test → extensions; time budget and senior-level signals.
* [`skills/algorithms_skill`](skills/algorithms_skill/SKILL.md) — pattern recognition table (problem signal → pattern → target complexity) with tested templates in [`patterns.py`](skills/algorithms_skill/patterns.py).
* [`skills/design_coding_skill`](skills/design_coding_skill/SKILL.md) — design-in-code problems (transactional / versioned KV stores, snapshot iterators, LRU+TTL, rate limiters, blocking queue, CIDR firewall, consistent hashing) with tested implementations in [`reference_designs.py`](skills/design_coding_skill/reference_designs.py), plus the architect extension checklist (concurrency, durability, MVCC, distribution).
* [`skills/python_coding_skill`](skills/python_coding_skill/SKILL.md) — general Python conventions: style, dataclasses/enums, stdlib toolbox, error handling, notebook-friendly testing.

### Databricks project conventions

* [`skills/database_skill`](skills/database_skill/SKILL.md) — database schema conventions: declarative SQL, table/view creation scripts in `db_creation/`, commented fields, natural primary/foreign keys as explicit constraints, and key-integrity unit tests in `test/`.
* [`skills/coding_skill`](skills/coding_skill/SKILL.md) — PySpark / data engineering coding conventions: Spark-native transformations, composable pure helpers, and reusable `patterns/`.

## POS retail exercise dataset

`stores` (500) + `sales` (~1M lines) for the `nov26_experiments.nov26_main` schema:
DDL in [`db_creation/`](db_creation/), synthetic data in [`synthetic_data/`](synthetic_data/), tests in [`test/`](test/).
Run everything end to end with [`notebooks/pos_retail_setup.py`](notebooks/pos_retail_setup.py) on serverless.
If Unity Catalog writes aren't available, use [`synthetic_data/pos_retail_dataframes.py`](synthetic_data/pos_retail_dataframes.py), which builds the same rows in memory.

## Verifying the reference code

The reference modules are standard-library only and self-testing:

```bash
python skills/algorithms_skill/patterns.py              # -> all pattern tests passed
python skills/design_coding_skill/reference_designs.py  # -> all design tests passed
```

In Databricks, open either file in the Git folder and run it in a notebook cell (or `%run` it) — same output.

## Using these skills in Databricks Genie Code

1. Clone this repo as a **Git folder** in the workspace.
2. Make Genie Code load the skills, using one of:
   * **Register the folder (personal):** register this repo's `skills/` folder as an extra skills folder in Genie Code settings. It contains only skill subfolders (no `SKILL.md` directly), which is the layout registration expects.
   * **Copy to a standard location:** copy the skill subfolders to `/Users/<you>/.assistant/skills/` (personal) or `/Workspace/.assistant/skills/` (whole workspace).
3. Check that they're picked up by asking Genie Code something like *"let's practise a coding interview problem"* — it should follow `interview_workflow_skill`.

For the local Genie Code CLI, copy the skill folders into `~/.genie/skills/` or `.agents/skills/` in the project.

See Databricks docs: [Extend Genie Code with agent skills](https://docs.databricks.com/aws/en/genie-code/skills).
