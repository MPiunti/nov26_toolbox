---
name: database_skill
description: Database schema conventions — creating and modifying tables and views in notebook cells, declarative SQL, natural keys, explicit constraints, and key-integrity checks. Read this skill whenever a table or view is created or modified. For interview exercises that give a schema, michele_pref (fast path) takes priority.
---

# Database Skill (nov26_toolbox)

Conventions for database schema work (tables & views). `michele_pref` takes priority: one notebook, the agent writes cells, the user runs them.

## When to use

* Creating or modifying a database table or view.
* Writing basic DB operations (filtering, joins, aggregation, simple writes).
* Declaring primary/foreign keys, constraints, or their checks.

## Default catalog and schema

* The default catalog is **nov26_experiments**; the default schema is **nov26_experiments.nov26_main**. Create all tables/views there unless the user explicitly asks for another location.
* Say in one line that these defaults are in effect before writing any DDL.

## Core principles

1. **Declarative SQL first.** For basic DB operations (filtering, joins, aggregation, simple writes), write Databricks SQL (`%sql` cells) instead of DataFrame API chains or Python loops. Use PySpark only when the transformation is genuinely step-by-step.
2. **Explicit schemas.** When reading data without a reliable inferred schema, define one (`StructType`) or use `schema` hints instead of `inferSchema`.
3. **Keep SQL readable.** One statement per logical step, formatted; never fragmented across many f-strings.

## Schema workflow (tables & views)

1. **Notebook cells only.** Write the DDL in a `%sql` cell of the current notebook. Never create `.sql` files, never run code from files (`%run`, file-reading helpers), and never execute cells yourself: the user runs them.
2. **Comment every field.** A comment on every column and on the table itself.
3. **Natural primary key.** Declared explicitly as a PRIMARY KEY constraint, with its columns `NOT NULL`. Databricks has no separate UNIQUE constraint, and Unity Catalog PK/FK constraints are informational (not enforced). `NOT NULL` and `CHECK` are enforced.
4. **Foreign keys reference natural PKs.** FK columns are named exactly as the referenced table's PK columns, and the FK is declared explicitly as a FOREIGN KEY constraint.
5. **No surrogate keys by default.** Use natural keys unless surrogate keys are explicitly requested.
6. **No automatic checks or tests.** Write a check cell (PK unique, PK not null, no FK orphans) only if the user explicitly asks.

## Checklist

* [ ] DDL is in a notebook cell, not in a file.
* [ ] Every column and the table carry comments.
* [ ] Natural PK on NOT NULL columns; no surrogate key unless requested.
* [ ] FK columns named exactly as the referenced PK; explicit FOREIGN KEY constraint.
