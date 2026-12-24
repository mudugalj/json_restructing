# JsonFlow to PySpark

This workspace contains JsonFlow pipeline JSON files grouped by business area.
[`jsonflow_to_pyspark.py`](./jsonflow_to_pyspark.py) converts a single config or
the full set into PySpark scripts. In batch mode it also runs Graphify over the
workspace's Python files.

## Requirements

- Python 3.10 or newer for the converter
- Python 3.11.5–3.14 for the current Graphify CLI package
- PySpark and any JDBC drivers required by the generated job, to execute jobs
- Graphify CLI (`graphifyy`) on `PATH` or in the active Python environment, for
  batch Graphify extraction and community labeling

Run commands from this directory, using the Python environment where the
required tools are installed.

## Convert one pipeline

```bash
python jsonflow_to_pyspark.py finance/ap_aging_complex.json
```

This writes a sibling file, `finance/ap_aging_complex_pyspark.py`. To choose an
output path, use `-o`; use `-o -` to print the generated script to stdout.

## Convert all pipelines and run Graphify

```bash
python jsonflow_to_pyspark.py
```

This converts each JSON file in `finance/`, `hr/`, `marketing/`, `sales/`, and
`supply_chain/`, writing a `*_pyspark.py` file next to each config. It then runs
Graphify code-only extraction and labels communities using Graphify's configured
backend. Community labeling may send code-derived summaries to that backend.
Use `--backend` and optionally `--model` to select the labeling backend/model.
Use `--graphify PATH` if the CLI is not on `PATH` or in the active environment.
`--root PATH` selects another workspace root.

The command exits nonzero if any config cannot be converted, even if it
successfully converts the other configs and updates the Graphify graph. A join
without a configured predicate is rejected rather than converted to a
Cartesian join.

## Run a generated job

Review the generated script, configure the source/target access and required
JDBC drivers, then submit it to a Spark environment:

```bash
spark-submit finance/ap_aging_complex_pyspark.py
```

Connection secrets are read from environment variables rather than copied into
generated source. For example, connection ID `57`'s password is read from
`JSONFLOW_CONNECTION_57_PASSWORD`. Secret JsonFlow variables use
`JSONFLOW_VARIABLE_<VARIABLE_NAME>`. Set these in the Spark job's secure
environment or secret manager. Sample JSON configs use `REDACTED` for secret
option values so the converter knows which environment variable to require; the
generated job ignores that placeholder and reads the actual secret at runtime.

## What the converter translates

Supported source types are JDBC, Hive (through Spark's JDBC reader), and
Parquet. Supported derived stage types are `map`, `join`, `union`, `agg`, and
`sql`. Generated scripts have explicit **INPUTS**, **PIPELINES**, and
**OUTPUTS** sections. Lists of join predicates and filter predicates are
combined with OR; projection, grouping, aggregate, and sort lists remain lists
of expressions.

Generated Python syntax and converter tests can be checked locally with:

```bash
python -m unittest discover -s tests
```

This check does not connect to a Spark cluster or databases.

## Graphify and conversion validation

Graphify is useful for visualizing dependencies and structure in the generated
Python. It does **not** establish that a generated job is semantically
equivalent to its JsonFlow config. Running Graphify directly on the JSON is not
a strong conversion check: it can index JSON structure, but it does not know
whether each configured transformation has the intended Spark behavior.

Run the structural reconciler for one generated pipeline:

```bash
python reconcile_jsonflow.py finance/ap_aging_complex.json
```

Or reconcile every config in the workspace:

```bash
python reconcile_jsonflow.py
```

Use `--csv` to produce a spreadsheet-friendly report, with one summary row and
one row per check for each config:

```bash
python reconcile_jsonflow.py --csv -o reconciliation.csv
```

To create a CSV for one pipeline only:

```bash
python reconcile_jsonflow.py finance/ap_aging_complex.json \
  --csv -o ap_aging_reconciliation.csv
```

Use `--json -o report.json` for machine-readable JSON instead. A missing
generated script is reported as an error instead of being silently omitted.
The report checks variables, connections, input/output metadata, stage
operators, dependencies, configured expressions, SQL queries, and OR grouping
for filter and join predicate lists. Its translation coverage is the share of
these static checks that pass. It is not runtime code coverage and does not
prove semantic equivalence.

Generated PySpark scripts, Graphify's `graphify-out/`, local Python caches and
environments, `.env`, and reconciliation reports are excluded by `.gitignore`.

To establish runtime behavior, complement that structural report with Spark
tests using representative synthetic inputs and expected schemas/results.
Include edge cases for multiple OR predicates, nulls, duplicate join keys,
unions, empty inputs, and output options. Compare outputs against expected
results or a trusted reference implementation. Only those checks, along with
review of unsupported semantics, support a meaningful claim that conversion is
correct for the tested cases. Graphify can supplement this evidence, but cannot
replace it.
