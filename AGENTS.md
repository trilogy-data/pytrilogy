## Interaction Rules

If the user says to stop, says they will look, or otherwise indicates they want to pause — make NO further changes (no edits, no tool calls, no code) until explicitly told to continue.

## Context

Python project for semantic ETL and reporting.

Provides a SQL-like language with optimizations. 

Primarily python, with some rust in performance critical paths. 

## Styles

Prefer minimal, concise code and small functions. Keep comments concise and targeted at otherwise non-intuitive code.

Avoid function signature comments (especially not arg types, as we use mypy) unless they significantly contribute
to function understanding. Keep a very high bar.

Avoid comments in tests unless they substantially add code.

`unique()` returns a `UniqueList` (typing-only; `list` at runtime). The planner's
output/input concept lists and CTE parents are typed with it, so mypy flags a
`unique()` over one and in-place growth of one. Grow one with `append_new`; mark a
filter of one with `assume_unique`.

Avoid defining functions inside functions where possible to make testing easier.

No `getattr`, in code or tests: reach an attribute through the type that has it
(`isinstance`, then the attribute). `trilogy.utility.field_values` is the one
helper for walking an object's fields; `tests/test_no_getattr.py` holds this.

## Development

- Always use a local venv for python. It should be in the base of the project.
Typically one of these, but if you can get it from vscode config, trust that:
On windows: `.venv/Scripts/python.exe`
On linux/Mac: `.venv/bin/python`
- Always type-hint (we use mypy)

After all changes are done - for any repo wide changes - confirm we're good by running all of these checks:

```bash
ruff check . --fix
mypy trilogy
black .
```

You can run targeted testing; when we do ned a full repo test:
Skip docker/adventureworks tests with -m "not adventureworks_execution" 

## Wheel Building

Project uses a build_backend defined in .scripts/build_backend.py, which mostly uses maturin. The custom wrapper exists to be able to pull in requirements from requirements.txt + version dynamically.


## CLI

The trilogy/scripts/trilogy.py file is the CLI entrypoint. The CLI is used for management, interactions and other tasks. 

## Planner regressions

More work than main (joins, scans, a lost summary read) on a query main answers
correctly is a bug, not a cost to write up. Remove it, or find the exact
condition it is needed under from what the planner already knows; never trade
a fixed seed for efficiency or back. `oracle_sweep ab` fails on it; one that
must stay goes in `local_scripts/oracle_sweep/accepted_regressions.json` with
its reason, and to the user as a question.

## Script datasources (trilogy/io)

`trilogy/io` is what makes a program a datasource: a function returns anything
Arrow-convertible and the wrapper handles the stream, the CLI contract
(`--limit`/`--filter`/`--columns`/`--describe`), and error reporting. `crates/trilogy-io`
is the Rust twin. See `docs/script_io.md`.

Three constraints that are easy to break:

- **`trilogy/io` must stay leaf-level** - a pyarrow import and nothing else. It must
  never import `trilogy.core`, and the script fast path must stay off `click`
  (~270ms), because DuckDB runs these scripts once per query.
  `trilogy/io/vgi.py` (resident mode, `--vgi`) is the one module allowed to
  import `vgi`, and `run` loads it lazily only under that flag.
- **The command line is the cross-language contract**, not either library. Flag
  names, exit code 65, the `--describe` payload and the `trilogy.*` metadata keys
  are held byte-identical by `tests/io/test_conformance.py`; change one side and
  that suite must change with it. Served (`--vgi`) answers are held to
  the one-shot ones by `tests/io/test_vgi_conformance.py`.
- **The contract only grows, and a source is never sent what it cannot read.**
  A new flag or `--request` key bumps `CONTRACT_VERSION` on both sides; a source
  must fail on one it does not know (never ignore it); and trilogy sends it only
  to a source whose contract has it, learned from a python script's
  `[tool.trilogy]` metadata (never by running it) or a binary's `--contract`
  answer (`trilogy/dialect/python_source.py`), never from how a failure reads.
  That one answer decides how everything travels: a contract 2 source gets static
  args and pushdown in `--request`, any other gets plain tokens and flags. See
  "Evolving the contract" in `docs/script_io.md`.
## Telemetry (trilogy/telemetry)

Spans for what a run did, where the time went (engine vs this process) and
rows per statement/operator; OTLP/JSON on the wire. See `docs/telemetry.md`.

- **Stdlib only, no OpenTelemetry package.** The OTLP encoding is by hand in
  `otlp.py`; `SpanExporter` is the seam for another backend, `QueryProfiler`
  (`trilogy/dialect/profile.py`) for another engine's operator stats.
- **Error text is configurable.** A failed span keeps `"<type>: <message>"`
  unless `ErrorDetail.TYPE` (`--telemetry-errors type`) asks for the name
  only, on trilogy's spans and on script datasources' records alike.
- **Off means free, and it never fails a run.** Every instrumentation point is
  a no-op with no tracer active; export and profiler errors are swallowed.
- **A span is something that has a real start and end.** Engine operators do
  not (CPU time summed across threads, run interleaved), so they are a JSON
  tree on the query span (`trilogy.query.operators`), never spans.
- **A statement is one span from planning to last row**, even when the CLI
  plans every statement first: `planning_span` parks it, `statement_span`
  resumes it, and the gap is `trilogy.statement.wait_ns`.
- **A script datasource reports its own run** through the environment
  (`TRILOGY_TELEMETRY_SPOOL`, a directory of JSON records), never the command
  line, so it stays outside the IO contract. `trilogy/io/telemetry.py` writes,
  stdlib only; `trilogy/telemetry/sources.py` reads and matches a record to its
  query by the script's name in the SQL.
- **Spans are flushed as statements, assets and files end** (at most once a
  second), and the HTTP exporter posts from a background thread: watching a run
  must not slow it.
- **An engine profile is read after the fetch**, not as the statement returns
  (DuckDB counts the last pipeline's rows as they are fetched), so a profiled
  query span is finished late: `Executor.collect_query_profile`.
