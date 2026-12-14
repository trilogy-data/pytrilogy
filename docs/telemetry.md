# Operational telemetry

Trilogy can trace a run: every operation in it, how long each took, how much
of that time was the engine's rather than this process's, and how many rows
moved. It is off unless a destination is configured, and costs nothing then.

The wire format is OpenTelemetry's OTLP/JSON, written by hand
(`trilogy/telemetry/otlp.py`) so trilogy takes no OpenTelemetry dependency.

## Turning it on

```bash
trilogy run etl/ duckdb --telemetry-file .trilogy/trace.jsonl
trilogy refresh etl/ duckdb --telemetry-endpoint http://collector:4318 --telemetry-detail operators
```

| flag | environment | |
|---|---|---|
| `--telemetry-file` | `TRILOGY_TELEMETRY_FILE` | append OTLP/JSON lines, one `ExportTraceServiceRequest` per line (the format a collector's `otlpjsonfile` receiver reads) |
| `--telemetry-endpoint` | `TRILOGY_TELEMETRY_ENDPOINT` | POST OTLP/HTTP JSON to `<endpoint>/v1/traces` |
| | `TRILOGY_TELEMETRY_HEADERS` | `key=value,key=value` headers for the endpoint; credentials belong here, not on the command line |
| `--telemetry-detail` | `TRILOGY_TELEMETRY_DETAIL` | `spans` (default) or `operators` |
| `--telemetry-errors` | `TRILOGY_TELEMETRY_ERRORS` | `message` (default) or `type`; see below |
| `--run-id` | `TRILOGY_RUN_ID` | shared with `--report-file`; see below |
| | `TRACEPARENT` | a W3C trace context to run under |

Both destinations may be set at once. `run` and `refresh` take the flags.

Correlation: a run id that is 32 hex characters (the generated default is)
*is* the trace id; any other is hashed to one, and is always on the resource
as `trilogy.run_id`. With `TRACEPARENT` set, the run joins that trace as a
child of that span instead.

**Errors.** A span that fails is `ERROR`, with the exception as its status
message: `"<type>: <message>"`, at most 2,000 characters. That text is the
database's or the script's, and can carry query values or signed URLs into a
trace file or a collector. `--telemetry-errors type` keeps the exception's
name only, on trilogy's spans and on script datasources' (which are told
through `TRILOGY_TELEMETRY_ERRORS`, and never write the message down).

A telemetry failure never fails a run: a bad destination or a failed export
is logged at debug level and the run carries on.

From Python:

```python
from trilogy.telemetry import Detail, OTLPFileExporter, tracing

with tracing(OTLPFileExporter("trace.jsonl"), detail=Detail.OPERATORS):
    rows = executor.execute_text(query)[-1].fetchall()
```

## The spans

Every span carries `trilogy.operation` and `trilogy.location`.

| operation | location | what it covers |
|---|---|---|
| `run` | local | the invocation; the trace's root |
| `file` | local | one script, or one managed address of a directory refresh |
| `asset` | local | one asset's refresh (`trilogy.asset.reason`, `trilogy.asset.kind`) |
| `parse` | local | a script's text to statements; shared by every statement in it, so it sits beside them |
| `statement` | local | one statement, from its planning to its last row (`trilogy.statement.type`) |
| `plan`, `compile` | local | inside the statement: statement to a query plan, plan to SQL |
| `query` | remote | inside the statement: one SQL statement sent to the engine, per attempt (`db.system.name`, `trilogy.sql.bytes`) |
| `fetch` | remote | reading rows back (`trilogy.rows.fetched`) |
| `source` | remote | inside the query: one run of a script datasource, as the script reported it (see below) |

**A statement is one span even when it is planned ahead.** The CLI plans
every statement in a script before running the first. The statement's span
opens at its planning and closes when it has run, and
`trilogy.statement.wait_ns` is the time it sat in between while the others
were planned. `summarize` reports a statement's time without that wait.

A `fetch` is inside its statement wherever trilogy does the fetching (the CLI,
writes). A library caller who fetches from a returned result does so after the
statement has ended, and that read is not traced, unless the caller holds the
statement's span open around it, as the TPC-DS example does:

```python
for statement in executor.parse_text(text):
    with statement_span(type(statement).__name__, statement):
        result = executor.execute_statement(statement)
        if result is not None:
            traced_fetch(result.fetchall)
        executor.collect_query_profile()
```

A `traced_fetch` outside any statement lands on whatever span is current (the
file, the run), and the statement's summary does not count its rows or time.

**Remote and local.** `remote` is time spent waiting on the engine; OTLP
`kind` is `CLIENT` for those spans and `INTERNAL` otherwise. An operation's
remote time is the sum of the outermost remote spans under it (a `source`
inside a `query` is part of that query's time, not added to it) and its local
time is the rest of its duration. Local time is
therefore not only the `parse`/`plan`/`compile` spans: it is everything the
process did that was not waiting on the engine.

**Rows.**

| attribute | on | meaning |
|---|---|---|
| `trilogy.rows.in` | `query` | rows read by the plan's scans |
| `trilogy.rows.out` | `query` | rows produced |
| `trilogy.rows.affected` | `query` | rows a write changed |
| `trilogy.rows.fetched` | `fetch` | rows this process read back; the CLI stops at its display ceiling |
| `trilogy.rows.out` | `source` | rows the script wrote |

Without `operators` detail, `trilogy.rows.affected` is the driver's row count
where it reports one, and `in`/`out` are absent: the engine is the only thing
that knows them.

## Script datasources

Every run of a script datasource appears as a `source` span under the query
that ran it, from launch to exit: `uv` resolving the environment, interpreter
start-up and imports included (`trilogy.source.script`,
`trilogy.source.exit_code`). A run that exits non-zero is an error span.

While a run is traced, `TRILOGY_TELEMETRY_SPOOL` names a directory, and two
things can leave a JSON record there:

- **The launcher** (`trilogy/telemetry/launch.py`), for every script. DuckDB's
  `uv_run` puts it in front of the script only while the variable is set (a
  shell `${TRILOGY_TELEMETRY_SPOOL:+...}` expansion on Linux and macOS, the
  `trilogy.dialect.duckdb_uv` wrapper on Windows), so an untraced run launches
  scripts exactly as before. It is stdlib only and run by path, so it costs one
  interpreter start. It hands the script a run id in `TRILOGY_TELEMETRY_RUN`.
- **The script**, when it is built on `trilogy.io` (`run`, `main`, `@source`;
  `trilogy/io/telemetry.py`): how many rows it wrote (`trilogy.rows.out`), its
  error if it failed, its source name and pid (`trilogy.source.name`,
  `trilogy.source.pid`), and the run id.

Records of one run id merge into one span: launch to exit from the launcher,
the rest from the script, and the gap from launch to the script's own start as
`trilogy.source.startup_ns`. The tracer turns records into spans as it flushes
(`trilogy/telemetry/sources.py`); a script's own record waits for its
launcher's, so a run still going is reported once it ends. It is the
environment rather than a flag because the engine spawns the script, not
trilogy, and because a source that does not know the variable is unaffected:
this is not part of the command-line contract.

- **The query is matched, not known.** The environment is process-wide, so a
  record is given to the latest query whose SQL names the script, preferring
  one that was running when the script started. Two concurrent queries over
  the same script can swap their source spans; a record no query claims hangs
  off the run.
- **Its clock is the host's.** Start and end are wall clock, so they can sit a
  few milliseconds outside the query's.
- A source served resident (`--vgi`) reports nothing yet; its time stays inside
  the query. A source run outside `uv_run` with `trilogy.io` (staged for
  another engine) reports only its own record, which starts when its code does.

## Operator detail

`--telemetry-detail operators` asks the engine for its profile of each
statement and puts the executed plan on the `query` span as
`trilogy.query.operators`: a JSON tree, one object per operator.

```json
[{"name": "HASH_GROUP_BY", "type": "HASH_GROUP_BY", "rows_in": 975, "rows_out": 89,
  "cpu_time_ns": 5300000,
  "children": [{"name": "SEQ_SCAN", "type": "TABLE_SCAN", "source": "memory.main.store_sales",
                "rows_in": 2880404, "rows_out": 975, "cpu_time_ns": 36000000}]}]
```

`query_operators(span)` reads it back as `OperatorStats`.

- **Operators are data on the query span, not spans.** An engine reports what
  each operator cost and moved, not when it ran, and a vectorized engine runs
  the operators of a pipeline interleaved, so there is no interval to draw.
  `cpu_time_ns` is summed across threads and can exceed the query's duration.
  An engine whose stages do have real start and end times could report them
  as spans; none does yet.
- `rows_in` is what the operator's children produced (both sides of a join,
  added), or what a scan read before its filters.
- DuckDB (`trilogy/dialect/profile.py`) and BigQuery (below) report a
  profile. On any other engine the level behaves as `spans`.
- DuckDB counts the final pipeline's rows as they are fetched, so the profile
  is read after the fetch: before the next statement on that executor, on
  `close`, or when the trace ends. A library caller who wants the query span
  closed sooner calls `executor.collect_query_profile()` after fetching.
- Profiling is switched on for the connection while such a trace is active
  and off again at the first statement after it.

### BigQuery

On BigQuery the profile is the finished job's statistics
(`trilogy/dialect/bigquery_profile.py`), which BigQuery keeps for every job,
so there is nothing to switch on and no extra query. The query span gets:

| attribute | |
|---|---|
| `bigquery.job_id`, `bigquery.location` | to find the job in the console or `INFORMATION_SCHEMA.JOBS` |
| `bigquery.statement_type`, `bigquery.cache_hit` | |
| `bigquery.bytes_processed`, `bigquery.bytes_billed` | what the job read, and what it was billed for |
| `bigquery.slot_ms` | slot time, summed across workers |
| `bigquery.total_time_ns`, `bigquery.queued_time_ns` | the job's run time, and how long it waited to start |

The operators are the query plan's stages (`S00: Input`, `S03: Join+`, ...),
as a tree from the output stage. A stage's `rows_in`/`rows_out` are its records
read and written, `cpu_time_ns` its slot time, `source` the table it read, and
its attributes the kinds of its steps, its status and its `duration_ms`. A
stage feeding two others is placed under the first, so no rows are counted
twice. `trilogy.rows.in` is what the input stages read; a DML job reports
`trilogy.rows.affected` from its affected rows, and a `CREATE TABLE ... AS
SELECT` from its output stage's rows. A cached result has no plan.
Only the native engine (the default) is profiled: the sqlalchemy-bigquery path
exposes no job.

## Reading a trace

```python
from trilogy.telemetry import read_spans, render_markdown, summarize

spans = read_spans("trace.jsonl")
print(render_markdown(spans))        # a table per operation, operators per statement
for op in summarize(spans):          # the same numbers, as objects
    print(op.span.name, op.total_ns, op.remote_ns, op.local_ns, op.rows_out)
```

`docs/telemetry_examples/` holds the output for the TPC-DS suite at sf=1 on
DuckDB: `tpc_ds.md` (a row per query), `tpc_ds_query03.md` (one query with
its operators), `tpc_ds_query03.otlp.jsonl` (that query as exported) and
`tpc_ds_query03.png` (that trace drawn, by
`tests/modeling/tpc_ds_duckdb/telemetry_trace_png.py`).
Regenerate them with `python -m tests.modeling.tpc_ds_duckdb.telemetry_report`.

## Another backend

`SpanExporter` (`trilogy/telemetry/exporters.py`) is the seam. The tracer
hands it batches of finished `Span`s and a `Resource`, and knows nothing
about OTLP:

```python
class MyExporter(SpanExporter):
    def export(self, spans: Sequence[Span], resource: Resource) -> None: ...
```

Pass one to `tracing(...)`, or combine several with `MultiExporter`.
`QueryProfiler` (`trilogy/dialect/profile.py`) is the matching seam on the
engine side: return a `QueryProfile` of `OperatorStats` from a warehouse's
job statistics and register it in `profiler_for`.

## When spans are exported

Finished spans are handed to the exporter as each statement, asset and file
ends, at most once a second (`flush_interval_ns`), as well as every 512 spans
and at the end of the run. A run can therefore be watched while it is going:
a span arrives after its children and before its parent, and the `run` span
arrives last, so a reader should expect parents it has not seen yet.

The file exporter writes on the calling thread. The HTTP exporter is wrapped
in `BackgroundExporter`: it posts from a thread of its own, so an unreachable
endpoint costs the run nothing until the end, where shutdown waits up to 15
seconds for what is still queued and then gives up.

## Not covered yet

- `call` statements run as subprocesses; their time is inside the enclosing
  span, undivided. So do resident (`--vgi`) script datasources (above).
- Rows per trilogy plan node (CTE). The operators are the engine's physical
  plan, which is what it measures.

