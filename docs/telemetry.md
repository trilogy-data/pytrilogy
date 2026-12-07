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
| `--run-id` | `TRILOGY_RUN_ID` | shared with `--report-file`; see below |
| | `TRACEPARENT` | a W3C trace context to run under |

Both destinations may be set at once. `run` and `refresh` take the flags.

Correlation: a run id that is 32 hex characters (the generated default is)
*is* the trace id; any other is hashed to one, and is always on the resource
as `trilogy.run_id`. With `TRACEPARENT` set, the run joins that trace as a
child of that span instead.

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

**A statement is one span even when it is planned ahead.** The CLI plans
every statement in a script before running the first. The statement's span
opens at its planning and closes when it has run, and
`trilogy.statement.wait_ns` is the time it sat in between while the others
were planned. `summarize` reports a statement's time without that wait.

A `fetch` is inside its statement wherever trilogy does the fetching (the CLI,
writes). A library caller who fetches from a returned result does so after the
statement has ended, and that read is not traced.

**Remote and local.** `remote` is time spent waiting on the engine; OTLP
`kind` is `CLIENT` for those spans and `INTERNAL` otherwise. Remote spans
never nest, so an operation's remote time is the sum of the remote spans
under it and its local time is the rest of its duration. Local time is
therefore not only the `parse`/`plan`/`compile` spans: it is everything the
process did that was not waiting on the engine.

**Rows.**

| attribute | on | meaning |
|---|---|---|
| `trilogy.rows.in` | `query` | rows read by the plan's scans |
| `trilogy.rows.out` | `query` | rows produced |
| `trilogy.rows.affected` | `query` | rows a write changed |
| `trilogy.rows.fetched` | `fetch` | rows this process read back; the CLI stops at its display ceiling |

Without `operators` detail, `trilogy.rows.affected` is the driver's row count
where it reports one, and `in`/`out` are absent: the engine is the only thing
that knows them.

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
- Only DuckDB reports a profile so far (`trilogy/dialect/profile.py`). On any
  other engine the level behaves as `spans`.
- DuckDB counts the final pipeline's rows as they are fetched, so the profile
  is read after the fetch: before the next statement on that executor, on
  `close`, or when the trace ends. A library caller who wants the query span
  closed sooner calls `executor.collect_query_profile()` after fetching.
- Profiling is switched on for the connection while such a trace is active
  and off again at the first statement after it.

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

## Not covered yet

- `call` statements and python script datasources run as subprocesses; their
  time is inside the enclosing span, undivided.
- Rows per trilogy plan node (CTE). The operators are the engine's physical
  plan, which is what it measures.
- Spans are exported in batches of 512 and at the end of the run, on the
  calling thread; there is no background exporter.
