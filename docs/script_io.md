# Script datasources: the IO contract

A datasource can be a program. Trilogy runs it, passes it a request on the
command line, and reads an Arrow IPC stream back from stdout.

```
datasource landmarks(
    id: landmark_id,
    name: landmark_name,
    state: landmark_state
)
grain (landmark_id)
file `./landmarks.py`;
```

Two libraries make writing that program a few lines: `trilogy.io` (python,
ships in the wheel) and the [`trilogy-io`](../crates/trilogy-io) crate (rust,
published to crates.io on the same version stream). Neither is required --
the contract is the command line, and any executable that honors it works.

## Writing one in python

```python
#!/usr/bin/env -S uv run
# /// script
# requires-python = ">=3.11"
# dependencies = ["pandas", "pytrilogy"]
#
# [tool.trilogy]
# contract = 2
# ///
import pandas as pd
from trilogy.io import run


def landmarks() -> pd.DataFrame:
    return pd.read_csv("https://example.org/landmarks.csv")


if __name__ == "__main__":
    raise SystemExit(run(landmarks))
```

Return whatever you already have. `run` accepts:

| you return | how it is handled |
| --- | --- |
| `pa.Table`, `pa.RecordBatch`, `pa.RecordBatchReader` | directly |
| polars / duckdb / ibis / datafusion / pandas 3 | the Arrow PyCapsule interface (`__arrow_c_stream__`) |
| a pandas 2 `DataFrame` | `pa.Table.from_pandas` |
| `list[dict]` / `dict[str, list]` | `from_pylist` / `from_pydict` |
| an iterator of any of the above | streamed, never materialized |
| `None` or an empty list | an empty result at the declared `schema=` |

Anything else: `register_adapter(predicate, converter)`.

A `schema=` is authoritative whichever of those you returned: the output is cast
onto it, reordered to it, and narrowed to the columns it names, so `--describe`
cannot disagree with the stream. A column it names that the source did not
produce is an error. Without one, the source's own schema is used and only an
empty result is a problem — there is nothing to infer from.

`emit(fn)` is the older entrypoint and still works; it goes through the same
pipeline, so scripts written against it pick all of this up unchanged.

## Writing one in rust

```rust
use trilogy_io::{Field, Result, SourceRequest};
use arrow::array::RecordBatch;

fn landmarks(request: &SourceRequest) -> Result<Vec<RecordBatch>> { ... }

fn main() -> std::process::ExitCode {
    trilogy_io::source(landmarks).pushdown(&[Field::Limit]).run()
}
```

The binary implements the same contract, so `trilogy source describe|preview|check`
work against it and any consumer that invokes it directly gets the same answers
as from a python source.

**It is a `file` address like a script.** A path whose last segment has no
extension (or is a `.exe`) parses as `AddressType.EXECUTABLE` and is run
directly instead of through `uv`:

```
datasource landmarks (id: id, name: name, state: state)
grain (id)
file `./target/release/landmarks`;
```

It needs a path separator (`./landmarks`, not `landmarks`), which is what keeps
it apart from a backtick-quoted identifier. Declared without the extension, the
same model works on Windows, where the launcher resolves `landmarks.exe`.

## Several sources in one program

One program can serve several sources, so related sources share one
dependency set, one `uv` environment and, under VGI, one resident worker:

```python
@source(schema=PROCESS_SCHEMA)
def process() -> pa.Table: ...

@source(schema=HOST_SCHEMA)
def host() -> pa.Table: ...

if __name__ == "__main__":
    raise SystemExit(run({"process": process, "host": host}))
```

```rust
trilogy_io::sources()
    .add("process", trilogy_io::source(process).schema(process_schema()))
    .add("host", trilogy_io::source(host))
    .run()
```

A datasource picks one with a `#name` fragment on its address, which becomes
`--source name` on the program's command line:

```
datasource processes (pid: pid, name: name)
grain (pid)
file `./ingest/osquery.py#process`;
```

In python, a mapping takes each source's `schema` and `watermark` from its
`@source(...)`; passing `schema=` or `watermark=` to `run` alongside a mapping is
a `TypeError`. A source name is an identifier (`[A-Za-z_][A-Za-z0-9_]*`);
registering any other name fails at registration, before the program serves
anything.

### Static arguments

Arguments after the path pass values to the program, with the same rules as a
table function's `address`, so one script can back many datasources. They
come first on its command line, ahead of `--source` and the contract flags; each
distinct set of arguments, as written, is its own source, with its own probe,
watermark and staged output:

```
datasource belfast_probe (updated_through: updated_through)
file `../osm_probe.py`('USBEL', mode := 'full');
```

runs `osm_probe.py USBEL --mode full`. A positional argument is passed as is; a
named one, `name := value`, as `--name value`, and must follow every positional
one. A name cannot be a contract flag (`--source`, `--limit`, ...).

An argument is a literal (string, number or boolean) or a bare name. Both kinds
of address read a bare name the same way:

- **A constant or parameter** passes its value, fixed when the model is parsed
  (a date or datetime in ISO form). `trilogy fmt` writes the name back, and the
  source is identified by the name, not the value. So a parameter that changes
  every run, such as a schedule's tick time, is still the same asset:

  ```
  param run_time string default 'now';
  root datasource update_time (data_updated_through: updated_through)
  file `./update_time.py`(run_time);
  ```

- **A column of the datasource** is an input that each query supplies with a
  `where column = <literal or constant>` filter. The value fills that
  argument, so the program receives it like any other argument, and it is
  projected back as the column, so the program need not output it. Each
  distinct value is its own run (and its own staged output on BigQuery). The
  source is still one asset, keyed `{column}`. A query that doesn't pin the
  input is supplied by a join instead, when one exists (below); one with
  neither fails and names it, so a source with an input can't be read without a
  query: it has no freshness probe or `--describe` of its own. Such a source
  shares one `--vgi` worker per script, started with no arguments: each call
  carries its own, and a call's arguments take precedence over a worker's.

  ```
  datasource forecast (latitude, day, temp)
  grain (latitude, day)
  file `./forecast.py`(latitude);

  where latitude = 1.5 select day, temp;   -- runs forecast.py 1.5
  ```

An input the query does not pin can come from another source it joins to on
that input: `select city, day, temp` over `cities (city, latitude)` calls
`forecast` once per distinct latitude in `cities`, under the query's filters
on `cities` (so `where city = 'a'` calls it once). A table function, on a
dialect with `LATERAL` (DuckDB), does it in the query itself:

```sql
FROM (SELECT DISTINCT latitude FROM cities WHERE city = 'a') AS __inputs,
     LATERAL forecast_fn(__inputs.latitude) AS __call
```

Filters on sources joined beyond the supplying one narrow the calls too. Each
filtered source the query inner-joins to it on plain keys, directly or through
other such joins, is mirrored in the input query as `key IN (SELECT key ...)` with the
WHERE conjuncts that read only that source:

```sql
-- where country = 'x' select country, max(temp), with city_country (city, country)
SELECT DISTINCT latitude FROM cities
WHERE city IN (SELECT city FROM city_country WHERE country = 'x')
```

Only what rejects a row the query drops anyway narrows them: a conjunct of the
WHERE that reads one inner-joined source, and the joins that lead to it. A
conjunct reading what the function returns, an `or` across sources, an outer
join and a source joined on the function's outputs narrow nothing. Nor does a
join with no filter on or beyond it: it narrows only where the data is sparse,
which is not known, and would read the joined source a second time. The rules are proved in
`formal/Trilogy/Inputs.lean` and held, by counted calls, in
`tests/test_input_narrowing.py`.

A program, which DuckDB reads as a table and so cannot take a row's value,
reads those values first, when the query runs, and is called once per value
(the reads unioned; none if no value): so its SQL exists only for an executed
query, and `generate_sql` on one fails saying so. The supplying source must be
a plain datasource joined on every unpinned input; anything else still fails
naming the input.

A name that is both a column and a constant is refused as ambiguous, and so is
a name that is neither: quote it to pass a string.

How they travel depends on the script's contract (see
[Evolving the contract](#evolving-the-contract)):

- **A source declaring contract 2** gets them in one `--request`, so any literal
  works -- spaces, quotes, `%`, `$`, an empty string, a leading `-`.
- **Any other source** gets them as plain leading tokens, exactly as above, so
  every value must need no shell quoting: non-empty, not starting with `-`
  (a negative number is fine), with no whitespace, quotes, backslashes or shell
  metacharacters. One that does fails when the query is rendered, naming the
  declaration that would carry it.

With `trilogy.io` a source receives them by declaring an `args` parameter -- in
rust, by calling `.takes_args()` and reading `request.args` -- as the strings
above, in order (`('USBEL', '--mode', 'full')`):

```python
def probe(args: tuple[str, ...]) -> pa.Table:
    city, *options = args
    ...

raise SystemExit(run(probe))
```

Spelled plainly, only the leading positional ones reach `args`: the library
stops at the first flag-shaped token, since it cannot tell a program's
`--mode` from a contract flag it does not know (which must fail, exit 2). So a
source taking named arguments either declares contract 2, or reads its own
`sys.argv` as a contract 1 program does and hands `run` the rest:

```python
city, *rest = sys.argv[1:]
raise SystemExit(run(probe_for(city), argv=rest))
```

There is no fallback for static arguments, so a source handed some that does not
declare `args` fails rather than silently ignoring them. A resident VGI worker
gets them when it starts, so each set of arguments is a worker of its own.

## The contract

```
[STATIC ARG]...                             (leading; starts with `-` only as a
                                             negative number)
--limit N            --columns a,b,c        --filter 'col op value'  (repeatable)
--order-by k:desc,k2 --since VALUE          --partition k=v          (repeatable)
--request TOKEN      (repeatable)
--format arrow|parquet|csv|json            --output URI
--describe           --contract             --source NAME
```

This is contract **2**: `--request`, `--contract` and static arguments are new
since 1. The first three rows are the interface for a person at a terminal;
`--request` says the same things for a program.

`--source` selects one source of a program that serves several:

- **Several sources.** `--source` is required. Without it, or naming a source
  the program does not serve, the program fails as a `ContractError` (exit 65)
  whose message lists the available sources, sorted:
  `unknown source 'x'. Available sources: host, process` or
  `this program serves several sources; choose one with --source. Available sources: host, process`.
- **One source.** `--source` is refused the same way:
  `unknown source 'x': this program serves a single source`.
- `--describe --source NAME` describes that source, and its datasource stub
  addresses it as `` file `<program>#NAME` ``.
- Under `--vgi` a program still serves one `source(args)` table function;
  `--source` travels inside `args`, so one resident worker serves every source.

Operators: `=` `!=` `<` `<=` `>` `>=` `in` `not in` `like`. Values parse as JSON
first, so `--filter 'state in ["CA","NY"]'` and `--filter 'id >= 90'` both work;
a bare word stays a string.

### The encoded request

A plain flag cannot carry every value exactly: a string with spaces or quotes
has to survive a SQL literal and a shell, `--filter 'code = 123'` cannot say
whether `123` is a string, and nothing says a value is a date. `--request`
carries the request as one JSON object, encoded as unpadded base64url:

```json
{
  "v": 2,
  "args": ["north side"],
  "limit": 5,
  "columns": ["id", "day"],
  "filters": [
    {"column": "day", "op": ">=", "value": {"type": "date", "value": "2026-01-02"}},
    {"column": "state", "op": "in", "value": {"type": "string", "value": ["CA", "NY"]}}
  ],
  "order_by": [{"column": "id", "descending": true}],
  "since": "2026-01-01",
  "partition": {"day": "2026-01-01"}
}
```

- **`v`** is required: the lowest contract that reads this object. Every other
  key is optional and is the request field of the same name.
- **A filter value states its type** beside it. The types are `string`, `int`,
  `float`, `bool`, `date` and `datetime` (the last two as ISO 8601 strings). A
  list -- for `in` and `not in` -- is of one type. A value that does not match
  its stated type is an error.
- **Nothing is skipped.** A key the source does not know, or a `v` above its own
  contract, fails the request (exit 65, `ContractError`). A consumer never needs
  that to happen: it learns the source's contract first (see
  [Evolving the contract](#evolving-the-contract)).
- **`--request` may repeat and may sit beside plain flags.** Filters accumulate,
  as repeated `--filter` does; any other field may be given once, and twice is an
  error. This is how a resident VGI worker gets its static arguments at launch
  and each call's narrowing later.

base64url's alphabet, `[A-Za-z0-9_-]`, needs no escaping in a SQL string
literal, a POSIX shell, `cmd.exe` or `shlex`, so one spelling is safe on every
transport. It is also the densest encoding that is: hex costs 2x, base32 1.6x,
base64url 1.33x, while denser ones (Ascii85, Z85) use characters some layer
would mangle.

A plain `--filter` still implies its type from its JSON spelling, and against a
date or timestamp column a bare string is read as that column's type, so
`--filter 'day >= 2026-01-02'` works by hand in both libraries.

### Pushdown is an optimization, never a requirement

A field is satisfied one of two ways:

- **Pushed down** -- in python, by declaring a parameter named for it (`limit`,
  `columns`, `filters`, `since`, `partition`, or one annotated `SourceRequest`);
  in rust, through `.pushdown(&[...])`. The source owns it. This is what lets an
  API-backed source send the predicate to the API instead of fetching everything
  and discarding most of it.
- **Fallback** -- everything not claimed is enforced on the output stream by the
  wrapper.

**The contract is always honored; claiming a field only changes where.** A
script written by someone who never read this page still answers `--limit 10`
correctly.

`since` and `partition` are the exception: only the source knows which column
carries its watermark or how it is partitioned, so they have no fallback and are
ignored when not pushed down.

One rule is applied automatically. If filters *or an ordering* are being enforced
locally, `limit` is taken back from the source, because a source that truncates
first and gets filtered or sorted second returns the wrong rows. Correctness over
the wasted scan.

### Sideband metadata

Facts about the stream ride in the Arrow schema's key-value metadata, so they
survive the parquet staging path BigQuery uses and the consumer reads them off
`reader.schema` with no extra plumbing (`python_source.script_metadata`):

```
trilogy.contract    trilogy.pushdown    trilogy.watermark
```

Only what is known before the first batch belongs there -- the schema is written
first, so row counts cannot be.

### Telemetry

When the consumer traces its run it names a directory in the environment
(`TRILOGY_TELEMETRY_SPOOL`), and `run` leaves one JSON record there per data
run: script, source name, pid, start and end, rows written, error, and the
run id its launcher gave it (`TRILOGY_TELEMETRY_RUN`). The consumer merges it
with the launcher's record of the same run into a span under the query (see `docs/telemetry.md`). It is the
environment, not a flag, so it is outside the command-line contract: a source
that does not know it is unaffected. Stdlib only, never fails a run
(`trilogy/io/telemetry.py`). Python only so far.

### Errors

A failing source exits **65** and writes one machine-readable line to stderr
ahead of its traceback:

```
trilogy-io-error: {"type":"ValueError","message":"...","contract":2,"retryable":false}
```

The exit code separates "the source's own logic failed" from "uv could not
resolve dependencies", and `retryable` lets the source say whether repeating the
attempt is worth it -- both previously guessed at by pattern-matching stderr.

## Inspecting a source

```
trilogy source describe ./landmarks.py    # schema, pushdown, datasource block
trilogy source preview  ./landmarks.py --limit 5 --filter 'state = CA'
trilogy source check    ./landmarks.py    # implements the contract?
```

`describe` prints a ready-to-paste `datasource` block, so the schema does not
have to be transcribed by hand:

```
$ trilogy source describe ./landmarks.py
contract v2

columns:
  id     bigint
  name   string
  state  string

pushdown: limit

datasource landmarks(
    id: id,
    name: name,
    state: state
)
grain (id)
file `./landmarks.py`;
```

It reports what the source produces, not what a particular request would return,
so narrowing flags are ignored.

## The wire contract is the interface

The libraries are conveniences. The flag names, exit codes, `--describe` payload
and metadata keys are what Trilogy actually depends on, and the python and rust
implementations are held to identical answers by `tests/io/test_conformance.py`,
which runs the same flags through
[`tests/io/conformance/landmarks.py`](../tests/io/conformance/landmarks.py) and
the crate's `landmarks` example and compares rows, schema, metadata, describe
output, error payloads and the csv/json bytes. The one place they are allowed to
differ is which member of a tie group an incomplete ORDER BY returns -- pyarrow
sorts stably and arrow-rs does not, and SQL does not specify it either.

That is why the engine does not need to know what language a source is written
in, and why extending the contract is additive: a new field means a new flag
and envelope key plus a fallback, after which existing sources keep working and
silently gain it.

### Evolving the contract

A consumer knows what a source reads before sending it anything newer, so a
source never has to guess at, skip, or be probed with something it cannot read.
Contract 2 is everything in one `--request`, and a source opts in:

- **Python declares it.** A `[tool.trilogy]` table in the script's inline
  metadata, beside its dependencies, is read from the file without running it:

  ```python
  # /// script
  # dependencies = ["pytrilogy"]
  #
  # [tool.trilogy]
  # contract = 2
  # ///
  ```

  An undeclared python script is never run to ask: one that ignores its
  arguments, as many ingest scripts do, would run in full.
- **A binary answers it.** It has no metadata to read, so it is run once with
  `--contract`, which prints `{"contract":2}` and exits 0 before a source is
  chosen or run. A binary that refuses the flag or prints anything else is
  contract 1. The answer is remembered per version of the file, in-process.

What trilogy sends:

| the source | static arguments | pushdown |
| --- | --- | --- |
| contract 2 | one `--request`, any literal | one `--request`, whatever the values or the platform |
| contract 1 (undeclared) | plain tokens; a value needing quoting is an error | plain flags for what they carry exactly; the rest stays in SQL, and so does a limit that rode on it |

**Migrating** a source is one line: upgrade its `trilogy.io` (or `trilogy-io`
crate) to contract 2, then add the declaration. Until then it keeps receiving
exactly what it received before. A source that declares contract 2 but still
runs an older library fails on `--request`, and the error says so.

The rules for changing the contract:

1. **Only add.** A flag or envelope key never changes meaning; new behaviour is
   a new one, and `CONTRACT_VERSION` (in `trilogy/io/contract.py` and the crate)
   goes up.
2. **A source never ignores what it does not know.** An unknown flag exits 2
   (`test_both_reject_an_unknown_flag_with_exit_2`) and an unknown envelope key
   exits 65. Ignoring either would answer a different question than the one
   asked.
3. **A consumer sends a newer key only to a source whose contract has it**, and
   writes `v` as the lowest contract that reads what it sent, so an older source
   keeps receiving requests it can read from a newer trilogy.

## Where things live

| | |
| --- | --- |
| adapters (anything → Arrow) | `trilogy/io/adapters.py` |
| the request, pushdown, fallbacks | `trilogy/io/contract.py` |
| output formats and URI sinks | `trilogy/io/sinks.py` |
| CLI, metadata, error reporting | `trilogy/io/runner.py` |
| `--describe` payload | `trilogy/io/describe.py` |
| click options, for authors who want them | `trilogy/io/click_support.py` |
| `trilogy source` | `trilogy/scripts/source.py` |
| consumer side (retry, metadata, errors) | `trilogy/dialect/python_source.py` |
| rust implementation | `crates/trilogy-io/` |

Engine-specific execution -- DuckDB's `uv_run` macro, BigQuery's GCS staging --
is documented in [bigquery_python_datasources.md](bigquery_python_datasources.md).

## Planner pushdown

A query's own `WHERE` reaches the script automatically on DuckDB
(`trilogy/dialect/source_pushdown.py`):

```
where state = 'CA' and id > 10
select id, state;
```

renders as

```sql
uv_run('/abs/path/src.py', args := '--filter ''state=CA'' --filter ''id>10''')
```

Each filter is single-quoted because the DuckDB transport concatenates `args`
into a shell command line, where the `<` and `>` operators would otherwise be
redirects; the doubling is that quote surviving the enclosing SQL literal.

**Pushdown is a hint, and that is the whole safety argument.** The rendered SQL
keeps its `WHERE` unchanged, so anything the script receives is redundant; the
only way pushdown could change an answer is if the script dropped a row SQL
would have kept. So a predicate is pushed only when it is:

- a conjunct of a top-level `AND` -- a disjunct is not implied by the whole
- `<column> <op> <literal>`, where the concept is a real column of *this*
  datasource (a derived concept is never pushed)
- a contract operator, `=` `!=` `<` `<=` `>` `>=` `in` `not in` `like`, whose
  pyarrow semantics match SQL's for non-null operands. A `like` pattern with a
  backslash is not pushed (pyarrow reads `\` as an escape, DuckDB does not), and
  a NULL literal never qualifies
- **short enough for a command line**: `cmd.exe` stops at 8191 characters, so
  filters travel until they total 2 KB of JSON; a long `in` list past that stays
  in SQL alone

How it travels depends only on the source's contract (see
[Evolving the contract](#evolving-the-contract)). A contract 2 source gets the
whole request in one `--request`. Any other gets `--filter`/`--order-by`/`--limit`,
and only the filters a plain flag carries exactly: `args` is embedded in a SQL
string literal, concatenated into a shell command (`shellfs` pipe, or a
`cmd.exe` call on Windows) and then `shlex.split`, so a filter's `col<op>value`
token must need no escaping in any of those and parse back to the same typed
value. `state = 'new york'`, `like`, `in`, a string `'123'` and a date do not
(`%` counts only on Windows, where `cmd.exe` expands it); they stay in SQL.

Anything not pushed is simply filtered by SQL as before. `tests/engine/scripts/test_source_pushdown.py`
runs each case with pushdown on and off and requires identical rows.

### The limit travels with its ordering

A limit is *not* redundant -- truncating the source changes which rows exist --
so unlike a filter it can only be pushed when everything that decides *which*
rows goes with it:

- the condition serialized **completely** (a leftover predicate applied after
  truncation returns fewer than N)
- the `order_by` serialized completely. `LIMIT` renders after `ORDER BY`, so
  rather than refuse the limit, the ordering is pushed *too* and the source
  returns the same top N:

  ```sql
  uv_run('/abs/src.py', args := '--filter ''state=CA'' --order-by id:asc --limit 3')
  ```
- no joins or parent CTEs (a join can drop rows, so SQL would have read past N)
- no grouping (N groups is not N input rows)

Only plain `asc`/`desc` travel; every nulls-first/last variant changes which rows
survive a limit and would have to be matched against pyarrow's null placement
rather than assumed.

**Ties are the one visible non-determinism.** `order by state limit 5` over
duplicate states has no single right answer, and the source's five need not be
the ones SQL would have picked. That is SQL's own non-determinism for an
incomplete ORDER BY, but it does mean pushdown can change *which* equally-valid
rows come back. Add a unique tiebreaker if that matters.

## DuckDB transports: shell (default) and VGI (opt-in)

By default DuckDB reads a source through the `uv_run` macro. On POSIX that is a
`shellfs` pipe; on Windows a wrapper stages the stream to a temp `.arrow` file
that `read_arrow` then scans. Either way the source is started on every scan.
`shellfs` comes from the community repository before DuckDB 2.0 and from
Query.Farm's repository (`https://duckdb-extensions.query.farm`) from 2.0 on;
`shellfs_setup_sql` picks by the installed `duckdb` version.

`python_datasource_transport = "vgi"` reads it through
[VGI](https://query.farm/vgi/docs/python/) instead. VGI is a DuckDB extension
that runs table functions in pooled worker processes and speaks Arrow IPC over
their stdio:

```toml
[engine.config]
enable_python_datasources = true
python_datasource_transport = "vgi"
```

Each source is served one of two ways, chosen per source and remembered for the
executor's life:

- **Resident.** Before a query runs, `prepare_sources` starts the source itself
  as a pooled worker: `uv run --with vgi-python src.py --vgi`, or `landmarks --vgi`.
  It renders as `trilogy_src_<hash>.main.source('<args>')`. The worker stays up,
  so a warm query is a function call in an already-running process.
  - `--vgi` is part of both libraries: `run(fn)` in python and `Source::run` in
    rust (with the crate's `vgi` feature). It serves a `trilogy_source.main.source(args)`
    table function, where `args` is the same command line, parsed by the same
    parser, so the contract is unchanged; it is delivered per call instead of
    per process. `tests/io/test_vgi_conformance.py` holds both implementations'
    served answers to their one-shot output.
  - The alias hashes the source's path and version: its mtime, and for a python
    script the mtime of every `.py` beside it, since it may import them. The
    version is re-checked before every query, so a source edited under a
    running server gets a fresh worker on the next query, and the superseded
    worker is detached. vgi pools worker processes by command line, so the
    version also goes on it, as `--vgi --vgi-version <digest>`; a served source
    reads only `--vgi` and ignores the rest.
  - Startup is lazy: a source is attached by the first query that reads it,
    never ahead of time. All of that query's new sources start in parallel, so
    it waits for the slowest startup rather than the sum.
  - Each attach runs on its own side cursor. A failure there cannot abort the
    transaction the query runs in, and the separate cursors are what let the
    attaches overlap.
  - Idle workers are kept for an hour (`POOL_TIMEOUT`, `RESIDENT_IDLE_SECONDS`).
    The vgi default is 5s, shorter than the gap between an agent's queries, so
    nearly every query would otherwise restart the source.
  - A query scanning one source twice (a self-join, a recursive CTE beside its
    seed) gets a second pooled worker. Bind answers from the source's declared
    `schema` when the request cannot reshape it, without running the source,
    so the two scans run at once rather than one after another inside binds.
    A source with no declared schema, or one that projects its own columns,
    still runs at bind.
  - `.github/workflows/vgi.yml` installs haybarn and runs these tests on
    Ubuntu and Windows. Elsewhere they skip.
- **Bridge.** A source that cannot serve itself falls back to the bridge: a raw
  script, a published pytrilogy without `--vgi`, or a binary built without the
  feature. The bridge is one worker (`trilogy/dialect/duckdb_vgi.py`), attached
  by the first query that reads such a source, so a model whose sources all run
  resident never starts it. It renders `trilogy_io.main.script('/abs/src.py', '<args>')`.
  It starts the source per scan like `uv_run`, but streams its stdout straight
  to DuckDB with no staging.

In both modes DuckDB's projection is applied in the worker, and a failure still
surfaces as `PythonDatasourceError`. The worker reports it as a
`trilogy-script-failure {json}` payload carrying the exit code and stderr a
one-shot run would have produced.

Requirements and caveats:

- **It needs `haybarn`**, Query.Farm's DuckDB build. The `vgi` extension is not
  in DuckDB's public community repository, so stock `duckdb` cannot `LOAD` it.
  The transport switches the SQLAlchemy URL to `haybarn://` (`haybarn_engine.py`,
  a thin subclass of duckdb_engine's dialect). Install with `pytrilogy[vgi]`,
  which needs python >= 3.13 for `vgi-python`.
- **The extension build is pinned.** A worker speaks only the protocol of the
  vgi build it was made for, so pytrilogy installs one build by commit
  (`VGI_EXTENSION_VERSION` in `trilogy/dialect/duckdb.py`), not the moving
  latest, and bounds haybarn, `vgi-python` and the `vgi` crate to match. Bump
  them together; `https://haybarn-extensions.query.farm/community/v<engine>/<platform>/vgi/current.json`
  names the newest published build.
- **License:** `vgi`, `vgi-python` and the `vgi` crate are under the Query Farm
  Source-Available License, not OSI open source. That is why they are an
  optional extra and an opt-in cargo feature, never a default.
- **A resident source owns the worker's stdout.** The python side redirects
  `print` to stderr while the source runs. Anything writing to fd 1 directly
  (C code) would corrupt the stream.
- Pushdown args are unchanged, so the same transport-safety limits apply, even
  though VGI has no shell layer (see [Planner pushdown](#planner-pushdown)).

Benchmarks live in `local_scripts/vgi_benchmark/`. Windows warm medians, full
3-column scan:

| source | rows | current | vgi bridge | vgi resident |
| --- | --- | --- | --- | --- |
| python | 1M | 0.38s | 0.30s | 0.04s |
| python | 10M | 1.89s | 0.68s | 0.24s |
| rust | 1M | 0.23s | 0.05s | 0.04s |
| rust | 10M | 0.79s | 0.30s | 0.27s |

The current transport also stages ~290MB to disk per 10M-row scan on Windows.

## Not done yet

**Rows and errors from rust, and resident sources.** A `trilogy-io` crate
binary gets a span from its launcher (launch to exit, exit code) but not its row
count or error text; `--vgi` workers report nothing.

**VGI filter pushdown.** Resident workers take the planner's predicates through
`args`, exactly as the other transports do. VGI can also hand a worker DuckDB's
own filters (`filter_pushdown`), with no shell-safety limits; mapping those onto
`SourceRequest` would let more predicates reach the source.
