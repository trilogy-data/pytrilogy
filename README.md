<div align="center">
  <br/>
  <a href="https://trilogydata.dev">
      <img height="125" alt="Trilogy Logo" src="./assets/trilogy.png" />
  </a>
  <br/>
  <br/>
</div>

<p align="center">
  <a href="https://trilogydata.dev/"><img src="https://img.shields.io/badge/INTRO-WEB-orange?" alt="Website" /></a>
  <a href="https://discord.gg/Z4QSSuqGEd"><img src="https://img.shields.io/badge/DISCORD-CHAT-red?logo=discord" alt="Discord" /></a>
  <a href="https://badge.fury.io/py/pytrilogy"><img src="https://badge.fury.io/py/pytrilogy.svg" alt="PyPI version" /></a>
</p>

<p align="center">
  <b>Trilogy</b> is a batteries-included data-productivity toolkit that accelerates SQL-based analytics with a typed, expressive language. It's great for humans - and even better for agents.
  Start with a single file and scale fast with a rich ecosystem, including UI and CLI tooling, public models to get started, rich python integration, and modern visuals and reporting.
  <br/>
</p>


## Why Trilogy

SQL is the best way to work with data with but shows strain at scale and as it ages. Can we have the pros without the cons? We believe you can.

Trilogy adds a lightweight semantic layer to keep SQL fast through the full lifecycle of analytics - from exploration to production.
It provides a full stack for interactive, visualization, and orchestration that can be adopted incrementally and without lock-in; 
start with checking types and asking agents questions; end with a more efficient and productive warehouse.

Headline features:

- No manual joins; no from clause
- Reusable models, types, and functions
- Safe refactoring across queries
- Supports all standard engines: BigQuery, DuckDB, Snowflake, Databricks, ClickHouse, Postgres and more
- Easy to write - for humans and AI
- Built-in semantic layer without boilerplate or YAML

This repo contains [pytrilogy](https://github.com/trilogy-data/pytrilogy), the reference implementation of the core language and CLI.


**Install**
To try it out, include both the CLI and serve dependencies.

```bash
pip install pytrilogy[cli,serve]
```
or
```bash
uv tool install "pytrilogy[cli,serve]"
```

## Docs and Website

> [!TIP]
> **Try it now:** [Open-source studio](https://trilogydata.dev/trilogy-studio-core/) | [Interactive demo](https://trilogydata.dev/demo/) | [Documentation](https://trilogydata.dev/)


### Hello World

Trilogy includes a public model registry with prebuilt models
to let you get started on the data work fast. 
Run the below to import, query, and explore one of these models directly.

```bash
# 1. Pull a public model (fetches its .preql files, examples, and trilogy.toml).
trilogy public fetch faa ./faa-demo
cd faa-demo

# 2. Run a quick adhoc query (--import prepends the import for you — discover
# what's available with `trilogy explore flight.preql`)
trilogy run --import flight "select aircraft.model.name, count order by count desc limit 5;"

# Plot it
trilogy run --import flight "chart layer barh ( y_axis <- carrier.name, x_axis <- count(id) as flight_count ) order by flight_count desc limit 10;"

# 3. Build the rollup declared in example.preql (see below)
trilogy refresh example.preql

# 4. Same query, with the rollup in scope: it now reads daily_airplane_usage
# instead of joining the raw flights to aircraft and models
trilogy run --import example "select aircraft.model.name, count order by count desc limit 5;"

# 5. Launch the Studio UI against the live model (opens your browser) to explore + query
trilogy serve .
```

`trilogy serve . --mcp` (install `pytrilogy[mcp]`) also exposes the model to agents
as an MCP server at `http://localhost:8100/mcp`, with tools to list models, describe
their fields, read the syntax reference and run queries:

```bash
claude mcp add --transport http trilogy http://localhost:8100/mcp
```

`serve` binds to localhost by default, where `/mcp` needs no token (the MCP SDK's
Host/Origin checks guard it). `--host 0.0.0.0` exposes the server to the network;
then `/mcp` requires the printed token as an `X-Trilogy-Token` header, since queries
can run arbitrary SQL.

`example.preql` declares the rollup. The query never names it: the planner
answers from any datasource that holds the concepts at the query's grain or
finer, re-aggregating as needed, so the physical layer can change without
touching what consumes it.

```trilogy
import flight;

# derive reusable concepts
auto flight_date <- dep_time::date;

# a rollup: once `trilogy refresh` builds it, queries for `count` at this grain
# or coarser (e.g. by aircraft.model.name alone) read it instead of raw flights
datasource daily_airplane_usage (
    flight_date,
    aircraft.model.name,
    count
)
grain (flight_date, aircraft.model.name)
address daily_airplane_usage;
```

Browse other available models with `trilogy public list` (filter with
`--engine duckdb` or `--tag benchmark`). Every model in
[trilogy-public-models](https://github.com/trilogy-data/trilogy-public-models)
is pullable.


## Principles

Versus SQL, Trilogy aims to: 

**Keep:**
- Correctness
- Accessibility

**Improve:**
- Simplicity
- Refactoring and maintainability
- Reusability and composability
- Expressivness

**Maintain:**
- Acceptable performance

## Backend Support

| Backend | Status | Install | Notes |
|---------|--------|---------|-------|
| **BigQuery** | Core | `pytrilogy[bigquery]` | Full support |
| **DuckDB** | Core | included | Full support |
| **Snowflake** | Core | `pytrilogy[snowflake]` | Full support |
| **SQLite** | Core | included | Full support |
| **ClickHouse** | Beta | `pytrilogy[clickhouse]` or `pytrilogy[chdb]` (embedded) | Executed in tests through embedded chdb; server smoke tests opt-in |
| **Databricks** | Experimental | `pytrilogy[databricks]` | Smoke-tested against a SQL warehouse; opt-in live tests |
| **Postgres** | Experimental | `pytrilogy[postgres]` | Rendering tests only |
| **MySQL** | Experimental | `pytrilogy[mysql]` | Rendering tests only |
| **Trino** | Experimental | `trino` driver | Rendering tests only |
| **Presto** | Experimental | `pyhive` driver | Rendering tests only |
| **SQL Server** | Experimental | — | SQL generation only; no built-in connection |
| **Dataframe** | Experimental | `pandas` | pandas DataFrames queried through DuckDB |

## Syntax Overview

### Trilogy `preql` models are compositions of types, keys, and properties

Save the following code in a file named `hello.preql`

```python
# semantic model is abstract from data

type word string; # types can be used to provide expressive metadata tags that propagate through dataflow

key sentence_id int;
property sentence_id.word_one string::word; # comments after a definition 
property sentence_id.word_two string::word; # are syntactic sugar for adding
property sentence_id.word_three string::word; # a description to it

# comments in other places are just comments

# define our datasource to bind the model to data
# for most work, you can import something already defined
# testing using query fixtures is a common pattern
datasource word_one(
    sentence: sentence_id,
    word:word_one
)
grain(sentence_id)
query '''
select 1 as sentence, 'Hello' as word
union all
select 2, 'Bonjour'
''';

datasource word_two(
    sentence: sentence_id,
    word:word_two
)
grain(sentence_id)
query '''
select 1 as sentence, 'World' as word
union all
select 2 as sentence, 'World'
''';

datasource word_three(
    sentence: sentence_id,
    word:word_three
)
grain(sentence_id)
query '''
select 1 as sentence, '!' as word
union all
select 2 as sentence, '!'
''';

def concat_with_space(x,y) -> x || ' ' || y;

# an actual select statement
# joins are automatically resolved between the 3 sources
with sentences as
select sentence_id, @concat_with_space(word_one, word_two) || word_three as text;

WHERE 
    sentences.sentence_id in (1,2)
SELECT
    sentences.text
;
```

**Run it:**
```bash
trilogy run hello.preql duckdb
```

![UI Preview](./assets/hello-world.png)

### Python SDK Intro

Use the python SDK to embed Trilogy in larger python workflows. 

A BigQuery example, similar to the [BigQuery quickstart](https://cloud.google.com/bigquery/docs/quickstarts/query-public-dataset-console):

```python
from trilogy import Dialects, Environment

environment = Environment()

environment.parse('''
key name string;
key gender string;
key state string;
key year int;
key yearly_name_count int; int;

datasource usa_names(
    name:name,
    number:yearly_name_count,
    year:year,
    gender:gender,
    state:state
)
address `bigquery-public-data.usa_names.usa_1910_2013`;
''')

executor = Dialects.BIGQUERY.default_executor(environment=environment)

results = executor.execute_text('''
WHERE
    name = 'Elvis'
SELECT
    name,
    sum(yearly_name_count) -> name_count 
ORDER BY
    name_count desc
LIMIT 10;
''')

# multiple queries can result from one text batch
for row in results:
    # get results for first query
    answers = row.fetchall()
    for x in answers:
        print(x)
```

### LLM Usage

Connect to your favorite provider and generate queries with confidence.

```python
from trilogy import Environment, Dialects
from trilogy.ai import Provider, text_to_query
import os

executor = Dialects.DUCK_DB.default_executor(
    environment=Environment(working_path=Path(__file__).parent)
)

api_key = os.environ.get(OPENAI_API_KEY)
if not api_key:
    raise ValueError("OPENAI_API_KEY required for gpt generation")
# load a model
executor.parse_file("flight.preql")
# create tables in the DB if needed
executor.execute_file("setup.sql")
# generate a query
query = text_to_query(
    executor.environment,
    "number of flights by month in 2005",
    Provider.OPENAI,
    "gpt-6-luna",
    api_key,
)

# print the generated trilogy query
print(query)
# run it
results = executor.execute_text(query)[-1].fetchall()
assert len(results) == 12

for row in results:
    # all monthly flights are between 5000 and 7000
    assert row[1] > 5000 and row[1] < 7000, row

```

### CLI Usage

Trilogy can be run through a CLI tool, also named 'trilogy'.

**Basic syntax:**
```bash
trilogy run <cmd or path to trilogy file> <dialect>
```

**With backend options:**
```bash
trilogy run "key x int; datasource test_source(i:x) grain(x) address test; select x;" duckdb --path <path/to/database>
```

**Format code:**
```bash
trilogy fmt <path to trilogy file>
```

**Browse and pull public models:**
```bash
trilogy public list [--engine duckdb] [--tag benchmark]
trilogy public fetch <model-name> [<dir>] [--no-examples]
```

Fetches model source files, setup scripts, and a ready-to-use `trilogy.toml`
from [trilogy-public-models](https://github.com/trilogy-data/trilogy-public-models)
into a local directory so you can immediately `refresh` and `serve` it.

### Managing workspace files from the CLI

`trilogy file` has shell-agnostic CRUD operations on the filesystem.

```bash
trilogy file list .                      # list entries (-r for recursive, -l for size)
trilogy file read reporting.preql        # dump contents to stdout
trilogy file write path --content "..."  # create/overwrite from a string
trilogy file write path --from-file src  # copy from a local file
trilogy file write path --from-url URL   # fetch from http(s):// or file:// URL
trilogy file delete path --recursive     # remove a file or directory
trilogy file move old.preql new.preql    # rename within a backend
trilogy file exists path                 # exit 0 if present, 1 otherwise
```

#### Backend Configuration

**BigQuery:**
- Uses applicationdefault authentication (TODO: support arbitrary credential paths)
- In Python, you can pass a custom client

**DuckDB:**
- `--path` - Optional database file path

**Postgres:**
- `--host` - Database host
- `--port` - Database port  
- `--username` - Username
- `--password` - Password
- `--database` - Database name

**Snowflake:**
- `--account` - Snowflake account
- `--username` - Username
- `--password` - Password

**Databricks:**
- `--host` - Workspace hostname (default: `DATABRICKS_HOST`)
- `--http_path` - SQL warehouse HTTP path (default: `DATABRICKS_HTTP_PATH`)
- `--access_token` - Personal access token (default: `DATABRICKS_TOKEN`)
- `--catalog` / `--schema` - Optional default catalog and schema

## Config Files
The CLI can pick up default configuration from a config file in the toml format. 
Detection will be recursive form parent directories of the current working directory,
including the current working directory.

This can be used to set
- default engine and arguments
- parallelism for execute for the CLI
- any startup commands to run whenever creating an executor.

```toml
# Trilogy Configuration File
# Learn more at: https://github.com/trilogy-data/pytrilogy

[engine]
# Default dialect for execution
dialect = "duck_db"

# Parallelism level for directory execution
# parallelism = 2

# Connection parameters for the dialect; ${env:VAR} reads an environment variable
[engine.config]
# db_location = "local.duckdb"

# Startup scripts to run before execution
[setup]
# startup_trilogy = []
sql = ['setup/setup_dev.sql']
```

`trilogy init [path] [dialect]` scaffolds this file, alongside `root/` (where
`trilogy ingest` writes generated models by default), `jobs/`, and an example
script. Passing a dialect (`trilogy init . bigquery`) pins `engine.dialect` and
stubs out that dialect's connection parameters in `[engine.config]`. Init
refuses to run over an existing `trilogy.toml`; `--force` overwrites it and
leaves every other file untouched.

### Declared dependencies

Directory runs (`trilogy run .`) order scripts by what they import, declare
and persist, and a script whose upstream failed is skipped. A `[dependencies]`
table declares the one kind of edge content cannot express — a script that
runs *because* another one failed:

```toml
[dependencies]
"repair.preql" = { after = ["refresh.preql"], when = "failed" }
```

`when` is `completed` (the default, and the derived-edge rule), `failed`,
`always`, or `stale`. A `failed` script stands down as a successful skip when its upstreams
held, so the run stays green — and anything downstream of it stands down the
same way, since the script it was waiting on never ran. It runs when one of
them broke, and anything it hands back — a `call`ed program printing
`::trilogy-output name=fix_pr value=https://…` — is listed under Outputs after
the summary and recorded in the `--report-file` report. Paths are relative to
the toml, and naming a script the run does not manage is an error.

A key can be a glob, where `*` stays within one directory and `**` does not. It
never matches the scripts it runs after, and an entry that names a script wins
over a glob that matches it.

`stale` is for scheduled jobs on a platform that supports it: `after` names a
job that runs `trilogy state`, and each dependent `refresh` is started only if
that job finds it stale. Locally it orders nothing, since `trilogy refresh`
already checks each asset itself.

```toml
[dependencies]
"raw/**/*.preql" = { after = ["raw/freshness.preql"], when = "stale" }
```

## More Resources

- [Interactive demo](https://trilogydata.dev/demo/)
- [Public model repository](https://github.com/trilogy-data/trilogy-public-models) - Great place for modeling examples
- [Full documentation](https://trilogydata.dev/)

## Python API Integration

### Root Imports

Are stable and should be sufficient for executing code from Trilogy as text.

```python
from pytrilogy import Executor, Dialect
```

### Authoring Imports

Are also stable, and should be used for cases which programatically generate Trilogy statements without text inputs
or need to process/transform parsed code in more complicated ways.

```python
from pytrilogy.authoring import Concept, Function, ...
```

## Contributing

Clone repository and install requirements.txt and requirements-test.txt.

Please open an issue first to discuss what you would like to change, and then create a PR against that issue.

## Similar Projects

Trilogy combines two aspects: a semantic layer and a query language. Examples of both are linked below:

**Semantic layers** - tools for defining a metadata layer above SQL/warehouse to enable higher level abstractions:
- [MetricFlow](https://github.com/dbt-labs/metricflow)
- [Cube](https://github.com/cube-js/cube)  
- [Zillion](https://github.com/totalhack/zillion)

**Better SQL** has been a popular space. We believe Trilogy takes a different approach than the following, but all are worth checking out. Please open PRs/comment for anything missed!
- [Malloy](https://github.com/malloydata/malloy)
- [Preql](https://github.com/erezsh/Preql)
- [PRQL](https://github.com/PRQL/prql)
