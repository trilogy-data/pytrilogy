# TPC-DS query03.preql (sf=1, DuckDB)

| operation | kind | total ms | remote ms | local ms | remote % | rows in | rows out | rows written | rows fetched | status |
|---|---|---|---|---|---|---|---|---|---|---|
| query03.preql | file | 95.4 | 17.5 | 77.9 | 18% | 2,971,453 | 89 |  | 89 | ok |
| &nbsp;&nbsp;ProcessedQuery | statement | 18.6 | 17.0 | 1.6 | 91% | 2,971,453 | 89 |  |  | ok |

## ProcessedQuery operators

| operator | source | rows in | rows out | cpu ms |
|---|---|---|---|---|
| RESULT_COLLECTOR |  | 89 | 0 | 0.0 |
| &nbsp;&nbsp;TOP_N |  | 89 | 89 | 0.3 |
| &nbsp;&nbsp;&nbsp;&nbsp;PROJECTION |  | 89 | 89 | 0.1 |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;HASH_GROUP_BY |  | 975 | 89 | 2.1 |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;PROJECTION |  | 975 | 975 | 0.0 |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;PROJECTION |  | 975 | 975 | 0.1 |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;HASH_JOIN |  | 1,125 | 975 | 0.3 |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;HASH_JOIN |  | 1,014 | 975 | 1.6 |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;SEQ_SCAN | memory.main.store_sales | 2,880,404 | 975 | 36.5 |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;SEQ_SCAN | memory.main.item | 18,000 | 39 | 0.4 |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;FILTER |  | 6,000 | 150 | 0.1 |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;SEQ_SCAN | memory.main.date_dim | 73,049 | 6,000 | 0.2 |
