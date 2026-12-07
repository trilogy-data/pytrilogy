# TPC-DS query03.preql (sf=1, DuckDB)

| operation | kind | total ms | remote ms | local ms | remote % | rows in | rows out | rows written | rows fetched | status |
|---|---|---|---|---|---|---|---|---|---|---|
| query03.preql | file | 88.5 | 17.7 | 70.9 | 20% | 2,971,453 | 89 |  | 89 | ok |
| &nbsp;&nbsp;ProcessedQuery | statement | 61.3 | 17.2 | 44.2 | 28% | 2,971,453 | 89 |  |  | ok |

## ProcessedQuery operators

| operator | source | rows in | rows out | cpu ms (all threads) |
|---|---|---|---|---|
| TOP_N |  | 89 | 89 | 0.1 |
| &nbsp;&nbsp;PROJECTION |  | 89 | 89 | 0.0 |
| &nbsp;&nbsp;&nbsp;&nbsp;HASH_GROUP_BY |  | 975 | 89 | 5.3 |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;PROJECTION |  | 975 | 975 | 0.0 |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;PROJECTION |  | 975 | 975 | 0.1 |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;HASH_JOIN |  | 1,125 | 975 | 0.2 |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;HASH_JOIN |  | 1,014 | 975 | 1.5 |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;SEQ_SCAN | memory.main.store_sales | 2,880,404 | 975 | 36.0 |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;SEQ_SCAN | memory.main.item | 18,000 | 39 | 0.5 |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;FILTER |  | 6,000 | 150 | 0.1 |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;SEQ_SCAN | memory.main.date_dim | 73,049 | 6,000 | 0.2 |
