"""BigQuery executors for tests that only render SQL.

``Dialects.BIGQUERY.default_executor()`` resolves a real client, and with it
Application Default Credentials, as it connects. A test that never queries
needs neither, so it gets a stand-in that fails if anything does reach for it.
"""

from typing import Any

from trilogy import Dialects, Executor
from trilogy.dialect.config import BigQueryConfig


class OfflineBigQueryClient:
    project = "offline-project"

    def __getattr__(self, name: str) -> Any:
        raise AssertionError(f"a rendering-only test used the BigQuery client: {name}")


def offline_bigquery_executor(**kwargs: Any) -> Executor:
    return Dialects.BIGQUERY.default_executor(
        conf=BigQueryConfig(client=OfflineBigQueryClient()), **kwargs
    )
