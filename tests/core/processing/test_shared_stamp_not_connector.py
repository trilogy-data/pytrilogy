"""Two scans already joined on a requested key do not pay to also share an
unrequested column (a freshness stamp both materializations carry), so the
cover keeps them over a twin without the stamp (issue #1211)."""

import pytest

from trilogy import Dialects
from trilogy.core.models.environment.environment import Environment

MODEL = """
property <*>.updated_through datetime;
key book_id string;
property book_id.title string;
key body_id string;
property <book_id, body_id>.mention_count int;

datasource books_raw (book_id, title) grain (book_id) address books_raw;
datasource books (book_id, title, ~updated_through) grain (book_id) address books;
datasource refs (book_id, body_id, mention_count, ~updated_through)
grain (book_id, body_id) address refs;
"""


@pytest.mark.parametrize(
    "query",
    [
        "select title, mention_count;",
        "select title, body_id, mention_count;",
        "select book_id, title, body_id, mention_count;",
    ],
)
def test_shared_stamp_does_not_push_cover_to_twin(query: str) -> None:
    env = Environment()
    env.parse(MODEL)
    sql = Dialects.DUCK_DB.default_executor(environment=env).generate_sql(query)[-1]
    assert '"books_raw"' not in sql
    assert '"books"' in sql and '"refs"' in sql
    assert '"updated_through"' not in sql
