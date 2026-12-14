import pytest

from psqlgraph.query import GraphQuery
from psqlgraph.session import GraphSession
from test import models


@pytest.mark.parametrize("method", ["subq_path", "subq_without_path"])
@pytest.mark.parametrize("dotted_path", ["foos", "foos.foobars"])
def test_subq_path_preserves_list(method, dotted_path):
    with GraphSession(query_cls=GraphQuery) as session:
        query = session.query(models.Test)
        traverse = getattr(query, method)
        expected = str(traverse(dotted_path))
        path = dotted_path.split(".")

        # Call twice to verify caller-supplied lists can be reused across queries.
        for _ in range(2):
            assert str(traverse(path)) == expected
            assert path == dotted_path.split(".")
