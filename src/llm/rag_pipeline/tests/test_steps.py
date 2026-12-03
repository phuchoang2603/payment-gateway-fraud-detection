from types import SimpleNamespace

import pytest
from psycopg import OperationalError
from psycopg.errors import UndefinedTable

from fraud_rag_pipeline import steps


@pytest.fixture
def offline_rows(monkeypatch):
    monkeypatch.setattr(steps.offline, "catalog", lambda: None)
    monkeypatch.setattr(steps.offline, "table", lambda lakehouse: None)
    monkeypatch.setattr(steps.offline, "rows", lambda table, version: SimpleNamespace(num_rows=3))


def online_entities(monkeypatch, result=None, error=None):
    def count():
        if error is not None:
            raise error
        return result

    monkeypatch.setattr(steps.store, "online_entities", count)


def test_already_stored_when_online_entities_match_the_offline_rows(offline_rows, monkeypatch):
    online_entities(monkeypatch, result=3)

    assert steps.already_stored("abc", 3) is True


def test_missing_online_table_means_not_stored_yet(offline_rows, monkeypatch):
    online_entities(monkeypatch, error=UndefinedTable("relation does not exist"))

    assert steps.already_stored("abc", 3) is False


def test_other_online_store_errors_propagate(offline_rows, monkeypatch):
    online_entities(monkeypatch, error=OperationalError("password authentication failed"))

    with pytest.raises(OperationalError):
        steps.already_stored("abc", 3)
