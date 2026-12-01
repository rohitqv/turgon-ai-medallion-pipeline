"""The agent role exists but its state store is unusable: every entry point says UNAVAILABLE."""
import dataclasses

import pytest

from agents.cli import approve, report
from agents.core import graph, state_db
from pipeline.common.db import connect as admin_connect


def drop_agent_schema(settings) -> None:
    conn = admin_connect(settings)
    conn.autocommit = True
    try:
        conn.cursor().execute("drop schema agent cascade")
    finally:
        conn.close()


@pytest.fixture
def no_schema(agent_settings):
    drop_agent_schema(agent_settings)
    return agent_settings


def wrong_password(settings):
    pg = dataclasses.replace(settings.pg, passwords={**settings.pg.passwords, "agent": "wrong"})
    return dataclasses.replace(settings, pg=pg)


def test_connect_without_schema_is_unavailable(no_schema):
    with pytest.raises(state_db.StateStoreUnavailable) as e:
        state_db.connect(no_schema)
    assert str(e.value) == state_db.UNAVAILABLE


def test_report_without_schema(no_schema, capsys):
    assert report.main([], settings=no_schema) == 2
    cap = capsys.readouterr()
    assert state_db.UNAVAILABLE in cap.err and "Traceback" not in cap.err and cap.out == ""


def test_approve_list_without_schema(no_schema, capsys):
    assert approve.main(["list"], settings=no_schema) == 2
    cap = capsys.readouterr()
    assert state_db.UNAVAILABLE in cap.err and "Traceback" not in cap.err


def test_classify_main_without_schema(no_schema, monkeypatch, capsys):
    from agents.silver import classify as C
    monkeypatch.setattr("pipeline.common.settings.get_settings", lambda: no_schema)
    assert C.main(["taxonomy"]) == 2
    err = capsys.readouterr().err
    assert state_db.UNAVAILABLE in err and "Traceback" not in err


def test_make_checkpointer_wrong_password_is_unavailable(agent_settings):
    with pytest.raises(state_db.StateStoreUnavailable) as e:
        graph.make_checkpointer(wrong_password(agent_settings))
    assert str(e.value) == state_db.UNAVAILABLE


def test_make_checkpointer_without_schema_is_unavailable(no_schema):
    with pytest.raises(state_db.StateStoreUnavailable):
        graph.make_checkpointer(no_schema)


def test_failed_checkpointer_leaves_no_proposal(agent_settings, monkeypatch):
    def boom(settings):
        raise state_db.StateStoreUnavailable(state_db.UNAVAILABLE)
    monkeypatch.setattr(graph, "make_checkpointer", boom)
    spec = graph.AgentSpec(name="fake", output_model=graph.ReviewResult, tools=[],
                           build_context=lambda: {}, validate=lambda m: [],
                           render_artifact=lambda m: ("md", ""), promote=lambda m: [])
    llm = object()
    with pytest.raises(state_db.StateStoreUnavailable):
        graph.run_agent(spec, agent_settings, llm_mid=llm, llm_review=llm)
    conn = state_db.connect(agent_settings)
    try:
        assert state_db.list_proposals(conn) == []
    finally:
        conn.close()
