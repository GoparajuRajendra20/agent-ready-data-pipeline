"""Exercise remote lifecycle failures without credentials or live AWS resources."""
from unittest.mock import Mock

import pytest

from agent_ready.serverless import deploy_profiler, find_workflow, wait_for_run


def test_workflow_lookup_follows_pagination():
    client = Mock()
    client.list_workflows.side_effect = [
        {"Workflows": [], "NextToken": "second"},
        {"Workflows": [{"Name": "profiler", "WorkflowArn": "arn:existing"}]},
    ]
    assert find_workflow(client, "profiler")["WorkflowArn"] == "arn:existing"
    client.list_workflows.assert_called_with(NextToken="second")


def test_existing_workflow_is_not_uploaded_or_changed_without_opt_in(tmp_path):
    session, client = Mock(), Mock()
    session.client.return_value = client
    client.list_workflows.return_value = {
        "Workflows": [{"Name": "profiler", "WorkflowArn": "arn:existing"}]}
    with pytest.raises(RuntimeError, match="already exists"):
        deploy_profiler(session, tmp_path / "definition.yaml", "000000000000", "profiler")
    client.upload_file.assert_not_called()
    client.update_workflow.assert_not_called()
    client.create_workflow.assert_not_called()


def test_monitor_waits_through_active_states_without_starting_another_run():
    client = Mock()
    client.get_workflow_run.side_effect = [
        {"RunDetail": {"RunState": "QUEUED"}},
        {"RunDetail": {"RunState": "RUNNING"}},
        {"RunDetail": {"RunState": "SUCCESS"}},
    ]
    results = []
    assert wait_for_run(client, "arn:test", "run-1", interval=0,
                        on_result=results.append)["RunDetail"]["RunState"] == "SUCCESS"
    assert len(results) == 3
    client.start_workflow_run.assert_not_called()


@pytest.mark.parametrize("state", ["FAILED", "STOPPED"])
def test_unsuccessful_terminal_run_is_an_error(state):
    client = Mock()
    client.get_workflow_run.return_value = {"RunDetail": {"RunState": state}}
    with pytest.raises(RuntimeError, match=state):
        wait_for_run(client, "arn:test", "run-1")


def test_timeout_does_not_trigger_duplicate_work():
    client = Mock()
    with pytest.raises(TimeoutError, match="existing run"):
        wait_for_run(client, "arn:test", "run-1", timeout=0)
    client.start_workflow_run.assert_not_called()
