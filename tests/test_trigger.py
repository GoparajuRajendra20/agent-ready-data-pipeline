from copy import deepcopy

import pytest

from agent_ready import trigger
from botocore.exceptions import ClientError


def test_duplicate_delivery_uses_same_dag_run(monkeypatch):
    monkeypatch.setenv("RAW_BUCKET", "raw")
    monkeypatch.setenv("MWAA_ENVIRONMENT", "workshop")
    calls = []
    class Client:
        def invoke_rest_api(self, **kw):
            calls.append(kw)
            return {"RestApiStatusCode": 201 if len(calls) == 1 else 409}
    monkeypatch.setattr(trigger.boto3, "client", lambda _: Client())
    event = {"detail": {"bucket": {"name": "raw"}, "object": {"key": "incoming/orders.csv", "etag": "abc"}}}
    assert not trigger.handler(event, None)["duplicate"]
    assert trigger.handler(event, None)["duplicate"]
    assert calls[0]["Body"] == calls[1]["Body"]
    changed = deepcopy(event)
    changed["detail"]["object"]["etag"] = "changed"
    assert trigger.handler(changed, None)["batch_id"] != trigger.handler(event, None)["batch_id"]


def test_snapshot_does_not_retrigger(monkeypatch):
    monkeypatch.setenv("RAW_BUCKET", "raw")
    event = {"detail": {"bucket": {"name": "raw"}, "object": {"key": "snapshots/a.csv", "etag": "abc"}}}
    assert trigger.handler(event, None) == {"ignored": True}


@pytest.mark.parametrize("status", [409, 403, 500])
def test_api_exception_retries_errors_but_accepts_duplicate(monkeypatch, status):
    monkeypatch.setenv("RAW_BUCKET", "raw")
    monkeypatch.setenv("MWAA_ENVIRONMENT", "workshop")
    class Client:
        def invoke_rest_api(self, **kw):
            raise ClientError({"Error": {"Code": "RestApiClientException", "Message": "error"},
                               "RestApiStatusCode": status}, "InvokeRestApi")
    monkeypatch.setattr(trigger.boto3, "client", lambda _: Client())
    event = {"detail": {"bucket": {"name": "raw"}, "object": {"key": "incoming/orders.csv", "etag": "abc"}}}
    if status == 409:
        assert trigger.handler(event, None)["duplicate"]
    else:
        with pytest.raises(ClientError):
            trigger.handler(event, None)
