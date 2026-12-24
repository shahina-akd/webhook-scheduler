import uuid

import pytest


def test_submit_returns_the_job(system):
    response = system.api.post(
        "/jobs", json={"url": system.webhook_url, "payload": {"order": 1}}
    )
    assert response.status_code == 202
    job = response.json()
    assert job["state"] == "queued"
    assert job["url"] == system.webhook_url
    assert job["payload"] == {"order": 1}


def test_unknown_job_is_404(system):
    assert system.api.get(f"/jobs/{uuid.uuid4()}").status_code == 404


@pytest.mark.parametrize(
    "body",
    [
        '{"payload": {}}',
        '{"url": "not a url", "payload": {}}',
        '{"url": "ftp://example.com", "payload": {}}',
        '{"url": "http://127.0.0.1"}',
        # Valid to Python's JSON parser, but not storable as jsonb.
        '{"url": "http://127.0.0.1", "payload": NaN}',
        '{"url": "http://127.0.0.1", "payload": "\\u0000"}',
    ],
)
def test_bad_submissions_are_rejected(system, body):
    response = system.api.post(
        "/jobs", content=body, headers={"Content-Type": "application/json"}
    )
    assert response.status_code == 422
