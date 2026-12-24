import uuid
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest


def test_submit_returns_the_job(system):
    response = system.post_job(system.webhook_url, {"order": 1})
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
        '{"payload": {}, "on_unknown": "stop"}',
        '{"url": "not a url", "payload": {}, "on_unknown": "stop"}',
        '{"url": "ftp://example.com", "payload": {}, "on_unknown": "stop"}',
        '{"url": "http://127.0.0.1", "on_unknown": "stop"}',
        '{"url": "http://127.0.0.1", "payload": {}}',
        '{"url": "http://127.0.0.1", "payload": {}, "on_unknown": "maybe"}',
        # Valid to Python's JSON parser, but not storable as jsonb.
        '{"url": "http://127.0.0.1", "payload": NaN, "on_unknown": "stop"}',
        '{"url": "http://127.0.0.1", "payload": "\\u0000", "on_unknown": "stop"}',
    ],
)
def test_bad_submissions_are_rejected(system, body):
    response = system.api.post(
        "/jobs",
        content=body,
        headers={"Content-Type": "application/json", "Idempotency-Key": "bad"},
    )
    assert response.status_code == 422


@pytest.mark.parametrize("headers", [{}, {"Idempotency-Key": ""}, {"Idempotency-Key": "x" * 256}])
def test_a_usable_idempotency_key_is_required(system, headers):
    body = {"url": system.webhook_url, "payload": {}, "on_unknown": "stop"}
    assert system.api.post("/jobs", json=body, headers=headers).status_code == 422


def test_same_key_and_request_returns_the_original_job(system):
    first = system.post_job(system.webhook_url, {"a": 1, "b": 2}, key="k")
    # The order of keys in a JSON object has no meaning.
    second = system.post_job(system.webhook_url, {"b": 2, "a": 1}, key="k")

    assert (first.status_code, second.status_code) == (202, 200)
    assert second.json()["id"] == first.json()["id"]


def test_same_key_with_a_different_request_is_409(system):
    original = system.post_job(system.webhook_url, {"a": 1}, key="k").json()

    assert system.post_job(system.webhook_url, {"a": 2}, key="k").status_code == 409
    assert system.post_job(system.webhook_url + "/x", {"a": 1}, key="k").status_code == 409
    assert system.post_job(system.webhook_url, {"a": 1}, "retry", key="k").status_code == 409
    assert system.job(original["id"]) == original | {"attempts": []}


def test_simultaneous_submissions_create_one_job(system):
    barrier = Barrier(20)

    def submit(_):
        barrier.wait()
        return system.post_job(system.webhook_url, {"a": 1}, key="k")

    with ThreadPoolExecutor(20) as pool:
        responses = list(pool.map(submit, range(20)))

    assert sorted(r.status_code for r in responses) == [200] * 19 + [202]
    assert len({r.json()["id"] for r in responses}) == 1
    assert system.count_by_state() == {"queued": 1}
