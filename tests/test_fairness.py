from holding_server import holding_server

from tools.harness import wait_for


def test_slow_endpoint_does_not_delay_a_fast_one(system):
    with holding_server() as (slow_url, requests):
        for n in range(30):
            system.submit(slow_url, n)
        # 10 slots, and limits long enough that the slow jobs stay in progress.
        system.start_worker(REQUEST_TIMEOUT_SECONDS="30", LEASE_SECONDS="60")
        wait_for(lambda: len(requests) == 5)

        # 25 slow jobs were due before this one, but it does not have to wait for them.
        fast_id = system.submit(system.webhook_url, {})["id"]
        assert system.wait_until_final(fast_id)["state"] == "succeeded"

        # Still exactly the cap, although five slots are free.
        assert len(requests) == 5
        assert system.in_flight(slow_url) == 5

        def all_done():
            for request in list(requests):
                request.release.set()
            return system.count_by_state() == {"succeeded": 31}

        wait_for(all_done)

    assert system.in_flight(slow_url) == 0
    assert system.in_flight(system.webhook_url) == 0


def test_endpoints_take_turns(system):
    first, second = f"{system.webhook_url}?c=1", f"{system.webhook_url}?c=2"
    # Everything for the first customer is due before anything for the second.
    jobs = [system.submit(first, "first")["id"] for _ in range(3)]
    jobs += [system.submit(second, "second")["id"] for _ in range(3)]

    system.start_worker(WORKER_SLOTS="1")
    for job_id in jobs:
        system.wait_until_final(job_id)

    order = [entry["body"].strip('"') for entry in system.received()]
    # Either may go first, since neither has been served yet. After that they alternate.
    assert order in (["first", "second"] * 3, ["second", "first"] * 3)
