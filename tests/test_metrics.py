from tools.harness import wait_for


def scrape(system):
    response = system.api.get("/metrics")
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/plain; version=0.0.4")
    lines = [line for line in response.text.splitlines() if not line.startswith("#")]
    return {name: float(value) for name, value in (line.rsplit(" ", 1) for line in lines)}


def test_metrics_start_at_zero(system):
    metrics = scrape(system)
    assert len(metrics) == 13
    assert set(metrics.values()) == {0}


def test_metrics_follow_the_jobs(system):
    ok_id = system.submit(system.webhook_url, {})["id"]
    rejected_id = system.submit(f"{system.webhook_url}?status=400", {})["id"]

    before = scrape(system)
    assert before['webhook_jobs{state="queued"}'] == 2
    assert before['webhook_endpoints{health="healthy"}'] == 2
    assert before["webhook_oldest_due_job_seconds"] > 0

    system.start_worker()
    system.wait_until_final(ok_id)
    system.wait_until_final(rejected_id)

    after = scrape(system)
    assert after['webhook_jobs{state="queued"}'] == 0
    assert after['webhook_jobs{state="succeeded"}'] == 1
    assert after['webhook_jobs{state="dead"}'] == 1
    assert after['webhook_attempts_total{outcome="succeeded"}'] == 1
    assert after['webhook_attempts_total{outcome="failed"}'] == 1
    assert after["webhook_in_flight"] == 0
    assert after["webhook_oldest_due_job_seconds"] == 0


def test_metrics_show_deliveries_in_progress(system):
    system.submit(f"{system.webhook_url}?stall=0.8", {})
    system.start_worker()
    wait_for(lambda: scrape(system)["webhook_in_flight"] == 1)
