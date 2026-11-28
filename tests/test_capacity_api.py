"""End-to-end HTTP tests for the capacity management API."""

from __future__ import annotations

import time

import pytest
from fastapi.testclient import TestClient

from app import main
from app.storage import BLOCK_SIZE, ZERO_BLOCK


@pytest.fixture
def client(paths, monkeypatch):
    _, template, data_dir = paths
    monkeypatch.setenv("DIFF_DISK_DATA", data_dir)
    monkeypatch.setenv("DIFF_DISK_TEMPLATE", template)
    monkeypatch.setenv("DIFF_DISK_GC_BATCH", "8")
    monkeypatch.setenv("DIFF_DISK_MAX_BODY_BYTES", str(BLOCK_SIZE * 4))
    from app import config

    monkeypatch.setattr(config, "settings", config.load_settings())
    with TestClient(main.app) as c:
        yield c


def _wait_terminal(client, run_id):
    for _ in range(200):
        rec = client.get(f"/v1/shrink/runs/{run_id}").json()
        if rec["state"] != "running":
            return rec
        time.sleep(0.02)
    raise AssertionError("shrink run did not finish")


def test_capacity_endpoint_reports_committed_capacity(client):
    health = client.get("/health").json()
    initial = health["block_count"]

    r = client.get("/v1/capacity")
    assert r.status_code == 200
    body = r.json()
    assert body["capacity"] == initial
    assert body["capacity_bytes"] == initial * BLOCK_SIZE
    assert body["block_size"] == BLOCK_SIZE
    assert body["template_block_count"] == initial
    assert body["shrink_running"] is False

    # health also carries the committed capacity and shrink flag
    assert health["capacity"] == initial
    assert health["shrink_running"] is False


def test_grow_over_http_serves_zero_in_new_range(client):
    initial = client.get("/v1/capacity").json()["capacity"]
    r = client.post("/v1/capacity", json={"capacity": initial + 5})
    assert r.status_code == 200
    assert r.json()["capacity"] == initial + 5

    for i in range(initial, initial + 5):
        assert client.get(f"/v1/blocks/{i}").content == ZERO_BLOCK

    # the first block past the new capacity is rejected
    r = client.get(f"/v1/blocks/{initial + 5}")
    assert r.status_code == 404
    assert r.json()["error"] == "BlockOutOfRange"


def test_put_and_resize_aliases_behave_the_same(client):
    initial = client.get("/v1/capacity").json()["capacity"]
    r = client.put("/v1/capacity", json={"capacity": initial + 2})
    assert r.status_code == 200
    assert r.json()["capacity"] == initial + 2

    r = client.post("/v1/capacity/resize", json={"capacity": initial + 4})
    assert r.status_code == 200
    assert r.json()["capacity"] == initial + 4


def test_invalid_capacity_rejected(client):
    r = client.post("/v1/capacity", json={"capacity": 0})
    assert r.status_code == 422  # pydantic Field(gt=0)
    r = client.post("/v1/capacity", json={"capacity": -1})
    assert r.status_code == 422
    r = client.post("/v1/capacity", json={})
    assert r.status_code == 422


def test_shrink_rejected_with_block_index_and_unchanged_capacity(client):
    initial = client.get("/v1/capacity").json()["capacity"]
    target = initial - 3

    r = client.post("/v1/capacity", json={"capacity": target})
    assert r.status_code == 409
    body = r.json()
    assert body["error"] == "ShrinkRejected"
    assert target <= body["block_index"] < initial
    assert body["requested_capacity"] == target
    # capacity unchanged
    assert client.get("/v1/capacity").json()["capacity"] == initial


def test_successful_shrink_then_regrow_reads_zero(client):
    initial = client.get("/v1/capacity").json()["capacity"]
    target = initial - 4
    for i in range(target, initial):
        client.post(f"/v1/blocks/{i}/discard")

    r = client.post("/v1/capacity", json={"capacity": target})
    assert r.status_code == 200
    assert r.json()["capacity"] == target

    # tail no longer addressable
    assert client.get(f"/v1/blocks/{target}").status_code == 404

    # regrow: the whole range reads zero without any explicit writes
    r = client.post("/v1/capacity", json={"capacity": initial})
    assert r.status_code == 200
    for i in range(target, initial):
        assert client.get(f"/v1/blocks/{i}").content == ZERO_BLOCK
        assert client.get(f"/v1/blocks/{i}/status").json()["state"] == "discarded"


def test_async_shrink_lifecycle_over_http(client):
    initial = client.get("/v1/capacity").json()["capacity"]
    target = initial - 4
    for i in range(target, initial):
        client.post(f"/v1/blocks/{i}/discard")

    r = client.post("/v1/shrink/start", json={"capacity": target})
    assert r.status_code == 200
    run = r.json()
    assert run["state"] == "running"
    run_id = run["run_id"]
    assert run["target_capacity"] == target

    final = _wait_terminal(client, run_id)
    assert final["state"] == "done"
    # capacity unchanged until commit
    assert client.get("/v1/capacity").json()["capacity"] == initial

    r = client.post(f"/v1/shrink/runs/{run_id}/commit")
    assert r.status_code == 200
    assert r.json()["state"] == "done"
    assert client.get("/v1/capacity").json()["capacity"] == target

    # run is listed and retrievable
    listed = client.get("/v1/shrink/runs").json()
    assert any(x["run_id"] == run_id for x in listed)


def test_async_shrink_commit_rejects_dirty_tail_with_block_index(client):
    initial = client.get("/v1/capacity").json()["capacity"]
    target = initial - 2
    for i in range(target, initial):
        client.post(f"/v1/blocks/{i}/discard")

    run = client.post("/v1/shrink/start", json={"capacity": target}).json()
    assert _wait_terminal(client, run["run_id"])["state"] == "done"

    # dirty the tail after verification but before the authoritative commit check
    client.put(f"/v1/blocks/{target + 1}", content=b"M" * BLOCK_SIZE)

    r = client.post(f"/v1/shrink/runs/{run['run_id']}/commit")
    assert r.status_code == 409
    body = r.json()
    assert body["error"] == "ShrinkRejected"
    assert body["block_index"] == target + 1
    assert client.get("/v1/capacity").json()["capacity"] == initial


def test_shrink_retry_after_failure(client):
    initial = client.get("/v1/capacity").json()["capacity"]
    target = initial - 2
    run = client.post("/v1/shrink/start", json={"capacity": target}).json()
    failed = _wait_terminal(client, run["run_id"])
    assert failed["state"] == "failed"
    assert failed["bad_block"] is not None

    for i in range(target, initial):
        client.post(f"/v1/blocks/{i}/discard")
    r = client.post(f"/v1/shrink/runs/{run['run_id']}/retry")
    assert r.status_code == 200
    assert r.json()["state"] == "running"
    assert _wait_terminal(client, run["run_id"])["state"] == "done"

    r = client.post(f"/v1/shrink/runs/{run['run_id']}/commit")
    assert r.status_code == 200
    assert client.get("/v1/capacity").json()["capacity"] == target


def test_commit_unknown_run_404(client):
    r = client.post("/v1/shrink/runs/99999/commit")
    assert r.status_code == 404
    assert r.json()["error"] == "NotFound"
    r = client.post("/v1/shrink/runs/99999/retry")
    assert r.status_code == 404


def test_commit_is_serialized_behind_running_verification(client):
    import threading

    initial = client.get("/v1/capacity").json()["capacity"]
    target = initial - 16
    for i in range(target, initial):
        client.post(f"/v1/blocks/{i}/discard")
    # park the verification worker inside its first scan batch
    entered = threading.Event()
    release = threading.Event()

    def hook(run_id, cursor, token):
        if cursor >= target + 1:
            entered.set()
            release.wait(timeout=30)

    main.store._shrink_scan_hook = hook
    outcome: dict = {}
    try:
        run = client.post("/v1/shrink/start", json={"capacity": target}).json()
        assert entered.wait(timeout=30)

        # The commit queues behind the worker that owns the store lock; it can
        # never observe or change the capacity while verification is in flight.
        def do_commit():
            outcome["resp"] = client.post(
                f"/v1/shrink/runs/{run['run_id']}/commit"
            )

        t = threading.Thread(target=do_commit)
        t.start()
        t.join(timeout=2)
        assert t.is_alive(), "commit must block while verification holds the lock"

        release.set()
        t.join(timeout=30)
        assert not t.is_alive()
    finally:
        main.store._shrink_scan_hook = None
        release.set()

    # the queued commit runs only after verification reaches a terminal state
    assert outcome["resp"].status_code == 200
    assert client.get("/v1/capacity").json()["capacity"] == target


def test_stats_expose_committed_capacity_and_removed_blocks(client):
    initial = client.get("/v1/capacity").json()["capacity"]
    target = initial - 4
    for i in range(target, initial):
        client.post(f"/v1/blocks/{i}/discard")
    client.post("/v1/capacity", json={"capacity": target})

    stats = client.get("/v1/stats").json()
    assert stats["capacity"] == target
    assert stats["block_count"] == target
    assert stats["template_block_count"] == initial
    assert stats["removed_blocks"] == 4
    assert stats["blocks"]["discarded"] >= 4


def test_capacity_persists_across_restart(paths):
    _, template, data_dir = paths
    import os

    from app.storage import DiskStore

    s = DiskStore(data_dir=data_dir, template_path=template)
    initial = s.capacity
    target = initial - 3
    for i in range(target, initial):
        s.discard_block(i)
    s.resize(target)
    s.close()

    # new API process against the same data directory
    s2 = DiskStore(data_dir=data_dir, template_path=template)
    try:
        assert s2.capacity == target
        assert s2.capacity_info()["capacity"] == target
        s2.resize(initial + 2)
        # re-grown removed range still reads zero
        for i in range(target, initial):
            assert s2.read_block(i) == ZERO_BLOCK
    finally:
        s2.close()


def test_openapi_includes_capacity_paths(client):
    paths = client.get("/openapi.json").json()["paths"]
    assert "/v1/capacity" in paths
    assert "/v1/capacity/resize" in paths
    assert "/v1/shrink/start" in paths
    assert "/v1/shrink/runs/{run_id}/commit" in paths
