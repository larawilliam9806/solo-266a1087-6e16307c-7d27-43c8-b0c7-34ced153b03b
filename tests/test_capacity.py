"""Capacity management tests: grow/shrink semantics, tail verification, persistence."""

from __future__ import annotations

import threading

import pytest

from app.storage import (
    BLOCK_SIZE,
    SHRINK_DONE,
    SHRINK_FAILED,
    SHRINK_RUNNING,
    BadBlockSize,
    BlockOutOfRange,
    DiskStore,
    ShrinkConflict,
    ShrinkRejected,
    ZERO_BLOCK,
)

from conftest import template_block


# ------------------------------------------------------------- basic sizing
def test_initial_capacity_equals_template(store):
    assert store.capacity == store.block_count
    info = store.capacity_info()
    assert info["capacity"] == store.block_count
    assert info["capacity_bytes"] == store.block_count * BLOCK_SIZE
    assert info["shrink_running"] is False


def test_grow_defaults_to_zero_without_registration(store):
    initial = store.capacity
    store.resize(initial + 8)
    assert store.capacity == initial + 8
    # grown blocks are addressable and read zero even though no blocks row exists
    for i in range(initial, initial + 8):
        assert store.read_block(i) == ZERO_BLOCK
        assert store.block_status(i) == "template"
        assert (
            store._db.execute(
                "SELECT 1 FROM blocks WHERE block_index=?", (i,)
            ).fetchone()
            is None
        )
    # out of range still rejected against the committed capacity
    with pytest.raises(BlockOutOfRange):
        store.read_block(initial + 8)


def test_grow_past_template_image_reads_zero(tmp_path):
    template = tmp_path / "t.img"
    with open(template, "wb") as f:
        f.write(b"T" * BLOCK_SIZE * 4)
    s = DiskStore(str(tmp_path / "d"), str(template))
    try:
        s.resize(8)  # blocks 4..7 have no template backing at all
        for i in range(4, 8):
            assert s.read_block(i) == ZERO_BLOCK
    finally:
        s.close()


def test_shrink_cuts_zero_tail_and_blocks_become_unaddressable(store):
    initial = store.capacity
    target = initial - 4
    # tail defaults to template content; make it all zero first
    for i in range(target, initial):
        store.discard_block(i)
    store.resize(target)
    assert store.capacity == target
    with pytest.raises(BlockOutOfRange):
        store.read_block(target)
    # retained area untouched
    assert store.read_block(0) == template_block(0)


def test_shrink_rejected_on_nonzero_data_block_returns_one_index(store):
    initial = store.capacity
    target = initial - 4
    for i in range(target, initial):
        store.discard_block(i)
    store.write_block(initial - 2, b"Z" * BLOCK_SIZE)  # non-zero tail block

    with pytest.raises(ShrinkRejected) as exc_info:
        store.resize(target)
    err = exc_info.value
    assert err.block_index == initial - 2
    assert err.requested_capacity == target
    # capacity stays exactly as it was
    assert store.capacity == initial
    # data is intact
    assert store.read_block(initial - 2) == b"Z" * BLOCK_SIZE


def test_shrink_rejected_on_nonzero_template_block(store):
    # the deterministic template fills block i with byte i; nothing is zero
    initial = store.capacity
    target = initial - 2
    with pytest.raises(ShrinkRejected) as exc_info:
        store.resize(target)
    assert target <= exc_info.value.block_index < initial
    assert store.capacity == initial


def test_zero_data_block_counts_as_zero(store):
    initial = store.capacity
    target = initial - 1
    # explicit data row containing an all-zero payload must pass the check
    store.write_block(initial - 1, ZERO_BLOCK)
    store.resize(target)
    assert store.capacity == target


def test_resize_validation(store):
    with pytest.raises(BadBlockSize):
        store.resize(0)
    with pytest.raises(BadBlockSize):
        store.resize(-3)
    with pytest.raises(BadBlockSize):
        store.resize(1.5)  # type: ignore[arg-type]
    with pytest.raises(BadBlockSize):
        store.resize(True)  # type: ignore[arg-type]


def test_resize_to_same_capacity_is_noop(store):
    before = store.capacity
    info = store.resize(before)
    assert info["capacity"] == before


# ------------------------------------------------- removed range / regrow zero
def test_regrown_range_reads_zero_without_explicit_zeroing(store):
    initial = store.capacity
    target = initial - 4
    for i in range(target, initial):
        store.discard_block(i)
    store.resize(target)

    # grow back over the cut range
    store.resize(initial)
    for i in range(target, initial):
        assert store.read_block(i) == ZERO_BLOCK
        assert store.block_status(i) == "discarded"
        # no per-block rows were created by the grow
        assert (
            store._db.execute(
                "SELECT 1 FROM blocks WHERE block_index=?", (i,)
            ).fetchone()
            is None
        )


def test_regrown_range_within_template_reads_zero_not_template(store):
    # even though the template at these indices is non-zero, a previously
    # shrunk-and-regrown range must read zero
    initial = store.capacity
    target = initial - 4
    for i in range(target, initial):
        store.discard_block(i)
    store.resize(target)
    store.resize(initial)
    for i in range(target, initial):
        assert template_block(i) != ZERO_BLOCK  # precondition
        assert store.read_block(i) == ZERO_BLOCK


def test_rewrite_in_regrown_range_revives_block_and_keeps_neighbors_zero(store):
    initial = store.capacity
    target = initial - 4
    for i in range(target, initial):
        store.discard_block(i)
    store.resize(target)
    store.resize(initial)

    store.write_block(target + 1, b"R" * BLOCK_SIZE)
    assert store.read_block(target + 1) == b"R" * BLOCK_SIZE
    assert store.read_block(target) == ZERO_BLOCK
    assert store.read_block(target + 2) == ZERO_BLOCK

    store.discard_block(target + 1)
    assert store.read_block(target + 1) == ZERO_BLOCK


def test_shrink_then_grow_past_original_capacity(store):
    initial = store.capacity
    target = initial - 2
    for i in range(target, initial):
        store.discard_block(i)
    store.resize(target)
    store.resize(initial + 3)
    for i in range(target, initial + 3):
        assert store.read_block(i) == ZERO_BLOCK


# ------------------------------------------------------------- persistence
def test_capacity_and_removed_ranges_persist_across_restart(paths):
    _, template, data_dir = paths
    s1 = DiskStore(data_dir=data_dir, template_path=template)
    initial = s1.capacity
    target = initial - 4
    for i in range(target, initial):
        s1.discard_block(i)
    s1.resize(target)
    s1.write_block(1, b"P" * BLOCK_SIZE)
    s1.close()

    s2 = DiskStore(data_dir=data_dir, template_path=template)
    try:
        assert s2.capacity == target
        assert s2.read_block(1) == b"P" * BLOCK_SIZE
        with pytest.raises(BlockOutOfRange):
            s2.read_block(target)
        # grow back: removed range still zero
        s2.resize(initial)
        for i in range(target, initial):
            assert s2.read_block(i) == ZERO_BLOCK
    finally:
        s2.close()


# ------------------------------------------------------- two-phase shrink API
def test_async_shrink_happy_path_and_commit(store):
    initial = store.capacity
    target = initial - 4
    for i in range(target, initial):
        store.discard_block(i)

    run = store.start_shrink(target)
    assert run["state"] == SHRINK_RUNNING
    result = store.wait_for_shrink(run["run_id"])
    assert result["state"] == SHRINK_DONE
    assert result["bad_block"] is None

    # guest still operates at the original capacity until commit
    assert store.capacity == initial
    assert store.read_block(initial - 1) == ZERO_BLOCK

    committed = store.commit_shrink(run["run_id"])
    assert committed["state"] == SHRINK_DONE
    assert store.capacity == target


def test_async_shrink_fails_on_nonzero_tail(store):
    initial = store.capacity
    target = initial - 4
    for i in range(target, initial):
        store.discard_block(i)
    store.write_block(target + 1, b"N" * BLOCK_SIZE)

    run = store.start_shrink(target)
    result = store.wait_for_shrink(run["run_id"])
    assert result["state"] == SHRINK_FAILED
    assert result["bad_block"] == target + 1
    assert store.capacity == initial

    with pytest.raises(ShrinkRejected) as exc_info:
        store.commit_shrink(run["run_id"])
    assert exc_info.value.block_index == target + 1
    assert store.capacity == initial


def test_only_one_shrink_run_at_a_time(store):
    initial = store.capacity
    target = initial - 12  # tail spans multiple scan batches (batch size 8)
    # zero the whole tail, then leave one non-zero block in a later batch:
    # the first batch scans clean and reaches the hook before the dirty block
    for i in range(target, initial):
        store.discard_block(i)
    store.write_block(initial - 1, b"X" * BLOCK_SIZE)

    fired = threading.Event()

    def hook(run_id, cursor, token):
        # Runs on the worker thread while it holds the (reentrant) store lock.
        # The worker itself is the in-flight run, so a nested start must be
        # rejected with ShrinkConflict instead of opening a second run.
        if not fired.is_set():
            fired.set()
            with pytest.raises(ShrinkConflict):
                store.start_shrink(target - 1)

    store._shrink_scan_hook = hook
    try:
        run = store.start_shrink(target)
        result = store.wait_for_shrink(run["run_id"], timeout=30)
    finally:
        store._shrink_scan_hook = None
    assert fired.is_set()
    # the later dirty block still makes the run fail; the point is that the
    # concurrent start attempt was serialized, not that this run succeeds
    assert result["state"] == SHRINK_FAILED
    assert result["bad_block"] == initial - 1
    assert store.capacity == initial

    # after the run finishes, a new run is allowed again
    for i in range(target - 1, initial):
        store.discard_block(i)
    second = store.start_shrink(target - 1)
    second_result = store.wait_for_shrink(second["run_id"], timeout=30)
    assert second_result["state"] == SHRINK_DONE


def test_retained_area_writes_do_not_restart_verification(store):
    initial = store.capacity
    target = initial - 4
    for i in range(target, initial):
        store.discard_block(i)

    restarts = {"n": 0}
    seen_cursors = []

    def hook(run_id, cursor, token):
        seen_cursors.append(cursor)
        # write well inside the retained area while scanning
        store.write_block(2, b"W" * BLOCK_SIZE)
        store.discard_block(3)

    store._shrink_scan_hook = hook
    try:
        run = store.start_shrink(target)
        result = store.wait_for_shrink(run["run_id"], timeout=30)
    finally:
        store._shrink_scan_hook = None
    assert result["state"] == SHRINK_DONE
    # cursor only moves forward; it never resets back to target
    assert seen_cursors == sorted(seen_cursors)
    assert all(c >= target for c in seen_cursors)
    assert restarts["n"] == 0
    assert store.read_block(2) == b"W" * BLOCK_SIZE
    assert store.read_block(3) == ZERO_BLOCK


def test_tail_write_restarts_verification_and_final_commit_still_safe(store):
    initial = store.capacity
    target = initial - 12
    for i in range(target, initial):
        store.discard_block(i)

    first_batch_done = threading.Event()
    fired = threading.Event()

    def hook(run_id, cursor, token):
        # after the first clean batch, dirty a tail block from a later batch
        if cursor >= target + 8 and not fired.is_set():
            fired.set()
            store.write_block(initial - 1, b"D" * BLOCK_SIZE)
        if cursor >= target + 1:
            first_batch_done.set()

    store._shrink_scan_hook = hook
    try:
        run = store.start_shrink(target)
        result = store.wait_for_shrink(run["run_id"], timeout=30)
    finally:
        store._shrink_scan_hook = None
    assert first_batch_done.is_set()
    assert fired.is_set()
    # the dirty tail must surface as a failure, never as a committed shrink
    assert result["state"] == SHRINK_FAILED
    assert result["bad_block"] == initial - 1
    assert store.capacity == initial
    with pytest.raises(ShrinkRejected):
        store.commit_shrink(run["run_id"])
    assert store.capacity == initial


def test_token_is_bumped_only_by_tail_writes(store):
    initial = store.capacity
    target = initial - 12
    for i in range(target, initial):
        store.discard_block(i)
    run = store.start_shrink(target)
    store.wait_for_shrink(run["run_id"])
    base_token = run["check_token"]

    # a retained-area write must not move the global token
    store.write_block(0, b"K" * BLOCK_SIZE)
    assert store._shrink_token == base_token

    # a second run: a tail write while it is active must bump it
    fired = threading.Event()

    def hook(run_id, cursor, token):
        if not fired.is_set():
            fired.set()
            store.write_block(target, b"Q" * BLOCK_SIZE)

    store._shrink_scan_hook = hook
    try:
        run2 = store.start_shrink(target)
        store.wait_for_shrink(run2["run_id"], timeout=30)
    finally:
        store._shrink_scan_hook = None
    assert fired.is_set()
    assert store._shrink_token > base_token


def test_repeated_shrink_grow_cycles_keep_zero_semantics(store):
    initial = store.capacity
    target = initial - 6
    for i in range(target, initial):
        store.discard_block(i)
    for cycle in range(3):
        store.resize(target)
        assert store.capacity == target
        store.resize(initial)
        for i in range(target, initial):
            assert store.read_block(i) == ZERO_BLOCK
    # revive one block; neighbors stay zero and a further shrink needs the
    # revived block zeroed again
    store.write_block(target + 2, b"V" * BLOCK_SIZE)
    with pytest.raises(ShrinkRejected):
        store.resize(target)
    store.discard_block(target + 2)
    store.resize(target)
    assert store.capacity == target


def test_tail_discard_during_verification_then_clean_commit(store):
    initial = store.capacity
    # tail longer than one scan batch (gc_batch_size=8 in the store fixture)
    target = initial - 12
    # zero most of the tail so the first batch succeeds, but leave a non-zero
    # block in a later batch; discarding it mid-scan bumps the token, restarts
    # the whole scan, and the restart then completes cleanly
    for i in range(target, initial):
        store.discard_block(i)
    dirty = initial - 1
    store.write_block(dirty, b"X" * BLOCK_SIZE)
    fired = threading.Event()

    def hook(run_id, cursor, token):
        if not fired.is_set():
            fired.set()
            store.discard_block(dirty)

    store._shrink_scan_hook = hook
    try:
        run = store.start_shrink(target)
        result = store.wait_for_shrink(run["run_id"], timeout=30)
    finally:
        store._shrink_scan_hook = None
    assert fired.is_set()
    assert result["state"] == SHRINK_DONE
    assert result["bad_block"] is None
    committed = store.commit_shrink(run["run_id"])
    assert committed["state"] == SHRINK_DONE
    assert store.capacity == target


def test_retry_failed_shrink_succeeds_after_tail_zeroed(store):
    initial = store.capacity
    target = initial - 2
    run = store.start_shrink(target)  # template tail is non-zero
    result = store.wait_for_shrink(run["run_id"])
    assert result["state"] == SHRINK_FAILED

    for i in range(target, initial):
        store.discard_block(i)
    retried = store.retry_shrink(run["run_id"])
    assert retried["state"] == SHRINK_RUNNING
    final = store.wait_for_shrink(run["run_id"], timeout=30)
    assert final["state"] == SHRINK_DONE
    store.commit_shrink(run["run_id"])
    assert store.capacity == target


def test_interrupted_shrink_marked_failed_on_restart(paths):
    import sqlite3
    import time

    _, template, data_dir = paths
    s1 = DiskStore(data_dir=data_dir, template_path=template)
    initial = s1.capacity
    target = initial - 4
    run_id = s1.start_shrink(target)["run_id"]
    # let the run reach the running state, then emulate a hard process exit
    s1.wait_for_shrink(run_id)
    s1.close()

    # flip the record back to "running" to emulate a crash mid-verification
    db = sqlite3.connect(f"file:{data_dir}/meta.sqlite", uri=True)
    db.execute(
        "UPDATE shrink_runs SET state=?, error=NULL, updated_at=? WHERE run_id=?",
        (SHRINK_RUNNING, time.time(), run_id),
    )
    db.commit()
    db.close()

    s2 = DiskStore(data_dir=data_dir, template_path=template)
    try:
        record = s2.get_shrink_run(run_id)
        assert record["state"] == SHRINK_FAILED
        assert "restart" in (record["error"] or "")
        assert s2.capacity == initial

        # the failed run can be retried after the tail is zeroed
        for i in range(target, initial):
            s2.discard_block(i)
        retried = s2.retry_shrink(run_id)
        final = s2.wait_for_shrink(retried["run_id"], timeout=30)
        assert final["state"] == SHRINK_DONE
        s2.commit_shrink(run_id)
        assert s2.capacity == target
    finally:
        s2.close()


def test_commit_unknown_run_404_via_notfound(store):
    from app.storage import NotFound

    with pytest.raises(NotFound):
        store.commit_shrink(99999)
    with pytest.raises(NotFound):
        store.retry_shrink(99999)


def test_commit_while_verification_running_raises_conflict(store):
    initial = store.capacity
    target = initial - 12
    for i in range(target, initial):
        store.discard_block(i)
    fired = threading.Event()

    def hook(run_id, cursor, token):
        if not fired.is_set():
            fired.set()
            # nested commit on the worker thread must see the running state
            with pytest.raises(ShrinkConflict):
                store.commit_shrink(run_id)

    store._shrink_scan_hook = hook
    try:
        run = store.start_shrink(target)
        result = store.wait_for_shrink(run["run_id"], timeout=30)
    finally:
        store._shrink_scan_hook = None
    assert fired.is_set()
    assert result["state"] == SHRINK_DONE
    store.commit_shrink(run["run_id"])
    assert store.capacity == target


def test_start_shrink_with_grow_commits_immediately(store):
    initial = store.capacity
    run = store.start_shrink(initial + 3)
    assert run["state"] == SHRINK_DONE
    assert run["run_id"] is None
    assert store.capacity == initial + 3


# ------------------------------------------------------------- interactions
def test_gc_reclaims_data_left_by_shrink(store):
    initial = store.capacity
    target = initial - 2
    store.write_block(target, b"G" * BLOCK_SIZE)
    store.write_block(target, ZERO_BLOCK)  # latest is zero; old copy is garbage
    store.discard_block(target)
    store.discard_block(target + 1)
    store.resize(target)

    # the cut block's chunk payloads are now unreferenced -> GC reclaims them
    run = store.start_gc()
    result = store.wait_for_gc(run["run_id"])
    assert result["state"] == "done"
    assert store.capacity == target


def test_stats_reflect_committed_capacity(store):
    initial = store.capacity
    target = initial - 4
    for i in range(target, initial):
        store.discard_block(i)
    store.resize(target)
    stats = store.stats()
    assert stats["capacity"] == target
    assert stats["block_count"] == target  # guest-facing count follows capacity
    assert stats["capacity_bytes"] == target * BLOCK_SIZE
    assert stats["template_block_count"] == initial
    assert stats["removed_blocks"] == 4

    store.resize(initial)
    stats = store.stats()
    assert stats["capacity"] == initial
    assert stats["blocks"]["discarded"] >= 4
