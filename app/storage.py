"""Differential disk storage engine.

Layout under ``data_dir``::

    meta.sqlite          # block map, chunk index, GC run records (WAL mode)
    chunks/chunk-<g>.bin # append-only differential data chunks (immutable once sealed)

Block semantics (4 KiB addressing, template is read-only):

* TEMPLATE  -- never written nor discarded: reads come from the template image
* DATA      -- differential data lives in a chunk (gen, offset, length)
* DISCARDED -- guest executed TRIM/discard: reads return zero until rewritten;
               the state survives process restarts

Reclamation is a mark-sweep style compaction.  When a GC run starts the
currently active chunk is sealed and a new generation becomes the write
target.  Live references still pointing at sealed generations are relocated
into the active generation in small batches (conditional UPDATE, so blocks
rewritten or discarded concurrently are never corrupted).  Once a sealed
chunk has zero references its file is deleted, releasing disk space.
Crashes mid-run only leave sealed chunks behind; retrying the run finishes
the relocation and deletes the files.  Confirmed writes/discards are never
rolled back.
"""

from __future__ import annotations

import os
import sqlite3
import threading
import time
from typing import Optional

BLOCK_SIZE = 4096
ZERO_BLOCK = b"\x00" * BLOCK_SIZE

# block states
STATE_TEMPLATE = 0
STATE_DATA = 1
STATE_DISCARDED = 2

STATE_NAMES = {
    STATE_TEMPLATE: "template",
    STATE_DATA: "data",
    STATE_DISCARDED: "discarded",
}

# chunk lifecycle
CHUNK_ACTIVE = "active"
CHUNK_SEALED = "sealed"
CHUNK_DELETED = "deleted"

# gc run lifecycle
GC_RUNNING = "running"
GC_DONE = "done"
GC_FAILED = "failed"

# shrink (capacity reduction) run lifecycle
SHRINK_RUNNING = "running"
SHRINK_DONE = "done"
SHRINK_FAILED = "failed"


class DiskError(Exception):
    """Base class for storage errors."""


class BlockOutOfRange(DiskError):
    pass


class NotFound(DiskError):
    pass


class BadBlockSize(DiskError):
    pass


class GCConflict(DiskError):
    """A GC run is already in progress."""


class ShrinkConflict(DiskError):
    """A shrink verification run is already in progress."""


class ShrinkRejected(DiskError):
    """Shrink refused: a block the guest would still read is non-zero.

    Carries one offending block index (the first one found); the committed
    capacity is left untouched.
    """

    def __init__(self, block_index: int, requested_capacity: int):
        super().__init__(
            f"shrink to {requested_capacity} blocks rejected: block "
            f"{block_index} in the tail is non-zero"
        )
        self.block_index = block_index
        self.requested_capacity = requested_capacity


class DiskStore:
    """Single-machine differential disk backed by local files and SQLite."""

    def __init__(
        self,
        data_dir: str,
        template_path: str,
        gc_batch_size: int = 256,
    ) -> None:
        self.data_dir = os.path.abspath(data_dir)
        self.template_path = os.path.abspath(template_path)
        self.chunks_dir = os.path.join(self.data_dir, "chunks")
        self.db_path = os.path.join(self.data_dir, "meta.sqlite")
        self.gc_batch_size = max(1, int(gc_batch_size))

        self._lock = threading.RLock()
        self._fds: dict[int, object] = {}
        self._template_fd = None
        self._gc_thread: Optional[threading.Thread] = None
        self._shrink_thread: Optional[threading.Thread] = None
        self._closed = False
        self._gc_generation = 0  # bumped whenever a worker finishes
        # Monotonic token invalidating in-flight shrink tail verification.
        # Bumped whenever a write/discard lands inside a block range that a
        # running verification still has to (re)check; writes strictly inside
        # the retained area never bump it, so those never restart a check.
        self._shrink_token = 0
        # Test/observability hooks (production code leaves them as None).
        # _gc_relocate_hook is invoked once per relocated block under the
        # store lock, inside the relocation transaction.
        self._gc_relocate_hook = None
        # Invoked once per tail batch after the batch was scanned, under the
        # store lock, with (run_id, cursor, token_at_batch_start).
        self._shrink_scan_hook = None

        os.makedirs(self.chunks_dir, exist_ok=True)
        self._db = sqlite3.connect(
            self.db_path, check_same_thread=False, isolation_level=None
        )
        self._db.row_factory = sqlite3.Row
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA synchronous=FULL")
        self._db.execute("PRAGMA busy_timeout=30000")
        self._init_schema()
        self._open_or_init()

    # ------------------------------------------------------------------ setup
    def _init_schema(self) -> None:
        self._db.executescript(
            """
            CREATE TABLE IF NOT EXISTS meta (
                key   TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS blocks (
                block_index INTEGER PRIMARY KEY,
                state       INTEGER NOT NULL,
                gen         INTEGER,
                offset      INTEGER,
                length      INTEGER
            );
            CREATE TABLE IF NOT EXISTS chunks (
                gen   INTEGER PRIMARY KEY,
                path  TEXT NOT NULL,
                size  INTEGER NOT NULL DEFAULT 0,
                state TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS gc_runs (
                run_id          INTEGER PRIMARY KEY AUTOINCREMENT,
                state           TEXT NOT NULL,
                old_gens        TEXT NOT NULL,
                bytes_reclaimed INTEGER NOT NULL DEFAULT 0,
                bytes_copied    INTEGER NOT NULL DEFAULT 0,
                error           TEXT,
                created_at      REAL NOT NULL,
                updated_at      REAL NOT NULL
            );
            -- Ranges cut away by committed shrinks.  Blocks whose index falls
            -- in any of these ranges read as discarded (zero).  If the disk is
            -- grown again the ranges stay until the blocks are covered by a
            -- later commit, so re-expanded ranges keep reading zero without
            -- any per-block zeroing or bookkeeping.
            CREATE TABLE IF NOT EXISTS removed_ranges (
                range_id    INTEGER PRIMARY KEY AUTOINCREMENT,
                start_index INTEGER NOT NULL,
                end_index   INTEGER NOT NULL
            );
            -- Two-phase shrink runs: background tail verification followed by
            -- an explicit commit that re-checks the whole tail authoritatively.
            CREATE TABLE IF NOT EXISTS shrink_runs (
                run_id      INTEGER PRIMARY KEY AUTOINCREMENT,
                state       TEXT NOT NULL,
                target_capacity INTEGER NOT NULL,
                cursor      INTEGER NOT NULL DEFAULT 0,
                bad_block   INTEGER,
                check_token INTEGER NOT NULL DEFAULT 0,
                error       TEXT,
                created_at  REAL NOT NULL,
                updated_at  REAL NOT NULL
            );
            """
        )

    def _meta_get(self, key: str, default: Optional[str] = None) -> Optional[str]:
        row = self._db.execute(
            "SELECT value FROM meta WHERE key=?", (key,)
        ).fetchone()
        return row["value"] if row else default

    def _meta_set(self, key: str, value) -> None:
        self._db.execute(
            "INSERT INTO meta(key,value) VALUES(?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, str(value)),
        )

    def _chunk_path(self, gen: int) -> str:
        return os.path.join(self.chunks_dir, f"chunk-{gen}.bin")

    def _open_chunk_fd(self, gen: int):
        fd = open(self._chunk_path(gen), "r+b")
        self._fds[gen] = fd
        return fd

    def _fd(self, gen: int):
        fd = self._fds.get(gen)
        if fd is None:
            fd = self._open_chunk_fd(gen)
        return fd

    @staticmethod
    def _fsync_dir(path: str) -> None:
        try:
            dfd = os.open(path, os.O_RDONLY)
            try:
                os.fsync(dfd)
            finally:
                os.close(dfd)
        except OSError:
            pass

    def _open_or_init(self) -> None:
        """Initialize a fresh store or recover an existing one."""
        if not os.path.exists(self.template_path):
            raise DiskError(f"template image not found: {self.template_path}")
        template_size = os.path.getsize(self.template_path)
        block_count = (template_size + BLOCK_SIZE - 1) // BLOCK_SIZE

        with self._lock:
            stored_count = self._meta_get("block_count")
            if stored_count is None:
                # fresh store
                self._db.execute("BEGIN IMMEDIATE")
                try:
                    self._meta_set("template_path", self.template_path)
                    self._meta_set("template_size", template_size)
                    self._meta_set("block_count", block_count)
                    # Committed guest-visible capacity starts at the template
                    # size and is later adjusted through the resize API.
                    self._meta_set("capacity", block_count)
                    self._meta_set("active_gen", 1)
                    self._create_chunk(1)
                    self._db.execute("COMMIT")
                except Exception:
                    self._db.execute("ROLLBACK")
                    raise
                self._fsync_dir(self.chunks_dir)
            else:
                if int(stored_count) != block_count:
                    raise DiskError(
                        "template image changed size since store was initialized "
                        f"(stored={stored_count} blocks, now={block_count})"
                    )
                self._recover()
                # Stores created before capacity management existed: the
                # committed capacity defaults to the template block count.
                if self._meta_get("capacity") is None:
                    self._meta_set("capacity", block_count)

            self._template_fd = open(self.template_path, "rb")
            self._gc_generation += 1

    def _create_chunk(self, gen: int) -> None:
        """Create an empty active chunk (caller holds transaction/lock)."""
        path = self._chunk_path(gen)
        if not os.path.exists(path):
            with open(path, "wb"):
                pass
        self._db.execute(
            "INSERT INTO chunks(gen,path,size,state) VALUES(?,?,0,?) "
            "ON CONFLICT(gen) DO NOTHING",
            (gen, path, CHUNK_ACTIVE),
        )
        self._open_chunk_fd(gen)

    def _recover(self) -> None:
        """Crash recovery: reconcile chunk files, rows and GC runs."""
        # 1. interrupted GC/shrink runs become failed/retryable
        self._db.execute(
            "UPDATE gc_runs SET state=?, error=?, updated_at=? "
            "WHERE state=?",
            (GC_FAILED, "interrupted by restart", time.time(), GC_RUNNING),
        )
        self._db.execute(
            "UPDATE shrink_runs SET state=?, error=?, updated_at=? "
            "WHERE state=?",
            (SHRINK_FAILED, "interrupted by restart", time.time(), SHRINK_RUNNING),
        )
        # resume the monotonic verification token above any persisted value
        max_token = self._db.execute(
            "SELECT COALESCE(MAX(check_token),0) AS m FROM shrink_runs"
        ).fetchone()["m"]
        self._shrink_token = int(max_token)

        # 2. reconcile chunk rows against files
        for row in self._db.execute("SELECT gen, path, size, state FROM chunks"):
            gen, path, size, state = row["gen"], row["path"], row["size"], row["state"]
            if state == CHUNK_DELETED:
                continue
            if not os.path.exists(path):
                refs = self._db.execute(
                    "SELECT COUNT(*) AS c FROM blocks WHERE state=? AND gen=?",
                    (STATE_DATA, gen),
                ).fetchone()["c"]
                if refs:
                    raise DiskError(
                        f"chunk {gen} missing but {refs} blocks still reference it"
                    )
                # deletion committed before the chunk-state update
                self._db.execute(
                    "UPDATE chunks SET state=? WHERE gen=?", (CHUNK_DELETED, gen)
                )
                continue
            # drop un-fsynced tail garbage (appended but never committed)
            actual = os.path.getsize(path)
            if actual > size:
                with open(path, "r+b") as f:
                    f.truncate(size)
            if state == CHUNK_ACTIVE:
                self._open_chunk_fd(gen)
            elif state == CHUNK_SEALED:
                # kept closed until needed
                pass

        # 3. active generation must be usable
        active_gen = int(self._meta_get("active_gen"))
        active_state = self._db.execute(
            "SELECT state FROM chunks WHERE gen=?", (active_gen,)
        ).fetchone()
        if active_state is None or active_state["state"] != CHUNK_ACTIVE:
            raise DiskError(f"active generation {active_gen} is not usable")
        self._fd(active_gen)

        # 4. remove orphan .bin files in the dedicated chunks directory
        known = {
            row["path"]
            for row in self._db.execute("SELECT path FROM chunks")
        }
        for name in os.listdir(self.chunks_dir):
            full = os.path.join(self.chunks_dir, name)
            if name.endswith(".bin") and os.path.isfile(full) and full not in known:
                try:
                    os.remove(full)
                except OSError:
                    pass

    # ------------------------------------------------------------- validation
    @property
    def block_count(self) -> int:
        """Template size in blocks (fixed for the lifetime of the store)."""
        return int(self._meta_get("block_count"))

    @property
    def capacity(self) -> int:
        """Committed guest-visible capacity, in 4 KiB blocks."""
        return int(self._meta_get("capacity"))

    @property
    def capacity_bytes(self) -> int:
        return self.capacity * BLOCK_SIZE

    @property
    def template_size(self) -> int:
        return int(self._meta_get("template_size"))

    @property
    def active_gen(self) -> int:
        return int(self._meta_get("active_gen"))

    def _validate_index(self, index: int) -> None:
        if not isinstance(index, int) or isinstance(index, bool):
            raise BlockOutOfRange("block index must be an integer")
        if index < 0 or index >= self.capacity:
            raise BlockOutOfRange(
                f"block index {index} out of range [0, {self.capacity})"
            )

    def _is_removed(self, index: int) -> bool:
        """True if the block belongs to a range cut away by a committed shrink."""
        row = self._db.execute(
            "SELECT 1 FROM removed_ranges "
            "WHERE start_index <= ? AND ? < end_index LIMIT 1",
            (index, index),
        ).fetchone()
        return row is not None

    def _bump_shrink_token_locked(self, index: int) -> None:
        """Invalidate tail verification if ``index`` touches any pending tail.

        Called under the store lock from write/discard paths.  Writes whose
        index is below every pending target capacity stay strictly inside the
        retained area and never bump the token, so an in-flight verification
        does not have to restart for them.
        """
        row = self._db.execute(
            "SELECT MIN(target_capacity) AS m FROM shrink_runs WHERE state=?",
            (SHRINK_RUNNING,),
        ).fetchone()
        min_target = row["m"]
        if min_target is not None and index >= int(min_target):
            self._shrink_token += 1
            # persist onto every running run so the background worker observes
            # the invalidation on its next batch
            self._db.execute(
                "UPDATE shrink_runs SET check_token=?, updated_at=? WHERE state=?",
                (self._shrink_token, time.time(), SHRINK_RUNNING),
            )

    # ------------------------------------------------------------------- I/O
    def _append_active(self, gen: int, data: bytes) -> int:
        """Append data to a chunk, fsync, return the offset.

        The write hits disk *before* any metadata referencing it is committed,
        so a committed block reference can never dangle.
        """
        fd = self._fd(gen)
        offset = fd.seek(0, os.SEEK_END)
        fd.write(data)
        fd.flush()
        os.fsync(fd.fileno())
        return offset

    def _append_and_size(self, gen: int, data: bytes) -> tuple[int, int]:
        """Append data and return (offset, new total chunk size)."""
        fd = self._fd(gen)
        offset = fd.seek(0, os.SEEK_END)
        fd.write(data)
        fd.flush()
        os.fsync(fd.fileno())
        return offset, offset + len(data)

    def _excise_removed_locked(self, index: int) -> None:
        """Remove ``index`` from any covering cut-away range.

        Writing or discarding a block that previously belonged to a removed
        range gives it an explicit blocks-table state again; the range is
        split around the block so untouched neighbors keep reading zero.
        """
        row = self._db.execute(
            "SELECT range_id, start_index, end_index FROM removed_ranges "
            "WHERE start_index <= ? AND ? < end_index",
            (index, index),
        ).fetchone()
        if row is None:
            return
        range_id, start, end = row["range_id"], row["start_index"], row["end_index"]
        self._db.execute("DELETE FROM removed_ranges WHERE range_id=?", (range_id,))
        if start < index:
            self._db.execute(
                "INSERT INTO removed_ranges(start_index,end_index) VALUES(?,?)",
                (start, index),
            )
        if index + 1 < end:
            self._db.execute(
                "INSERT INTO removed_ranges(start_index,end_index) VALUES(?,?)",
                (index + 1, end),
            )

    def write_block(self, index: int, data) -> None:
        self._validate_index(index)
        if not isinstance(data, (bytes, bytearray)) or len(data) != BLOCK_SIZE:
            raise BadBlockSize(f"writes must be exactly {BLOCK_SIZE} bytes")
        data = bytes(data)
        with self._lock:
            self._bump_shrink_token_locked(index)
            self._excise_removed_locked(index)
            gen = self.active_gen
            offset, new_size = self._append_and_size(gen, data)
            self._db.execute("BEGIN IMMEDIATE")
            try:
                self._db.execute(
                    "INSERT INTO blocks(block_index,state,gen,offset,length) "
                    "VALUES(?,?,?,?,?) "
                    "ON CONFLICT(block_index) DO UPDATE SET "
                    "state=excluded.state, gen=excluded.gen, "
                    "offset=excluded.offset, length=excluded.length",
                    (index, STATE_DATA, gen, offset, BLOCK_SIZE),
                )
                self._db.execute(
                    "UPDATE chunks SET size=? WHERE gen=?",
                    (new_size, gen),
                )
                self._db.execute("COMMIT")
            except Exception:
                self._db.execute("ROLLBACK")
                raise

    def discard_block(self, index: int) -> None:
        self._validate_index(index)
        with self._lock:
            self._bump_shrink_token_locked(index)
            self._excise_removed_locked(index)
            self._db.execute("BEGIN IMMEDIATE")
            try:
                self._db.execute(
                    "INSERT INTO blocks(block_index,state,gen,offset,length) "
                    "VALUES(?,?,NULL,NULL,NULL) "
                    "ON CONFLICT(block_index) DO UPDATE SET "
                    "state=excluded.state, gen=NULL, offset=NULL, length=NULL",
                    (index, STATE_DISCARDED),
                )
                self._db.execute("COMMIT")
            except Exception:
                self._db.execute("ROLLBACK")
                raise

    def discard_blocks(self, indices) -> int:
        for index in indices:
            self.discard_block(index)
        return len(indices)

    def read_block(self, index: int) -> bytes:
        self._validate_index(index)
        with self._lock:
            # Blocks cut away by a committed shrink read zero even after the
            # disk has been grown back over them, until explicitly rewritten.
            if self._is_removed(index):
                return ZERO_BLOCK
            row = self._db.execute(
                "SELECT state,gen,offset,length FROM blocks WHERE block_index=?",
                (index,),
            ).fetchone()
            if row is None or row["state"] == STATE_TEMPLATE:
                return self._read_template(index)
            if row["state"] == STATE_DISCARDED:
                return ZERO_BLOCK
            gen, offset, length = row["gen"], row["offset"], row["length"]
            fd = self._fd(gen)
            fd.seek(offset)
            buf = fd.read(length)
            if len(buf) != length:
                raise DiskError(
                    f"short read from chunk {gen} offset {offset}: "
                    f"wanted {length}, got {len(buf)}"
                )
            return buf

    def _read_template(self, index: int) -> bytes:
        start = index * BLOCK_SIZE
        # Blocks beyond the template image (grown capacity) always read zero.
        if start >= self.template_size:
            return ZERO_BLOCK
        self._template_fd.seek(start)
        available = max(0, self.template_size - start)
        buf = self._template_fd.read(min(BLOCK_SIZE, available))
        if len(buf) < BLOCK_SIZE:
            buf = buf + b"\x00" * (BLOCK_SIZE - len(buf))
        return buf

    def block_status(self, index: int) -> str:
        self._validate_index(index)
        with self._lock:
            if self._is_removed(index):
                return STATE_NAMES[STATE_DISCARDED]
            row = self._db.execute(
                "SELECT state FROM blocks WHERE block_index=?", (index,)
            ).fetchone()
            if row is None:
                return STATE_NAMES[STATE_TEMPLATE]
            return STATE_NAMES[row["state"]]

    # --------------------------------------------------------------- stats
    def stats(self) -> dict:
        with self._lock:
            rows = self._db.execute(
                "SELECT state, COUNT(*) AS c FROM blocks GROUP BY state"
            ).fetchall()
            counts = {STATE_NAMES[STATE_TEMPLATE]: 0,
                      STATE_NAMES[STATE_DATA]: 0,
                      STATE_NAMES[STATE_DISCARDED]: 0}
            for row in rows:
                counts[STATE_NAMES[row["state"]]] = row["c"]
            # blocks with an explicit blocks-table row but outside the current
            # committed capacity are invisible to the guest
            outside = self._db.execute(
                "SELECT COUNT(*) AS c FROM blocks WHERE block_index >= ?",
                (self.capacity,),
            ).fetchone()["c"]
            tracked = (
                counts[STATE_NAMES[STATE_DATA]]
                + counts[STATE_NAMES[STATE_DISCARDED]]
                - outside
            )
            removed = self._db.execute(
                "SELECT COALESCE(SUM(end_index - start_index),0) AS s "
                "FROM removed_ranges"
            ).fetchone()["s"]
            removed = int(removed)
            # cut-away (and re-grown but not rewritten) blocks read zero and
            # present to the guest exactly like discarded blocks
            counts[STATE_NAMES[STATE_DISCARDED]] += removed
            # blocks inside the current capacity with no explicit row and not
            # part of a cut-away range resolve from the template (or zero, for
            # grown blocks past the template image)
            counts[STATE_NAMES[STATE_TEMPLATE]] = max(
                0, self.capacity - tracked - removed
            )
            chunk_rows = self._db.execute(
                "SELECT state, SUM(size) AS s FROM chunks "
                "WHERE state != ? GROUP BY state",
                (CHUNK_DELETED,),
            ).fetchall()
            chunk_bytes = {r["state"]: (r["s"] or 0) for r in chunk_rows}
            live = self._db.execute(
                "SELECT COALESCE(SUM(length),0) AS s FROM blocks WHERE state=?",
                (STATE_DATA,),
            ).fetchone()["s"]
            total_chunk_bytes = sum(chunk_bytes.values())
            return {
                "block_count": self.capacity,
                "capacity": self.capacity,
                "capacity_bytes": self.capacity_bytes,
                "template_block_count": self.block_count,
                "block_size": BLOCK_SIZE,
                "blocks": counts,
                "removed_blocks": int(removed),
                "active_gen": self.active_gen,
                "chunks": chunk_bytes,
                "differential_bytes": total_chunk_bytes,
                "live_bytes": live,
                "garbage_bytes": total_chunk_bytes - live,
            }

    def _garbage_bytes(self) -> int:
        with self._lock:
            total = self._db.execute(
                "SELECT COALESCE(SUM(size),0) AS s FROM chunks "
                "WHERE state != ?", (CHUNK_DELETED,)
            ).fetchone()["s"]
            live = self._db.execute(
                "SELECT COALESCE(SUM(length),0) AS s FROM blocks WHERE state=?",
                (STATE_DATA,),
            ).fetchone()["s"]
            return total - live

    # ------------------------------------------------------------- GC runs
    def list_gc_runs(self, limit: int = 20) -> list[dict]:
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM gc_runs ORDER BY run_id DESC LIMIT ?", (limit,)
            ).fetchall()
            return [self._run_dict(r) for r in rows]

    def get_gc_run(self, run_id: int) -> Optional[dict]:
        with self._lock:
            row = self._db.execute(
                "SELECT * FROM gc_runs WHERE run_id=?", (run_id,)
            ).fetchone()
            return self._run_dict(row) if row else None

    @staticmethod
    def _run_dict(row: sqlite3.Row) -> dict:
        return {
            "run_id": row["run_id"],
            "state": row["state"],
            "old_gens": [int(g) for g in row["old_gens"].split(",") if g],
            "bytes_reclaimed": row["bytes_reclaimed"],
            "bytes_copied": row["bytes_copied"],
            "error": row["error"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def _gc_busy(self) -> bool:
        """True only when THIS store's own worker thread is still alive."""
        thread = self._gc_thread
        return bool(
            thread is not None
            and thread.is_alive()
            and getattr(thread, "_diffdisk_store", None) is self
        )

    def gc_running(self) -> bool:
        with self._lock:
            return self._gc_busy()

    def start_gc(self) -> dict:
        """Start a reclamation run in a background thread.

        Seals the active generation so every write from this point lands in a
        fresh chunk, then schedules relocation/sweep of all sealed chunks.
        Returns the run record immediately; reads and writes keep being
        served while the run proceeds.
        """
        with self._lock:
            if self._gc_busy():
                raise GCConflict("a garbage collection run is already running")

            # Nothing to reclaim: don't churn generations for a clean store.
            if self._garbage_bytes() == 0:
                now = time.time()
                cur = self._db.execute(
                    "INSERT INTO gc_runs(state,old_gens,bytes_reclaimed,"
                    "bytes_copied,error,created_at,updated_at) "
                    "VALUES(?,?,0,0,?,?,?)",
                    (GC_DONE, "", "nothing to reclaim", now, now),
                )
                return self.get_gc_run(cur.lastrowid)

            active_gen = self.active_gen
            new_gen = max(active_gen + 1, self._max_chunk_gen() + 1)
            sealed = [
                row["gen"]
                for row in self._db.execute(
                    "SELECT gen FROM chunks WHERE state IN (?,?) ORDER BY gen",
                    (CHUNK_ACTIVE, CHUNK_SEALED),
                )
            ]
            now = time.time()
            self._db.execute("BEGIN IMMEDIATE")
            try:
                self._create_chunk(new_gen)  # fresh write target
                self._db.execute(
                    "UPDATE chunks SET state=? WHERE gen=?",
                    (CHUNK_SEALED, active_gen),
                )
                self._meta_set("active_gen", new_gen)
                cur = self._db.execute(
                    "INSERT INTO gc_runs(state,old_gens,created_at,updated_at) "
                    "VALUES(?,?,?,?)",
                    (GC_RUNNING, ",".join(str(g) for g in sealed), now, now),
                )
                run_id = cur.lastrowid
                self._db.execute("COMMIT")
            except Exception:
                self._db.execute("ROLLBACK")
                # rollback means the new chunk row never existed; drop the file
                self._fds.pop(new_gen, None)
                path = self._chunk_path(new_gen)
                if os.path.exists(path):
                    try:
                        os.remove(path)
                    except OSError:
                        pass
                raise
            self._fsync_dir(self.chunks_dir)

            thread = threading.Thread(
                target=self._gc_worker,
                args=(run_id, sealed, new_gen),
                name=f"gc-run-{run_id}",
                daemon=True,
            )
            thread._diffdisk_store = self
            self._gc_thread = thread
            thread.start()
            return self.get_gc_run(run_id)

    def retry_gc(self, run_id: int) -> dict:
        """Retry a failed run. Relocation already performed is not undone."""
        with self._lock:
            if self._gc_busy():
                raise GCConflict("a garbage collection run is already running")
            row = self._db.execute(
                "SELECT * FROM gc_runs WHERE run_id=?", (run_id,)
            ).fetchone()
            if row is None:
                raise NotFound(f"gc run {run_id} not found")
            if row["state"] == GC_RUNNING:
                raise GCConflict(f"gc run {run_id} is already running")
            if row["state"] == GC_DONE:
                return self._run_dict(row)
            old_gens = [int(g) for g in row["old_gens"].split(",") if g]
            # only chunks that still exist on disk still need work
            pending = []
            for g in old_gens:
                chunk = self._db.execute(
                    "SELECT state FROM chunks WHERE gen=?", (g,)
                ).fetchone()
                if chunk is not None and chunk["state"] != CHUNK_DELETED:
                    pending.append(g)
            now = time.time()
            self._db.execute(
                "UPDATE gc_runs SET state=?, error=NULL, updated_at=? "
                "WHERE run_id=?",
                (GC_RUNNING, now, run_id),
            )
            thread = threading.Thread(
                target=self._gc_worker,
                args=(run_id, pending, self.active_gen),
                name=f"gc-run-{run_id}-retry",
                daemon=True,
            )
            thread._diffdisk_store = self
            self._gc_thread = thread
            thread.start()
            return self.get_gc_run(run_id)

    def _max_chunk_gen(self) -> int:
        row = self._db.execute("SELECT MAX(gen) AS m FROM chunks").fetchone()
        return row["m"] or 0

    def wait_for_gc(self, run_id: int, timeout: float = 30.0) -> dict:
        """Block until a run reaches a terminal state (test/helper utility)."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            run = self.get_gc_run(run_id)
            if run is None:
                raise DiskError(f"gc run {run_id} not found")
            if run["state"] != GC_RUNNING:
                return run
            time.sleep(0.01)
        raise TimeoutError(f"gc run {run_id} did not finish within {timeout}s")

    def _gc_worker(self, run_id: int, old_gens: list[int], active_gen: int) -> None:
        """Sweep sealed generations. Batched; lock released between batches."""
        copied = 0
        old_total = 0
        try:
            for gen in old_gens:
                with self._lock:
                    chunk = self._db.execute(
                        "SELECT path, size, state FROM chunks WHERE gen=?",
                        (gen,),
                    ).fetchone()
                if chunk is None or chunk["state"] == CHUNK_DELETED:
                    continue
                old_total += chunk["size"]

                while True:
                    with self._lock:
                        rows = self._db.execute(
                            "SELECT block_index, offset, length FROM blocks "
                            "WHERE state=? AND gen=? ORDER BY block_index LIMIT ?",
                            (STATE_DATA, gen, self.gc_batch_size),
                        ).fetchall()
                        if not rows:
                            break
                        self._db.execute("BEGIN IMMEDIATE")
                        relocated: list[tuple[int, int, int]] = []
                        try:
                            new_size = self._db.execute(
                                "SELECT size FROM chunks WHERE gen=?",
                                (active_gen,),
                            ).fetchone()["size"]
                            for r in rows:
                                idx, off, length = (
                                    r["block_index"],
                                    r["offset"],
                                    r["length"],
                                )
                                old_fd = self._fd(gen)
                                old_fd.seek(off)
                                payload = old_fd.read(length)
                                if len(payload) != length:
                                    raise DiskError(
                                        f"short read while relocating block {idx} "
                                        f"from gen {gen}"
                                    )
                                new_off = self._append_active(active_gen, payload)
                                new_size += length
                                cur = self._db.execute(
                                    "UPDATE blocks SET gen=?, offset=?, length=? "
                                    "WHERE block_index=? AND state=? AND gen=? "
                                    "AND offset=?",
                                    (
                                        active_gen,
                                        new_off,
                                        length,
                                        idx,
                                        STATE_DATA,
                                        gen,
                                        off,
                                    ),
                                )
                                if cur.rowcount:
                                    copied += length
                                    relocated.append((idx, off, new_off))
                                # rowcount == 0 -> block was rewritten/discarded
                                # concurrently; the appended copy is harmless
                                # garbage collected by a future run.
                            self._db.execute(
                                "UPDATE chunks SET size=? WHERE gen=?",
                                (new_size, active_gen),
                            )
                            self._db.execute("COMMIT")
                        except Exception:
                            self._db.execute("ROLLBACK")
                            raise
                        # Hooks fire after commit, still under the store lock,
                        # so test/observer code may perform normal I/O without
                        # nesting SQLite transactions.
                        if self._gc_relocate_hook is not None:
                            for idx, old_off, new_off in relocated:
                                self._gc_relocate_hook(gen, idx, active_gen)

                # verify and sweep
                with self._lock:
                    leftovers = self._db.execute(
                        "SELECT COUNT(*) AS c FROM blocks WHERE state=? AND gen=?",
                        (STATE_DATA, gen),
                    ).fetchone()["c"]
                    if leftovers:
                        raise DiskError(
                            f"{leftovers} blocks still reference gen {gen}"
                        )
                    path = self._chunk_path(gen)
                    if os.path.exists(path):
                        os.remove(path)
                        self._fsync_dir(self.chunks_dir)
                    fd = self._fds.pop(gen, None)
                    if fd is not None:
                        fd.close()
                    self._db.execute(
                        "UPDATE chunks SET state=? WHERE gen=?",
                        (CHUNK_DELETED, gen),
                    )
                    now = time.time()
                    self._db.execute(
                        "UPDATE gc_runs SET state=?, bytes_copied=?, "
                        "updated_at=? WHERE run_id=?",
                        (GC_RUNNING, copied, now, run_id),
                    )

            reclaimed = old_total - copied
            if reclaimed < 0:
                reclaimed = 0
            with self._lock:
                now = time.time()
                self._db.execute(
                    "UPDATE gc_runs SET state=?, bytes_reclaimed=?, "
                    "bytes_copied=?, error=NULL, updated_at=? WHERE run_id=?",
                    (GC_DONE, reclaimed, copied, now, run_id),
                )
        except Exception as exc:  # worker must never die silently
            with self._lock:
                try:
                    self._db.execute(
                        "UPDATE gc_runs SET state=?, error=?, updated_at=? "
                        "WHERE run_id=?",
                        (GC_FAILED, str(exc), time.time(), run_id),
                    )
                except sqlite3.Error:
                    pass
        finally:
            with self._lock:
                self._gc_generation += 1

    # ----------------------------------------------------- capacity management
    def capacity_info(self) -> dict:
        with self._lock:
            return {
                "capacity": self.capacity,
                "capacity_bytes": self.capacity_bytes,
                "block_size": BLOCK_SIZE,
                "template_block_count": self.block_count,
                "template_size": self.template_size,
                "shrink_running": self._shrink_busy(),
            }

    def _shrink_busy(self) -> bool:
        """True only when THIS store's own shrink worker thread is alive."""
        thread = self._shrink_thread
        return bool(
            thread is not None
            and thread.is_alive()
            and getattr(thread, "_diffdisk_store", None) is self
        )

    def shrink_running(self) -> bool:
        with self._lock:
            return self._shrink_busy()

    def _block_reads_zero_locked(self, index: int) -> bool:
        """Whether a read of ``index`` currently yields an all-zero block.

        The three block-state rules all live here:
        * explicit ``data`` rows: zero only if the stored payload is all zero;
        * explicit ``discarded`` rows and cut-away ranges: always zero;
        * no row: template content decides (the template itself is read-only),
          and blocks beyond the template image read zero.
        """
        row = self._db.execute(
            "SELECT state,gen,offset,length FROM blocks WHERE block_index=?",
            (index,),
        ).fetchone()
        if row is None:
            if self._is_removed(index):
                return True
            return self._read_template(index) == ZERO_BLOCK
        if row["state"] == STATE_DISCARDED:
            return True
        gen, offset, length = row["gen"], row["offset"], row["length"]
        fd = self._fd(gen)
        fd.seek(offset)
        buf = fd.read(length)
        if len(buf) != length:
            raise DiskError(
                f"short read from chunk {gen} offset {offset}: "
                f"wanted {length}, got {len(buf)}"
            )
        return buf == ZERO_BLOCK

    def resize(self, new_capacity: int) -> dict:
        """Synchronously adjust the committed capacity.

        Grows commit immediately: the new range reads zero by default and no
        per-block zeroing or registration happens.  Shrinks verify the tail
        and either commit (the cut-away range is recorded, so re-growing over
        it keeps reading zero) or raise :class:`ShrinkRejected` carrying one
        non-zero tail block index, leaving the capacity untouched.
        """
        if not isinstance(new_capacity, int) or isinstance(new_capacity, bool):
            raise BadBlockSize("capacity must be an integer number of blocks")
        if new_capacity <= 0:
            raise BadBlockSize("capacity must be greater than zero blocks")
        with self._lock:
            current = self.capacity
            if new_capacity == current:
                return self.capacity_info()
            if new_capacity > current:
                self._meta_set("capacity", new_capacity)
                return self.capacity_info()
            bad_block = self._first_nonzero_block(new_capacity, current)
            if bad_block is not None:
                raise ShrinkRejected(bad_block, new_capacity)
            self._commit_shrink_locked(new_capacity)
            return self.capacity_info()

    def _first_nonzero_block(self, start: int, end: int) -> Optional[int]:
        """Return the first block in [start, end) the guest would read non-zero."""
        for index in range(start, end):
            if not self._block_reads_zero_locked(index):
                return index
        return None

    def _commit_shrink_locked(self, new_capacity: int) -> None:
        """Commit a shrink (caller holds the store lock).

        The authoritative zero check is done by the caller first.  Tail block
        rows are dropped (their chunk payloads become ordinary GC garbage) and
        the cut-away range is recorded, so the same indices read zero if the
        disk is later grown back.
        """
        current = self.capacity
        self._db.execute("BEGIN IMMEDIATE")
        try:
            self._db.execute(
                "DELETE FROM blocks WHERE block_index >= ?", (new_capacity,)
            )
            # trim ranges extending past the new capacity, then record the
            # freshly cut-away range
            self._db.execute(
                "DELETE FROM removed_ranges WHERE start_index >= ?",
                (new_capacity,),
            )
            self._db.execute(
                "UPDATE removed_ranges SET end_index=? WHERE end_index > ?",
                (new_capacity, new_capacity),
            )
            self._db.execute(
                "INSERT INTO removed_ranges(start_index,end_index) VALUES(?,?)",
                (new_capacity, current),
            )
            self._meta_set("capacity", new_capacity)
            self._db.execute("COMMIT")
        except Exception:
            self._db.execute("ROLLBACK")
            raise

    # ------------------------------------------------------------- shrink runs
    def list_shrink_runs(self, limit: int = 20) -> list[dict]:
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM shrink_runs ORDER BY run_id DESC LIMIT ?",
                (limit,),
            ).fetchall()
            return [self._shrink_run_dict(r) for r in rows]

    def get_shrink_run(self, run_id: int) -> Optional[dict]:
        with self._lock:
            row = self._db.execute(
                "SELECT * FROM shrink_runs WHERE run_id=?", (run_id,)
            ).fetchone()
            return self._shrink_run_dict(row) if row else None

    @staticmethod
    def _shrink_run_dict(row: sqlite3.Row) -> dict:
        return {
            "run_id": row["run_id"],
            "state": row["state"],
            "target_capacity": row["target_capacity"],
            "cursor": row["cursor"],
            "bad_block": row["bad_block"],
            "check_token": row["check_token"],
            "error": row["error"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def start_shrink(self, new_capacity: int) -> dict:
        """Begin a two-phase shrink: background tail verification, then commit.

        The guest keeps reading and writing at the current capacity while the
        verification runs.  A write/discard inside the tail bumps the check
        token and the scan restarts; writes inside the retained area never do.
        The commit itself re-checks the whole tail, so a non-zero block can
        never be cut away.
        """
        if not isinstance(new_capacity, int) or isinstance(new_capacity, bool):
            raise BadBlockSize("capacity must be an integer number of blocks")
        if new_capacity <= 0:
            raise BadBlockSize("capacity must be greater than zero blocks")
        with self._lock:
            if self._shrink_busy():
                raise ShrinkConflict("a shrink verification run is already running")
            current = self.capacity
            if new_capacity >= current:
                # nothing to verify: a grow commits immediately
                if new_capacity > current:
                    self._meta_set("capacity", new_capacity)
                return {
                    "run_id": None,
                    "state": SHRINK_DONE,
                    "target_capacity": new_capacity,
                    "cursor": current,
                    "bad_block": None,
                    "check_token": self._shrink_token,
                    "error": None,
                    "created_at": time.time(),
                    "updated_at": time.time(),
                }
            now = time.time()
            cur = self._db.execute(
                "INSERT INTO shrink_runs(state,target_capacity,cursor,"
                "check_token,created_at,updated_at) VALUES(?,?,0,?,?,?)",
                (SHRINK_RUNNING, new_capacity, self._shrink_token, now, now),
            )
            run_id = cur.lastrowid
            thread = threading.Thread(
                target=self._shrink_worker,
                args=(run_id, new_capacity),
                name=f"shrink-run-{run_id}",
                daemon=True,
            )
            thread._diffdisk_store = self
            self._shrink_thread = thread
            thread.start()
            return self.get_shrink_run(run_id)

    def retry_shrink(self, run_id: int) -> dict:
        """Retry a failed shrink run; verification starts over from the tail."""
        with self._lock:
            if self._shrink_busy():
                raise ShrinkConflict("a shrink verification run is already running")
            row = self._db.execute(
                "SELECT * FROM shrink_runs WHERE run_id=?", (run_id,)
            ).fetchone()
            if row is None:
                raise NotFound(f"shrink run {run_id} not found")
            if row["state"] == SHRINK_RUNNING:
                raise ShrinkConflict(f"shrink run {run_id} is already running")
            if row["state"] == SHRINK_DONE:
                return self._shrink_run_dict(row)
            now = time.time()
            self._db.execute(
                "UPDATE shrink_runs SET state=?, cursor=0, bad_block=NULL, "
                "error=NULL, check_token=?, updated_at=? WHERE run_id=?",
                (SHRINK_RUNNING, self._shrink_token, now, run_id),
            )
            thread = threading.Thread(
                target=self._shrink_worker,
                args=(run_id, row["target_capacity"]),
                name=f"shrink-run-{run_id}-retry",
                daemon=True,
            )
            thread._diffdisk_store = self
            self._shrink_thread = thread
            thread.start()
            return self.get_shrink_run(run_id)

    def wait_for_shrink(self, run_id: int, timeout: float = 30.0) -> dict:
        """Block until a shrink run reaches a terminal state (test/helper)."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            run = self.get_shrink_run(run_id)
            if run is None:
                raise DiskError(f"shrink run {run_id} not found")
            if run["state"] != SHRINK_RUNNING:
                return run
            time.sleep(0.01)
        raise TimeoutError(f"shrink run {run_id} did not finish within {timeout}s")

    def commit_shrink(self, run_id: int) -> dict:
        """Commit a verified shrink after an authoritative final tail check.

        A run reaches ``done`` once background *verification* has finished; the
        capacity only changes here, when the commit re-checks the whole tail
        and applies the new capacity.  Committing an already-committed run is
        idempotent.
        """
        with self._lock:
            row = self._db.execute(
                "SELECT * FROM shrink_runs WHERE run_id=?", (run_id,)
            ).fetchone()
            if row is None:
                raise NotFound(f"shrink run {run_id} not found")
            if row["state"] == SHRINK_RUNNING:
                raise ShrinkConflict(
                    f"shrink run {run_id} verification is still running"
                )
            target = row["target_capacity"]
            current = self.capacity
            # Idempotent: the target is already reached (this run or another
            # resize committed it).
            if current <= target:
                self._db.execute(
                    "UPDATE shrink_runs SET state=?, error=NULL, updated_at=? "
                    "WHERE run_id=?",
                    (SHRINK_DONE, time.time(), run_id),
                )
                return self.get_shrink_run(run_id)
            if row["state"] == SHRINK_FAILED:
                # A failed verification may be stale; the commit's own final
                # tail check is authoritative either way.
                pass
            bad_block = self._first_nonzero_block(target, current)
            if bad_block is not None:
                now = time.time()
                self._db.execute(
                    "UPDATE shrink_runs SET state=?, bad_block=?, error=?, "
                    "updated_at=? WHERE run_id=?",
                    (
                        SHRINK_FAILED,
                        bad_block,
                        f"tail block {bad_block} is non-zero",
                        now,
                        run_id,
                    ),
                )
                raise ShrinkRejected(bad_block, target)
            self._commit_shrink_locked(target)
            self._db.execute(
                "UPDATE shrink_runs SET state=?, bad_block=NULL, error=NULL, "
                "cursor=?, updated_at=? WHERE run_id=?",
                (SHRINK_DONE, current, time.time(), run_id),
            )
            return self.get_shrink_run(run_id)

    def _shrink_worker(self, run_id: int, target: int) -> None:
        """Verify the tail [target, capacity) in batches; lock released between.

        Every batch captures the current check token.  A write/discard landing
        in a pending tail bumps the token, which restarts the scan from
        ``target``; writes in the retained area never bump it, so normal guest
        I/O there does not disturb the verification.
        """
        try:
            while True:
                with self._lock:
                    run = self._db.execute(
                        "SELECT state, check_token FROM shrink_runs "
                        "WHERE run_id=?",
                        (run_id,),
                    ).fetchone()
                    if run is None or run["state"] != SHRINK_RUNNING:
                        return
                    token = run["check_token"]
                    current = self.capacity
                    if target >= current:
                        self._db.execute(
                            "UPDATE shrink_runs SET state=?, error=NULL, "
                            "updated_at=? WHERE run_id=?",
                            (SHRINK_DONE, time.time(), run_id),
                        )
                        return
                    cursor = self._db.execute(
                        "SELECT cursor FROM shrink_runs WHERE run_id=?",
                        (run_id,),
                    ).fetchone()["cursor"]
                    if cursor < target or cursor > current:
                        cursor = target

                # scan one batch outside any SQLite transaction
                batch_end = min(cursor + self.gc_batch_size, current)
                with self._lock:
                    bad_block: Optional[int] = None
                    for index in range(cursor, batch_end):
                        if not self._block_reads_zero_locked(index):
                            bad_block = index
                            break
                    if bad_block is not None:
                        self._db.execute(
                            "UPDATE shrink_runs SET state=?, bad_block=?, "
                            "error=?, updated_at=? WHERE run_id=?",
                            (
                                SHRINK_FAILED,
                                bad_block,
                                f"tail block {bad_block} is non-zero",
                                time.time(),
                                run_id,
                            ),
                        )
                        return
                    if self._shrink_scan_hook is not None:
                        self._shrink_scan_hook(run_id, batch_end, token)
                    # the token may have moved while the hook ran
                    latest = self._db.execute(
                        "SELECT check_token FROM shrink_runs WHERE run_id=?",
                        (run_id,),
                    ).fetchone()
                    if latest is None:
                        return
                    if latest["check_token"] != token:
                        # tail changed under us: restart the whole scan
                        self._db.execute(
                            "UPDATE shrink_runs SET cursor=?, updated_at=? "
                            "WHERE run_id=?",
                            (target, time.time(), run_id),
                        )
                        continue
                    self._db.execute(
                        "UPDATE shrink_runs SET cursor=?, check_token=?, "
                        "updated_at=? WHERE run_id=?",
                        (batch_end, token, time.time(), run_id),
                    )
                    if batch_end >= current:
                        self._db.execute(
                            "UPDATE shrink_runs SET state=?, error=NULL, "
                            "updated_at=? WHERE run_id=?",
                            (SHRINK_DONE, time.time(), run_id),
                        )
                        return
        except Exception as exc:  # worker must never die silently
            with self._lock:
                try:
                    self._db.execute(
                        "UPDATE shrink_runs SET state=?, error=?, updated_at=? "
                        "WHERE run_id=?",
                        (SHRINK_FAILED, str(exc), time.time(), run_id),
                    )
                except sqlite3.Error:
                    pass
        finally:
            with self._lock:
                self._gc_generation += 1

    # ------------------------------------------------------------- lifecycle
    def close(self) -> None:
        # Do not close SQLite out from under still-running workers of this
        # instance; wait briefly for them to reach a terminal state.
        for thread in (self._gc_thread, self._shrink_thread):
            if thread is not None and thread.is_alive():
                thread.join(timeout=30)
        with self._lock:
            self._closed = True
            for fd in list(self._fds.values()):
                try:
                    fd.close()
                except OSError:
                    pass
            self._fds.clear()
            if self._template_fd is not None:
                self._template_fd.close()
                self._template_fd = None
            self._db.close()
