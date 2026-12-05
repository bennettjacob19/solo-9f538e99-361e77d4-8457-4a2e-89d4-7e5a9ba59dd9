"""512e-on-4Kn single-disk write-merge drill.

Scenario: a legacy VM was migrated to a 4 KiB-sector disk but keeps using its
original 512-byte sector addresses (logical sectors). This service emulates the
translation layer for a single disk:

* Writes are accepted per logical sector (512 B) and get a write number.
* An operator advances rounds. Each round attempts AT MOST ONE whole-block
  (4 KiB) physical write, merging all pending writes of the chosen block in
  acceptance order (read-modify-write: untouched bytes stay as they were).
  The operator may idle a round to let more same-block writes accumulate.
* A round's physical write can be forced to fail: the persisted block is
  untouched, the involved requests stay pending, later rounds can retry.
* Reads only ever see persisted (flushed) data, never pending requests.
* Every write number can be queried for the round it completed in, and every
  round reports how many physical writes were actually attempted.

State lives in SQLite: persisted blocks, write requests, round journal.
"""

from __future__ import annotations

import json
import os
import sqlite3
import threading
from contextlib import asynccontextmanager, contextmanager
from typing import Optional

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field, field_validator, model_validator

# ---------------------------------------------------------------------------
# Geometry: legacy 512 B logical sectors on a 4 KiB physical disk (512e).
# ---------------------------------------------------------------------------
SECTOR_SIZE = 512
BLOCK_SIZE = 4096
SECTORS_PER_BLOCK = BLOCK_SIZE // SECTOR_SIZE  # 8 logical sectors per block

DISK_BLOCKS = int(os.environ.get("DISK_BLOCKS", "64"))
DISK_SECTORS = DISK_BLOCKS * SECTORS_PER_BLOCK
DB_PATH = os.environ.get("DB_PATH", "drill.db")

_lock = threading.Lock()  # serializes accept/advance/reset across worker threads

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS blocks (          -- the persisted disk image
    block_no INTEGER PRIMARY KEY,
    data     BLOB NOT NULL CHECK (length(data) = 4096)
);
CREATE TABLE IF NOT EXISTS writes (          -- accepted write requests
    id             INTEGER PRIMARY KEY AUTOINCREMENT,   -- write number
    lba            INTEGER NOT NULL,                    -- logical sector
    block_no       INTEGER NOT NULL,
    offset_bytes   INTEGER NOT NULL,                    -- byte offset in block
    data           BLOB NOT NULL CHECK (length(data) = 512),
    status         TEXT NOT NULL DEFAULT 'pending',     -- pending | applied
    accepted_round INTEGER NOT NULL,
    applied_round  INTEGER                              -- round it landed, NULL while pending
);
CREATE TABLE IF NOT EXISTS rounds (          -- one row per advanced round
    round_no                INTEGER PRIMARY KEY,
    physical_write_attempts INTEGER NOT NULL DEFAULT 0, -- 0 or 1 by policy
    block_no                INTEGER,                    -- block attempted, NULL if idle
    fail_injected           INTEGER NOT NULL DEFAULT 0,
    success                 INTEGER,                    -- 1/0, NULL if no attempt
    applied_write_ids       TEXT NOT NULL DEFAULT '[]'  -- JSON array
);
"""


# ---------------------------------------------------------------------------
# DB helpers
# ---------------------------------------------------------------------------
def _connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=5000")
    return conn


@contextmanager
def db():
    """One transaction per use: commit on success, rollback on any error."""
    conn = _connect()
    try:
        yield conn
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_db() -> None:
    parent = os.path.dirname(os.path.abspath(DB_PATH))
    os.makedirs(parent, exist_ok=True)
    with db() as conn:
        conn.executescript(SCHEMA)
        conn.execute("INSERT OR IGNORE INTO meta(key, value) VALUES ('current_round', '0')")


def _current_round(conn: sqlite3.Connection) -> int:
    return int(conn.execute("SELECT value FROM meta WHERE key='current_round'").fetchone()["value"])


def _write_dict(r: sqlite3.Row) -> dict:
    return {
        "id": r["id"],
        "lba": r["lba"],
        "block_no": r["block_no"],
        "status": r["status"],
        "accepted_round": r["accepted_round"],
        "applied_round": r["applied_round"],  # the completion round asked for by number
    }


def _round_dict(r: sqlite3.Row) -> dict:
    return {
        "round_no": r["round_no"],
        "physical_write_attempts": r["physical_write_attempts"],
        "block_no": r["block_no"],
        "fail_injected": bool(r["fail_injected"]),
        "success": None if r["success"] is None else bool(r["success"]),
        "applied_write_ids": json.loads(r["applied_write_ids"]),
    }


def _persisted_block(conn: sqlite3.Connection, block_no: int) -> bytes:
    row = conn.execute("SELECT data FROM blocks WHERE block_no=?", (block_no,)).fetchone()
    return bytes(row["data"]) if row else bytes(BLOCK_SIZE)  # never-written block reads as zeros


# ---------------------------------------------------------------------------
# Request models
# ---------------------------------------------------------------------------
class WriteRequest(BaseModel):
    """One 512-byte logical-sector write. Payload as full hex OR a fill byte."""

    model_config = {"json_schema_extra": {"examples": [{"lba": 3, "fill": "aa"}]}}

    lba: int = Field(..., ge=0, description="Logical sector number (512-byte units)")
    data_hex: Optional[str] = Field(
        default=None, description="Full sector content: exactly 1024 hex chars (512 bytes)"
    )
    fill: Optional[str] = Field(
        default=None, description="Convenience for drills: one byte as 2 hex chars, fills the sector"
    )

    @field_validator("data_hex")
    @classmethod
    def _check_data_hex(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return v
        v = v.strip().lower()
        if len(v) != SECTOR_SIZE * 2:
            raise ValueError(f"data_hex must be exactly {SECTOR_SIZE * 2} hex chars ({SECTOR_SIZE} bytes)")
        try:
            bytes.fromhex(v)
        except ValueError:
            raise ValueError("data_hex must be valid hexadecimal") from None
        return v

    @field_validator("fill")
    @classmethod
    def _check_fill(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return v
        v = v.strip().lower()
        if len(v) != 2:
            raise ValueError("fill must be one byte as 2 hex chars, e.g. 'aa'")
        try:
            bytes.fromhex(v)
        except ValueError:
            raise ValueError("fill must be valid hexadecimal") from None
        return v

    @model_validator(mode="after")
    def _exactly_one_payload(self) -> "WriteRequest":
        if (self.data_hex is None) == (self.fill is None):
            raise ValueError("provide exactly one of data_hex or fill")
        return self

    def payload(self) -> bytes:
        if self.data_hex is not None:
            return bytes.fromhex(self.data_hex)
        return bytes.fromhex(self.fill) * SECTOR_SIZE


class AdvanceRequest(BaseModel):
    """Operator controls for advancing one round."""

    model_config = {
        "json_schema_extra": {
            "examples": [{}, {"fail": True}, {"idle": True}, {"block_no": 0}]
        }
    }

    fail: bool = Field(default=False, description="Force this round's physical write to fail")
    idle: bool = Field(default=False, description="Attempt nothing this round (wait to merge more)")
    block_no: Optional[int] = Field(
        default=None, ge=0,
        description="Override block choice (default: block of the oldest pending write)",
    )


# ---------------------------------------------------------------------------
# App
# ---------------------------------------------------------------------------
@asynccontextmanager
async def lifespan(_app: FastAPI):
    init_db()
    yield


app = FastAPI(
    title="512e-on-4Kn disk write-merge drill",
    version="1.0.0",
    lifespan=lifespan,
    description=(
        "Legacy 512-byte logical sector addressing on a 4 KiB physical disk. "
        "Accept numbered writes, advance rounds (max one whole-block physical "
        "write attempt per round, optional failure injection), read back only "
        "what actually landed."
    ),
)


@app.get("/healthz", tags=["admin"])
def healthz():
    return {"ok": True}


@app.get("/", tags=["admin"])
def root():
    return {
        "service": app.title,
        "docs": "/docs",
        "geometry": {
            "logical_sector_bytes": SECTOR_SIZE,
            "physical_block_bytes": BLOCK_SIZE,
            "sectors_per_block": SECTORS_PER_BLOCK,
            "disk_blocks": DISK_BLOCKS,
            "disk_sectors": DISK_SECTORS,
        },
    }


# ----- writes ---------------------------------------------------------------
@app.post("/writes", status_code=201, tags=["writes"])
def accept_write(req: WriteRequest):
    """Accept one logical-sector write; returns its write number (id)."""
    if req.lba >= DISK_SECTORS:
        raise HTTPException(400, f"lba {req.lba} out of range: disk has {DISK_SECTORS} logical sectors")
    block_no, slot = divmod(req.lba, SECTORS_PER_BLOCK)
    offset = slot * SECTOR_SIZE
    with _lock, db() as conn:
        rnd = _current_round(conn)
        cur = conn.execute(
            "INSERT INTO writes(lba, block_no, offset_bytes, data, accepted_round) VALUES (?,?,?,?,?)",
            (req.lba, block_no, offset, req.payload(), rnd),
        )
        wid = cur.lastrowid
        row = conn.execute("SELECT * FROM writes WHERE id=?", (wid,)).fetchone()
    return _write_dict(row)


@app.get("/writes", tags=["writes"])
def list_writes(status: Optional[str] = None):
    if status not in (None, "pending", "applied"):
        raise HTTPException(400, "status filter must be 'pending' or 'applied'")
    with db() as conn:
        if status:
            rows = conn.execute("SELECT * FROM writes WHERE status=? ORDER BY id", (status,)).fetchall()
        else:
            rows = conn.execute("SELECT * FROM writes ORDER BY id").fetchall()
    return [_write_dict(r) for r in rows]


@app.get("/writes/{write_id}", tags=["writes"])
def get_write(write_id: int):
    """Look up a write by number, including the round it completed in."""
    with db() as conn:
        row = conn.execute("SELECT * FROM writes WHERE id=?", (write_id,)).fetchone()
    if row is None:
        raise HTTPException(404, f"write {write_id} not found")
    return _write_dict(row)


# ----- rounds ---------------------------------------------------------------
@app.post("/rounds/advance", status_code=201, tags=["rounds"])
def advance_round(req: Optional[AdvanceRequest] = None):
    """Advance one round: at most one whole-block physical write attempt.

    Block choice: the block holding the oldest pending write (or an explicit
    `block_no`). All pending writes of that block merge in acceptance order
    onto the persisted image (read-modify-write). With `fail=true` the attempt
    is recorded but nothing is persisted and the requests stay pending.
    """
    req = req or AdvanceRequest()
    if req.idle and req.fail:
        raise HTTPException(400, "idle round makes no write attempt; cannot combine idle with fail")
    if req.idle and req.block_no is not None:
        raise HTTPException(400, "cannot combine idle with block_no")
    if req.block_no is not None and req.block_no >= DISK_BLOCKS:
        raise HTTPException(400, f"block_no {req.block_no} out of range: disk has {DISK_BLOCKS} blocks")

    with _lock, db() as conn:
        attempts = 0
        block_no: Optional[int] = None
        success: Optional[int] = None
        applied_ids: list[int] = []

        if not req.idle:
            if req.block_no is not None:
                cnt = conn.execute(
                    "SELECT COUNT(*) AS c FROM writes WHERE status='pending' AND block_no=?",
                    (req.block_no,),
                ).fetchone()["c"]
                if cnt == 0:
                    # rejected before the round is consumed
                    raise HTTPException(409, f"no pending writes for block {req.block_no}")
                block_no = req.block_no
            else:
                row = conn.execute(
                    "SELECT block_no FROM writes WHERE status='pending' "
                    "GROUP BY block_no ORDER BY MIN(id) LIMIT 1"
                ).fetchone()
                block_no = row["block_no"] if row else None

            if block_no is not None:
                attempts = 1
                pending = conn.execute(
                    "SELECT id, offset_bytes, data FROM writes "
                    "WHERE status='pending' AND block_no=? ORDER BY id",
                    (block_no,),
                ).fetchall()
                if req.fail:
                    success = 0  # injected failure: image untouched, requests stay pending
                else:
                    image = bytearray(_persisted_block(conn, block_no))
                    for w in pending:  # acceptance order; later writes to same LBA win
                        image[w["offset_bytes"]: w["offset_bytes"] + SECTOR_SIZE] = w["data"]
                    conn.execute(
                        "INSERT OR REPLACE INTO blocks(block_no, data) VALUES (?,?)",
                        (block_no, bytes(image)),
                    )
                    rnd_for_apply = _current_round(conn) + 1
                    for w in pending:
                        conn.execute(
                            "UPDATE writes SET status='applied', applied_round=? WHERE id=?",
                            (rnd_for_apply, w["id"]),
                        )
                        applied_ids.append(w["id"])
                    success = 1

        rnd = _current_round(conn) + 1
        conn.execute("UPDATE meta SET value=? WHERE key='current_round'", (str(rnd),))
        conn.execute(
            "INSERT INTO rounds(round_no, physical_write_attempts, block_no, fail_injected, success, applied_write_ids)"
            " VALUES (?,?,?,?,?,?)",
            (rnd, attempts, block_no, int(req.fail), success, json.dumps(applied_ids)),
        )
        row = conn.execute("SELECT * FROM rounds WHERE round_no=?", (rnd,)).fetchone()
        pending_after = conn.execute("SELECT COUNT(*) AS c FROM writes WHERE status='pending'").fetchone()["c"]
    out = _round_dict(row)
    out["pending_writes_after"] = pending_after
    return out


@app.get("/rounds", tags=["rounds"])
def list_rounds():
    """Every round with its actual physical-write attempt count."""
    with db() as conn:
        rows = conn.execute("SELECT * FROM rounds ORDER BY round_no").fetchall()
    return [_round_dict(r) for r in rows]


@app.get("/rounds/{round_no}", tags=["rounds"])
def get_round(round_no: int):
    with db() as conn:
        row = conn.execute("SELECT * FROM rounds WHERE round_no=?", (round_no,)).fetchone()
    if row is None:
        raise HTTPException(404, f"round {round_no} not found")
    return _round_dict(row)


# ----- persisted reads ------------------------------------------------------
@app.get("/sectors/{lba}", tags=["reads"])
def read_sector(lba: int):
    """Read one logical sector — persisted data only, never pending writes."""
    if lba < 0 or lba >= DISK_SECTORS:
        raise HTTPException(400, f"lba {lba} out of range: disk has {DISK_SECTORS} logical sectors")
    block_no, slot = divmod(lba, SECTORS_PER_BLOCK)
    offset = slot * SECTOR_SIZE
    with db() as conn:
        image = _persisted_block(conn, block_no)
    return {
        "lba": lba,
        "block_no": block_no,
        "offset_bytes": offset,
        "data_hex": image[offset: offset + SECTOR_SIZE].hex(),
    }


@app.get("/blocks/{block_no}", tags=["reads"])
def read_block(block_no: int):
    """Read a whole 4 KiB physical block as persisted."""
    if block_no < 0 or block_no >= DISK_BLOCKS:
        raise HTTPException(400, f"block_no {block_no} out of range: disk has {DISK_BLOCKS} blocks")
    with db() as conn:
        image = _persisted_block(conn, block_no)
    return {"block_no": block_no, "data_hex": image.hex()}


# ----- drill admin ----------------------------------------------------------
@app.get("/state", tags=["admin"])
def state():
    with db() as conn:
        rnd = _current_round(conn)
        by_block = conn.execute(
            "SELECT block_no, COUNT(*) AS c FROM writes WHERE status='pending' "
            "GROUP BY block_no ORDER BY block_no"
        ).fetchall()
        persisted = conn.execute("SELECT COUNT(*) AS c FROM blocks").fetchone()["c"]
    return {
        "current_round": rnd,
        "geometry": {
            "logical_sector_bytes": SECTOR_SIZE,
            "physical_block_bytes": BLOCK_SIZE,
            "sectors_per_block": SECTORS_PER_BLOCK,
            "disk_blocks": DISK_BLOCKS,
            "disk_sectors": DISK_SECTORS,
        },
        "pending_writes": sum(r["c"] for r in by_block),
        "pending_by_block": {str(r["block_no"]): r["c"] for r in by_block},
        "blocks_persisted": persisted,
    }


@app.post("/reset", tags=["admin"])
def reset():
    """Wipe disk image, write queue and round journal for a fresh drill."""
    with _lock, db() as conn:
        conn.execute("DELETE FROM blocks")
        conn.execute("DELETE FROM writes")
        conn.execute("DELETE FROM rounds")
        conn.execute("DELETE FROM sqlite_sequence WHERE name='writes'")
        conn.execute("UPDATE meta SET value='0' WHERE key='current_round'")
    return {"reset": True, "current_round": 0}
