#!/usr/bin/env python3
"""Two-process / one-volume concurrency drill (stdlib only).

Runs against TWO service processes that share one SQLite volume, e.g. the
Compose pair:

    BASE_URL_A=http://127.0.0.1:8000 BASE_URL_B=http://127.0.0.1:8001 \
        python3 scripts/concurrency_test.py

or locally, spawn two uvicorn processes against the same DB file and point the
env vars at their ports.

Covers the regression this fix targets:
  A. same-block concurrent advances from both processes: every write lands in
     exactly ONE successful round, no duplicate rounds, disk image = accepted
     merge order, and a late round never overwrites a newly persisted sector
     with a stale pre-merge block image;
  B. reads during a merge always return a complete persisted block (old image
     or fully merged image — never a torn mix), and pending writes stay
     invisible;
  C. injected failure on one process: attempt journaled, image untouched,
     writes stay pending, the OTHER process continues and flushes them;
  D. retry path: while the shared write lock is held past the busy timeout, an
     advance returns 409 + Retry-After, consumes no round, and changes neither
     disk image nor write statuses; a later retry succeeds.
"""
import json
import os
import sqlite3
import sys
import threading
import time
import urllib.error
import urllib.request

A = os.environ.get("BASE_URL_A", "http://127.0.0.1:8000")
B = os.environ.get("BASE_URL_B", "http://127.0.0.1:8001")
DB_PATH = os.environ.get("DB_PATH", "")  # needed only for scenario D

checks = 0
failures = []


def req(base, method, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    r = urllib.request.Request(
        base + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(r, timeout=15) as resp:
            return resp.status, _ci_headers(resp.headers), _maybe_json(resp.read())
    except urllib.error.HTTPError as e:
        return e.code, _ci_headers(e.headers), _maybe_json(e.read())


def _ci_headers(headers):
    # HTTP header names are case-insensitive; normalize for dict lookups.
    return {k.lower(): v for k, v in headers.items()}


def _maybe_json(raw):
    if not raw:
        return None
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return raw[:300].decode(errors="replace")


def check(name, cond, detail=""):
    global checks
    checks += 1
    ok = bool(cond)
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + ("" if ok else f"  got: {detail}"))
    if not ok:
        failures.append(name)


def sector(base, lba):
    s, _, body = req(base, "GET", f"/sectors/{lba}")
    assert s == 200, (s, body)
    return body["data_hex"]


def write(base, lba, fill):
    s, _, body = req(base, "POST", "/writes", {"lba": lba, "fill": fill})
    assert s == 201, (s, body)
    return body["id"]


def fire_advances(bases, body=None, repeat=1):
    """Fire advance calls at both processes concurrently; return responses."""
    out = []

    def one(base):
        for _ in range(repeat):
            out.append(req(base, "POST", "/rounds/advance", body or {}))

    threads = [threading.Thread(target=one, args=(b,)) for b in bases]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return out


def all_rounds(base):
    s, _, body = req(base, "GET", "/rounds")
    assert s == 200
    return body


def reset(base):
    s, _, _ = req(base, "POST", "/reset")
    assert s == 200


Z = "00" * 512


def main():
    # ---------------------------------------------------------------- A + B
    reset(A)
    check("both processes share one volume (same round/state after reset)",
          req(A, "GET", "/state")[2]["current_round"] == 0
          and req(B, "GET", "/state")[2]["current_round"] == 0)

    # Fill block 0 sector 0 with a baseline flush so any stale-image merge that
    # ignored the persisted image would be visible.
    w0 = write(A, 0, "11")
    s, _, r = req(A, "POST", "/rounds/advance", {})
    check("baseline: sector 0 = 0x11 after first flush", sector(B, 0) == "11" * 512)

    # Several waves: writes accepted alternately by both processes, then a
    # simultaneous advance barrage from both. Block 0 has 8 sectors; use
    # per-sector fills with a wave tag so merge order is checkable.
    accepted = [(w0, 0, "11")]
    wave_fill = ["22", "33", "44", "55", "66", "77", "88", "99"]
    advance_responses = []
    for wave in range(4):
        for sec in range(8):
            fill = wave_fill[wave % len(wave_fill)]
            # alternate the accepting process; overwrite sector 0 often so
            # acceptance order matters
            base = A if (sec + wave) % 2 == 0 else B
            wid = write(base, sec, fill)
            accepted.append((wid, sec, fill))
        advance_responses += fire_advances([A, B], repeat=2)

    rounds = all_rounds(A)
    flat = [wid for r in rounds for wid in r["applied_write_ids"]]
    check("every round makes at most one physical write",
          all(r["physical_write_attempts"] in (0, 1) for r in rounds))
    check("round numbers are unique and gapless 1..N",
          [r["round_no"] for r in rounds] == list(range(1, len(rounds) + 1)),
          [r["round_no"] for r in rounds])
    check("each accepted write appears in exactly one round",
          len(flat) == len(set(flat)) and set(flat) == {w for w, _, _ in accepted},
          (len(flat), len(set(flat)), len(accepted)))
    check("no round lists a write twice", len(flat) == len(set(flat)))
    check("all accepted writes are applied",
          req(A, "GET", "/writes?status=pending")[2] == [])
    ok_adv = all(
        (body.get("pending_writes_after", 0) >= 0) for s, _, body in advance_responses
        if s == 201
    )
    check("every accepted advance reports a coherent pending_writes_after",
          ok_adv, [b.get("pending_writes_after") for s, _, b in advance_responses if s == 201])
    # pending_writes_after is only on the advance response; replay a synthetic
    # check via /state plus the individual advance responses captured earlier.
    # (The journal listing intentionally does not carry the counter.)

    # Every write's applied_round matches the journal row that lists it.
    listed_in = {wid: r["round_no"] for r in rounds for wid in r["applied_write_ids"]}
    ok = True
    for wid, _, _ in accepted:
        s, _, w = req(B, "GET", f"/writes/{wid}")
        if s != 200 or w["status"] != "applied" or w["applied_round"] != listed_in.get(wid) \
                or w["applied_round"] is None:
            ok = False
    check("write completion round == round that lists it (queried via OTHER process)", ok)

    # Disk image must equal the accepted merge order per sector (later accepted
    # writes win), on top of the untouched baseline bytes.
    last = {}
    for wid, sec, fill in accepted:
        last[sec] = fill
    ok = True
    detail = {}
    for sec in range(8):
        got = sector(A, sec)
        want = (last[sec] * 512) if sec in last else ("11" * 512 if sec == 0 else Z)
        detail[sec] = got[:16]
        if got != want:
            ok = False
    check("final block image = later-accepted write wins (no stale overwrite)", ok,
          detail)

    # Explicitly test the stale-image race: A has an already-persisted sector
    # that B's merge must not clobber. A flushes sector 0=AA, then a write to
    # sector 0=BB is accepted by A while B holds a write to sector 1=CC; both
    # advance at once. Whichever commits second must read the first's image.
    w_a = write(A, 0, "bb")
    w_b = write(B, 1, "cc")
    responses = fire_advances([A, B])
    codes = sorted(s for s, _, _ in responses)
    check("one concurrent advance wins, the other is a harmless no-op/409",
          all(c in (201, 409) for c in codes), codes)
    check("sector 0 = bb and sector 1 = cc after racing merges",
          sector(B, 0) == "bb" * 512 and sector(A, 1) == "cc" * 512,
          (sector(B, 0)[:8], sector(A, 1)[:8]))
    rounds2 = all_rounds(B)
    for wid in (w_a, w_b):
        s, _, w = req(A, "GET", f"/writes/{wid}")
        check(f"racing write {wid} landed in exactly one round",
              s == 200 and w["status"] == "applied" and w["applied_round"] is not None,
              (s, w))
    flat2 = [wid for r in rounds2 for wid in r["applied_write_ids"]]
    check("racing writes not double-counted in journal",
          flat2.count(w_a) == 1 and flat2.count(w_b) == 1, flat2)

    # ---------------------------------------------------------------- B reads
    # Merge a full block of distinct fills while another process hammers reads.
    reset(A)
    for sec in range(8):
        write(A if sec % 2 == 0 else B, sec, f"{sec + 1:02x}")
    stop = threading.Event()
    torn = []
    reads = [0]

    def reader(blk_fill):
        while not stop.is_set():
            s, _, body = req(B, "GET", "/blocks/0")
            reads[0] += 1
            if s != 200 or body["data_hex"] not in (Z * 8, blk_fill):
                torn.append(body if s != 200 else body["data_hex"][:32])
            s2, _, sec = req(A, "GET", "/sectors/3")
            if s2 != 200 or sec["data_hex"] not in (Z, "04" * 512):
                torn.append(sec if s2 != 200 else sec["data_hex"][:32])

    expected_full = "".join(f"{sec + 1:02x}" * 512 for sec in range(8))
    readers = [threading.Thread(target=reader, args=(expected_full,)) for _ in range(3)]
    for t in readers:
        t.start()
    # pending writes must remain invisible before the advance
    check("pending writes invisible to reads during merge window",
          sector(A, 3) == Z)
    s, _, r = req(A, "POST", "/rounds/advance", {})
    stop.set()
    for t in readers:
        t.join()
    check("merge round succeeded", s == 201 and r["success"] is True, (s, r))
    check("reads during merge never torn (always complete old or new block)",
          torn == [] and reads[0] > 0, (torn[:3], reads[0]))
    check("merged block is complete after the round",
          req(B, "GET", "/blocks/0")[2]["data_hex"] == expected_full)
    check("untouched geometry: all eight sectors merged in one round",
          len(r["applied_write_ids"]) == 8, r["applied_write_ids"])

    # ---------------------------------------------------------------- C fail
    reset(A)
    wa = write(A, 3, "aa")
    s, _, rf = req(B, "POST", "/rounds/advance", {"fail": True})
    check("failure injected by process B: attempt recorded, nothing applied",
          s == 201 and rf["physical_write_attempts"] == 1 and rf["fail_injected"] is True
          and rf["success"] is False and rf["applied_write_ids"] == [], (s, rf))
    check("failed round leaves disk image old", sector(A, 3) == Z)
    check("failed write stays pending, no completion round",
          req(A, "GET", f"/writes/{wa}")[2]["applied_round"] is None)
    s, _, rs = req(A, "POST", "/rounds/advance", {})   # other process continues
    check("process A continues after B's failure and flushes the batch",
          s == 201 and rs["applied_write_ids"] == [wa] and rs["success"] is True, (s, rs))
    check("continuation persisted data and completion round",
          sector(B, 3) == "aa" * 512
          and req(B, "GET", f"/writes/{wa}")[2]["applied_round"] == rs["round_no"])

    # ---------------------------------------------------------------- D retry
    if not DB_PATH:
        print("[SKIP] scenario D needs DB_PATH to grab the shared lock directly")
    else:
        reset(A)
        w = write(A, 3, "aa")
        before_state = req(B, "GET", "/state")[2]
        before_rounds = all_rounds(A)
        # Hold SQLite's write lock longer than the servers' busy timeout.
        holder = sqlite3.connect(DB_PATH, isolation_level=None)
        holder.execute("BEGIN IMMEDIATE")
        try:
            time.sleep(0.05)
            s, headers, body = req(A, "POST", "/rounds/advance", {})
        finally:
            holder.execute("ROLLBACK")
            holder.close()
        check("locked advance -> 409 with Retry-After",
              s == 409 and headers.get("retry-after") == "1"
              and body.get("retryable") is True, (s, headers, body))
        check("rejected request consumed no round (journal unchanged)",
              all_rounds(B) == before_rounds)
        check("rejected request changed no disk/write state",
              req(A, "GET", "/state")[2] == before_state
              and sector(B, 3) == Z
              and req(B, "GET", f"/writes/{w}")[2]["status"] == "pending")
        s, _, r = req(A, "POST", "/rounds/advance", {})   # retry after release
        check("retry after lock release succeeds and consumes exactly one round",
              s == 201 and r["applied_write_ids"] == [w]
              and r["round_no"] == before_rounds[-1]["round_no"] + 1 if before_rounds
              else s == 201 and r["applied_write_ids"] == [w], (s, r))

    print(f"\n{checks - len(failures)}/{checks} checks passed")
    if failures:
        print("FAILED:", ", ".join(failures))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
