#!/usr/bin/env python3
"""End-to-end drill against a running disk-drill service (stdlib only).

Covers the required self-test flow:
  1. submit one write, advance one round, submit another write to the SAME block;
  2. injected write failure -> block unchanged, requests stay pending, later
     rounds continue and flush them;
  3. reads only ever expose persisted data;
  4. per-write completion round and per-round physical write attempt counts.

Usage: BASE_URL=http://127.0.0.1:8000 python3 scripts/selftest.py
"""
import json
import os
import sys
import urllib.error
import urllib.request

BASE = os.environ.get("BASE_URL", "http://127.0.0.1:8000")

checks = 0
failures = []


def req(method, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    r = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(r, timeout=10) as resp:
            raw = resp.read()
            return resp.status, _maybe_json(raw)
    except urllib.error.HTTPError as e:
        return e.code, _maybe_json(e.read())


def _maybe_json(raw):
    if not raw:
        return None
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return raw[:200].decode(errors="replace")


def check(name, cond, detail=""):
    global checks
    checks += 1
    ok = bool(cond)
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + ("" if ok else f"  got: {detail}"))
    if not ok:
        failures.append(name)


def sector_hex(lba):
    status, body = req("GET", f"/sectors/{lba}")
    assert status == 200, f"read sector {lba} failed: {status} {body}"
    return body["data_hex"]


Z = "00" * 512  # zeroed sector


def main():
    # docs are served (the manual self-test entry point)
    status, _ = req("GET", "/docs")
    check("GET /docs serves Swagger UI", status == 200, status)
    status, _ = req("GET", "/openapi.json")
    check("GET /openapi.json", status == 200, status)

    req("POST", "/reset")

    # --- scenario A: submit -> advance -> same-block submit -> fail -> retry
    check("fresh disk: sector 3 reads zeros", sector_hex(3) == Z)

    s, w1 = req("POST", "/writes", {"lba": 3, "fill": "aa"})
    check("write #1 accepted (lba 3, block 0, pending)",
          s == 201 and w1["id"] == 1 and w1["block_no"] == 0 and w1["status"] == "pending", (s, w1))

    check("pending write invisible to reads", sector_hex(3) == Z)

    s, r1 = req("POST", "/rounds/advance", {})
    check("round 1: 1 physical attempt on block 0, applied [1]",
          s == 201 and r1["round_no"] == 1 and r1["physical_write_attempts"] == 1
          and r1["block_no"] == 0 and r1["success"] is True and r1["applied_write_ids"] == [1], (s, r1))
    check("after round 1: sector 3 = 0xaa..", sector_hex(3) == "aa" * 512)

    s, w2 = req("POST", "/writes", {"lba": 5, "fill": "bb"})
    check("write #2 accepted, same block 0", s == 201 and w2["id"] == 2 and w2["block_no"] == 0, (s, w2))
    s, w3 = req("POST", "/writes", {"lba": 3, "fill": "cc"})
    check("write #3 accepted, same block 0 (same LBA as #1)", s == 201 and w3["id"] == 3, (s, w3))

    s, r2 = req("POST", "/rounds/advance", {"fail": True})
    check("round 2: injected failure -> attempt recorded, success false, nothing applied",
          s == 201 and r2["physical_write_attempts"] == 1 and r2["fail_injected"] is True
          and r2["success"] is False and r2["applied_write_ids"] == [], (s, r2))
    check("failed round: sector 3 still 0xaa.. (old image)", sector_hex(3) == "aa" * 512)
    check("failed round: sector 5 still zeros", sector_hex(5) == Z)
    s, w2q = req("GET", "/writes/2")
    check("write #2 still pending after failure, no completion round",
          s == 200 and w2q["status"] == "pending" and w2q["applied_round"] is None, (s, w2q))

    s, r3 = req("POST", "/rounds/advance", {})
    check("round 3: retry flushes [2,3] in acceptance order",
          s == 201 and r3["success"] is True and r3["applied_write_ids"] == [2, 3], (s, r3))
    check("sector 3 = 0xcc.. (later accepted write wins)", sector_hex(3) == "cc" * 512)
    check("sector 5 = 0xbb..", sector_hex(5) == "bb" * 512)
    check("sector 4 untouched (other bytes as before)", sector_hex(4) == Z)

    s, w3q = req("GET", "/writes/3")
    check("write #3 completed in round 3 (query by number)",
          s == 200 and w3q["status"] == "applied" and w3q["applied_round"] == 3, (s, w3q))

    # --- scenario B: idle round to merge, one block per round
    s, w4 = req("POST", "/writes", {"lba": 1, "fill": "dd"})
    s, r4 = req("POST", "/rounds/advance", {"idle": True})
    check("round 4: idle -> 0 physical attempts",
          s == 201 and r4["physical_write_attempts"] == 0 and r4["success"] is None, (s, r4))
    s, w5 = req("POST", "/writes", {"lba": 2, "fill": "ee"})   # same block 0, arrives during idle
    s, w6 = req("POST", "/writes", {"lba": 100, "fill": "ff"})  # different block 12

    s, r5 = req("POST", "/rounds/advance", {})
    check("round 5: single attempt flushes block 0 writes [4,5]; block 12 waits",
          s == 201 and r5["applied_write_ids"] == [4, 5] and r5["pending_writes_after"] == 1, (s, r5))
    check("sector 1 = 0xdd.., sector 2 = 0xee..",
          sector_hex(1) == "dd" * 512 and sector_hex(2) == "ee" * 512)
    check("sector 100 still zeros (other block not attempted this round)", sector_hex(100) == Z)

    s, r6 = req("POST", "/rounds/advance", {})
    check("round 6: block 12 flushed", s == 201 and r6["block_no"] == 12
          and r6["applied_write_ids"] == [6], (s, r6))
    check("sector 100 = 0xff..", sector_hex(100) == "ff" * 512)

    s, w6q = req("GET", "/writes/6")
    check("write #6 completed in round 6", s == 200 and w6q["applied_round"] == 6, (s, w6q))

    # --- journal: per-round physical write attempt counts
    s, rounds = req("GET", "/rounds")
    attempts = [r["physical_write_attempts"] for r in rounds]
    successes = [r["success"] for r in rounds]
    check("per-round attempts = [1,1,1,0,1,1]", attempts == [1, 1, 1, 0, 1, 1], attempts)
    check("per-round success = [T,F,T,null,T,T]",
          successes == [True, False, True, None, True, True], successes)

    # --- validation / edge cases (must not disturb state)
    s, _ = req("GET", "/writes/999")
    check("unknown write number -> 404", s == 404, s)
    s, _ = req("POST", "/writes", {"lba": 3})
    check("missing payload -> 422", s == 422, s)
    s, _ = req("POST", "/writes", {"lba": 3, "fill": "zz"})
    check("bad hex fill -> 422", s == 422, s)
    s, _ = req("POST", "/writes", {"lba": 3, "fill": "aa", "data_hex": "00" * 512})
    check("both fill and data_hex -> 422", s == 422, s)
    s, _ = req("POST", "/writes", {"lba": 10 ** 6, "fill": "aa"})
    check("lba out of range -> 400", s == 400, s)
    s, _ = req("POST", "/rounds/advance", {"idle": True, "fail": True})
    check("idle+fail combo -> 400", s == 400, s)
    s, _ = req("GET", "/sectors/511")
    check("last sector (511) readable", s == 200, s)
    s, _ = req("GET", "/sectors/512")
    check("sector 512 out of range -> 400", s == 400, s)

    s, st = req("GET", "/state")
    check("final state: round 6, no pending writes",
          s == 200 and st["current_round"] == 6 and st["pending_writes"] == 0, (s, st))

    print(f"\n{checks - len(failures)}/{checks} checks passed")
    if failures:
        print("FAILED:", ", ".join(failures))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
