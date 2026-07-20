# Second reproduction: harper@5.1.22 (2026-07-20)

> **New evidence in this file, not in the main README:** direct proof the stuck write actually
> committed successfully, a full 21-thread native backtrace showing every thread in the process
> idle (including the HTTP worker thread that should be holding the response), and a live
> Node-inspector check showing zero pending libuv requests anywhere. Together these strongly
> confirm the bug is a **lost native completion signal**, not a deadlock, not lock contention,
> and not a slow/backed-up operation. See "New findings" below.

## TL;DR

- The bug from [README.md](README.md) **still reproduces on `harper@5.1.22`**, the version
  being considered for a cluster upgrade. It is unrelated to and unfixed by
  [PR #1696](https://github.com/HarperFast/harper/pull/1696) (`fix(storage): replay conflict
  retry on a fresh transaction after ERR_TRY_AGAIN`), which targets a different code path
  (`sourceApply`/replication transactions only -- see "Relationship to PR #1696" below).
- Two runs on the same day, same machine, same harper version: **run 1 completed cleanly**
  (100M rows, no stall) and **run 2 reproduced the hang** (at 70.2M rows). This is exactly the
  non-deterministic-but-reliable behavior documented in the original README -- a single clean
  run is not evidence of a fix.
- New diagnostics captured while the process was live prove the write **fully committed** and
  that **every thread in the process, including the one that should generate the HTTP
  response, is completely idle** -- not blocked on a lock, not computing, not queued. This is
  strong, direct evidence for the specific mechanism the original README's investigation
  section only speculated about: a dropped native (N-API/rocksdb-js) completion callback.

## Environment

Identical to the original README's environment except the Harper version:

- Harper: **5.1.22** (installed fresh via `npm install harper@5.1.22`; verified the published
  package's `resources/DatabaseTransaction.ts` contains PR #1696's fix -- `appendedAuditEntry`,
  the `ERR_TRY_AGAIN` fresh-transaction replay, "stranded snapshot" handling -- so this is
  confirmed to be a build that includes that fix)
- OS: macOS 26.5.1 (Darwin 25.5.0), arm64
- Node: v24.14.0
- `THREADS_COUNT`: 1
- Repro harness: same `repro.js` as the original, unmodified. `STALL_MS=90000
  TOTAL_BATCHES=100000` (100M row cap).

## Run 1: clean, no reproduction

- Start: `2026-07-20T03:23:29.791Z`
- End: `2026-07-20T04:52:04.192Z` (`completed_without_stall total_rows=100000000`)
- Duration: ~88.6 minutes, steady ~50ms/batch throughout, no slowdown.
- Result: **DID NOT REPRODUCE** within the 100M-row cap.

## Run 2: reproduced

- Start: `2026-07-20T05:37:27.623Z`
- Last clean checkpoint: `batch=70200` at `2026-07-20T06:39:00.754Z` (elapsed 3693.3s)
- Stall detected: `2026-07-20T06:53:34.202Z`, `batch=70245`, `total_rows_before_stall=70245000`,
  `stalled_for_ms=871206` (~14.5 min past the 90s detection threshold at time of capture --
  actual onset was ~`06:39:03Z`, consistent with the last clean checkpoint)
- Elapsed to stall onset: ~61.6 minutes / 70,245,000 cumulative rows
- Diagnostics: [`repro-logs/stall-batch70245-1784530414286/`](repro-logs/stall-batch70245-1784530414286/)
- Harper's own log repeats the same `"JavaScript execution has taken too long and is not
  allowing proper event queue cycling..."` warning documented in the original occurrences,
  then goes silent for that request specifically while other periodic/background log lines
  continue normally.
- RocksDB's own stats (`hdb/database/data/LOG`): `Cumulative stall: 0.0 percent` throughout --
  same as the original findings, ruling out RocksDB's own write-stall/backpressure mechanism.

## New findings

These were captured live against the still-running, still-stalled process (pid 91881) after
detection, and go further than any prior occurrence's diagnostics.

### 1. The stuck write actually committed -- all of it

Queried the table directly for the frozen batch's rows while the process was still "stuck":

```
search_by_hash on row-70245000, row-70245001, row-70245500, row-70245998, row-70245999
  -> all 5 found

search_by_conditions {batch: 70245}
  -> 1000 rows found (the complete batch)
```

**All 1,000 records of the "stuck" batch are in the table.** The RocksDB transaction
committed in full. Nothing was lost, nothing partial. This rules out "the write never
happens" or "the transaction is stuck mid-commit" as the failure mode -- the write finished;
only the response describing that success never made it back.

Full detail: [`repro-logs/stall-batch70245-1784530414286/row-existence-check.txt`](repro-logs/stall-batch70245-1784530414286/row-existence-check.txt)

### 2. Every thread in the process is idle -- including the HTTP worker thread

Attached `lldb` to the live process and dumped `thread backtrace all` -- all 21 threads,
not a statistical sample:

| Threads | State |
|---|---|
| Main thread | Idle in `kevent`/`uv_run` -- event loop has nothing queued |
| `DelayedTaskSchedulerWorker` | Idle, same |
| 4x `V8Worker` | Idle, blocked on empty V8 platform task queue |
| 4x `libuv-worker` | Idle, libuv's generic threadpool has nothing queued |
| 6x RocksDB `BGThreadWrapper` | Idle, RocksDB's own background compaction/flush pool has nothing queued |
| RocksDB `Timer` thread | Alive and ticking normally (confirmed via LOG entries after the stall) -- not affected |
| `InspectorIo`, `SignalInspector` | Idle (normal when inspector isn't active) |
| **`http` worker thread** | **Idle in its own independent `uv_run`/`kevent` loop -- nothing queued** |

The `http` thread is Harper's dedicated HTTP-handling worker (matches the `[http/1]` log
prefix) -- the one thread that should be holding or generating the response for the stuck
request. It has its own separate libuv event loop from the main thread, and that loop is
*also* completely empty. No thread anywhere is computing, and no thread is blocked waiting on
a lock held by another live thread -- there's simply nothing left running related to this
request, on any thread, in any pool.

Full dump: [`repro-logs/stall-batch70245-1784530414286/lldb-thread-backtrace-all.txt`](repro-logs/stall-batch70245-1784530414286/lldb-thread-backtrace-all.txt)

### 3. Zero pending requests at the libuv level, on any thread

Attached the Node inspector (`kill -SIGUSR1 <pid>`) and, via the CDP `Runtime.evaluate`
protocol, queried `process._getActiveHandles()` / `process._getActiveRequests()` on **both**
the main thread's session and the `http` worker thread's session (discovered through the
`NodeWorker` inspector domain):

```
main thread:  activeHandleCount=5 (2 Sockets, 2 Servers, 1 MessagePort -- all normal,
              long-lived), activeRequestCount=0
http worker:  identical result, activeRequestCount=0
```

Zero active requests, on both threads, over an hour after the stall began. `_getActiveRequests()`
tracks in-flight libuv write/connect/shutdown operations -- a value of 0 means libuv has no
record of any pending operation anywhere in the process, consistent with (2) above.

Full detail: [`repro-logs/stall-batch70245-1784530414286/inspector-active-handles.txt`](repro-logs/stall-batch70245-1784530414286/inspector-active-handles.txt)

### What this rules in and rules out

- **Ruled out:** stuck/never-completing write, lock contention, deadlock between live threads,
  a slow-but-progressing operation, RocksDB's own write-stall backpressure.
- **Ruled in, with direct evidence for the first time:** the write completes successfully, and
  *afterward*, nothing anywhere in the process -- no thread, no native thread pool, no libuv
  handle or request -- represents the response that was supposed to be generated for it. A
  suspended JS `await` on a promise that will never resolve is invisible to every tool used
  here (native stacks and libuv handles are both C-level constructs; a parked V8 coroutine is
  neither), which is exactly what you'd expect if the native completion callback that should
  resolve that promise was dropped after RocksDB's own bookkeeping for the operation was
  already torn down.

This directly and empirically confirms suggested investigation area #3 from the original
README: *"Whether `rocksdb-js`'s native N-API completion callback... can be dropped/lost under
sustained load."* It was a plausible theory before; it's now a strongly evidenced one.

## Relationship to PR #1696

[PR #1696](https://github.com/HarperFast/harper/pull/1696) (fixes
[#1695](https://github.com/HarperFast/harper/issues/1695)) is a real, merged, unrelated fix.
It addresses an `ERR_TRY_AGAIN` commit-retry bug specific to **`sourceApply`** (replication
apply) transactions, where the retry recommits the same stranded RocksDB transaction forever
because source-apply retries are deliberately uncapped ("replicated writes must never be
dropped"). Its own diagnostic signature is a periodic warning log every 40 retries
(`"Source-applied transaction N still in conflict after M retries"`) -- the transaction is
actively, visibly spinning.

This repro's ingest path (`packages/harper-data-loader/src/harper/inProcessWriter.ts` in the
RL ETL repo) is a plain in-process `operation({operation: 'upsert', ...})` call with no
`sourceApply` flag anywhere -- confirmed by reading the source directly. Its signature is the
opposite of #1695's: total silence, zero log output, zero CPU, nothing spinning. The two bugs
are different, and 5.1.22 (which does include the #1696 fix, confirmed by inspecting the
published package source) still reproduces this one.

## Process left running

Harper (pid 91881, this Mac, port 9935) was left running after the stall for live inspection
(per `repro.js`'s design) and has since been detached from (`lldb detach`, inspector session
ended via a second `SIGUSR1`). It has not been killed, in case further live investigation is
wanted. Query it directly:

```bash
curl -u admin:password -X POST http://127.0.0.1:9935 -H 'Content-Type: application/json' \
  -d '{"operation":"system_information"}'
```

Note: the inspector's HTTP listener on port 9229 may remain bound even after the debug
session ends -- a known Node limitation with signal-activated inspector sessions (it doesn't
fully unbind until process exit). No active debugger is attached.
