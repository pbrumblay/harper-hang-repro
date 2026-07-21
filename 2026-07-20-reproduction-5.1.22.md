# Historical harper@5.1.22 capture (2026-07-20)

> **Superseded conclusion:** this capture proves the write committed, but does not prove that
> Harper lost its completion. The harness watchdog ran 781,206 ms late, then blocked the client
> event loop while collecting diagnostics. It never recorded whether `fetch()` later received
> headers or completed its body. The report also incorrectly identifies Harper's `http` worker
> as the port 9935 Operations API handler; 5.1.22 runs that API on the main thread. A controlled
> one-row test reproduces selected observations—committed data, a completed server response, an
> established connection, and delayed high-level client settlement—by suspending only the
> client. It does not reproduce sustained volume, natural timer lateness, lag warnings, the
> thread snapshot, or permanent non-settlement. See
> [RERUN-INSTRUCTIONS.md](RERUN-INSTRUCTIONS.md).

## TL;DR

- Run 1 completed 100 million rows on `5.1.22` without a stall.
- Run 2's old classifier fired at 70.2 million rows, but its 90-second timer was approximately
  13 minutes late and then blocked the client event loop. It is not a confirmed Harper hang.
- All 1,000 target rows were present in the later query. The transaction had committed by then,
  but its state at the intended 90-second deadline is unknown; the old capture did not record
  native completion, Harper operation return, HTTP response finish, or client headers/body.
- The old classifier demonstrably admits a client-only false positive, but that does not identify
  the cause of this historical event. The separate Linux row-absent and original in-process
  reports have different test conditions and also remain unclassified. This capture cannot
  determine their `5.1.22` status or attribute a resolution to PR #1696.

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

## Run 2: historical classifier event, not a confirmed hang

- Start: `2026-07-20T05:37:27.623Z`
- Last clean checkpoint: `batch=70200` at `2026-07-20T06:39:00.754Z` (elapsed 3693.3s)
- Watchdog callback: `2026-07-20T06:53:34.202Z`, `batch=70245`,
  `total_rows_before_stall=70245000`, `stalled_for_ms=871206`. The observer ran 781,206 ms
  after its configured deadline, so the actual response state at 90 seconds is unknown.
- Diagnostics: [`repro-logs/stall-batch70245-1784530414286/`](repro-logs/stall-batch70245-1784530414286/)
- Harper's log contains `"JavaScript execution has taken too long and is not allowing proper
  event queue cycling..."`. That warning detects event-loop delay; process suspension is one
  possible cause, and the warning does not identify which request boundary was active.
- RocksDB's own stats (`hdb/database/data/LOG`): `Cumulative stall: 0.0 percent` throughout --
  same as the original findings, excluding RocksDB's recorded write-stall counters/mechanism.

## New findings

These facts were captured against the still-running process (pid 91881) after the old
watchdog fired. Their original causal interpretation is corrected below.

### 1. The stuck write actually committed -- all of it

Queried the table directly for the frozen batch's rows while the process was still "stuck":

```
search_by_hash on row-70245000, row-70245001, row-70245500, row-70245998, row-70245999
  -> all 5 found

search_by_conditions {batch: 70245}
  -> 1000 rows found (the complete batch)
```

**All 1,000 records of the target batch were in the table by this later query.** The RocksDB
transaction had committed in full by then. Its state at the intended 90-second deadline remains
unknown, and the query does not establish whether the server response finished or the separate
client received it.

Full detail: [`repro-logs/stall-batch70245-1784530414286/row-existence-check.txt`](repro-logs/stall-batch70245-1784530414286/row-existence-check.txt)

### 2. The captured Harper threads were idle

Attached `lldb` to the live process and dumped `thread backtrace all` -- all 21 threads,
not a statistical sample:

| Threads | State |
|---|---|
| Main thread | Idle in `kevent`/`uv_run` -- event loop has nothing queued |
| `DelayedTaskSchedulerWorker` | Idle, same |
| 4x `V8Worker` | Idle, blocked on empty V8 platform task queue |
| 4x `libuv-worker` | Idle, libuv's generic threadpool has nothing queued |
| 6x RocksDB `BGThreadWrapper` | Idle, RocksDB's own background compaction/flush pool has nothing queued |
| RocksDB `Timer` thread | Alive and ticking normally after the watchdog event |
| `InspectorIo`, `SignalInspector` | Idle (normal when inspector isn't active) |
| `http` worker thread | Idle in its own independent `uv_run`/`kevent` loop |

The original report incorrectly assigned port 9935 to the `http` worker. In Harper 5.1.22 the
Operations API on port 9935 runs on the main thread; the worker serves application HTTP on a
different port. Its idle stack is therefore unrelated to this request. The main-thread idle
snapshot is compatible with either a pending JavaScript Promise or a request that had already
completed before the separate client processed its response.

Full dump: [`repro-logs/stall-batch70245-1784530414286/lldb-thread-backtrace-all.txt`](repro-logs/stall-batch70245-1784530414286/lldb-thread-backtrace-all.txt)

### 3. `process._getActiveRequests()` returned zero

Attached the Node inspector (`kill -SIGUSR1 <pid>`) and, via the CDP `Runtime.evaluate`
protocol, queried `process._getActiveHandles()` / `process._getActiveRequests()` on **both**
the main thread's session and the `http` worker thread's session (discovered through the
`NodeWorker` inspector domain):

```
main thread:  activeHandleCount=5 (2 Sockets, 2 Servers, 1 MessagePort), activeRequestCount=0
http worker:  identical result, activeRequestCount=0
```

`_getActiveRequests()` returned zero in Harper. It does not enumerate a JavaScript Promise
await, an inbound HTTP request awaiting application completion, or the Undici request in the
separate harness process. The result therefore does not localize the missing observation.

Full detail: [`repro-logs/stall-batch70245-1784530414286/inspector-active-handles.txt`](repro-logs/stall-batch70245-1784530414286/inspector-active-handles.txt)

### What this establishes

- The target transaction committed atomically.
- Harper was idle when inspected much later.
- The server-side socket was still established, which is also normal for an Undici keepalive
  connection.

It does not distinguish transaction completion delivery, the Harper operation return, HTTP
response finish, or client-side receipt. Only Harper was captured; the harness PID and client
TCP queues were not. Attaching LLDB and running `sample` also suspend the target while taking
their snapshots, so their SIGSTOP state is diagnostic-tool induced.

## Relationship to PR #1696

[PR #1696](https://github.com/HarperFast/harper/pull/1696) (fixes
[#1695](https://github.com/HarperFast/harper/issues/1695)) is a real, merged, unrelated fix.
It addresses an `ERR_TRY_AGAIN` commit-retry bug specific to **`sourceApply`** (replication
apply) transactions, where the retry recommits the same stranded RocksDB transaction forever
because source-apply retries are deliberately uncapped ("replicated writes must never be
dropped"). Its own diagnostic signature is a periodic warning log every 40 retries
(`"Source-applied transaction N still in conflict after M retries"`) -- the transaction is
actively, visibly spinning.

The application ingest path is a plain in-process
`operation({operation: 'upsert', ...})` call with no `sourceApply` flag. PR #1696 therefore
does not directly match that path. However, this standalone capture is not proof that a
Harper-side failure remains in `5.1.22`. The sequential HTTP rerun can classify this standalone
path. The original in-process report needs an instrumented in-process caller, while the Linux
row-absent report needs its separate concurrency-four/CPU-quota conditions before either one's
`5.1.22` status can be determined.

The captured Harper process was manually stopped after the investigation; the PID and port in
the historical artifacts are no longer live.
