# Investigation harness for reported sustained bulk-`upsert` stalls

> **Investigation correction:** the historical standalone macOS captures do not prove a Harper
> or rocksdb-js hang. Their 90-second watchdogs ran roughly 13–14 minutes late, then collected
> synchronous diagnostics on the same event loop as `fetch()`. The harness never recorded
> whether the request settled afterward. A controlled one-row test now demonstrates that a
> client-only suspension can produce the committed-row, idle-server, established-connection,
> and delayed-client observations while Harper completes normally. That establishes a
> false-positive capability in the old classifier; it does not establish what caused either
> historical event.

## Current status

The evidence contains distinct lifecycle signatures that should not be merged:

- in the macOS `5.1.22` standalone event, all 1,000 target rows were present when queried later,
  but no server-response or client-receipt boundary was captured;
- a Linux throttled report said its target row was absent;
- the original application report used an in-process caller rather than the standalone HTTP
  client and needs instrumentation in that path.

The repaired harness has passed its controlled low-volume classification tests and has not yet
confirmed a Harper failure. One historical `5.1.22` run completed exactly 100 million rows, and
repeated attempts have processed more than 100 million rows cumulatively without a confirmed
Harper failure. Those high-volume attempts predate the final repaired harness, so a comparable
corrected rerun is still required.

## Reported application case

The original report involved a long-lived Harper `5.1.15` process ingesting roughly 50–60
million JSONL rows. A custom component called the in-process
`operation({ operation: 'upsert', ... })` API with batches of approximately 1,000 records,
sequentially and without concurrent writers. Three operations were reported as not returning,
with later occurrences appearing sooner in the same process lifetime.

The retained diagnostics establish useful symptoms, but not a completion boundary:

- an application status record remained `running` and its same-worker 300-second timer did not
  fire; because that timer shared the execution context being observed, timer starvation or
  suspension cannot be excluded;
- unrelated lightweight requests continued to succeed, excluding a process-wide outage but not
  a localized worker/request failure;
- a process/thread `sample` showed idle threads, but that diagnostic suspends the target while
  capturing it;
- RocksDB reported zero through its write-stall counters, excluding that specific recorded
  backpressure mechanism, not every native or transaction-completion failure;
- the event-loop-lag warning reports delayed event-loop cycling and is not evidence that
  JavaScript was actively executing for the full interval.

## Why the historical standalone events are unclassified

The old harness combined `await fetch()` and `await response.text()` into one opaque Promise. Its
timer then performed blocking diagnostics on that same client event loop and returned without
logging late settlement. It captured only Harper's process, not the separate client process or
the client's TCP queues.

Consequently, a committed row plus an idle Harper snapshot fits multiple boundaries:

1. native commit completion was not delivered;
2. Harper lost or delayed the result above rocksdb-js;
3. Harper finished the HTTP response but the socket/client had not delivered it to `fetch()`;
4. the client received it after the old watchdog had already classified the request.

See [the historical `5.1.22` report](2026-07-20-reproduction-5.1.22.md) for the retained facts and
their corrected limits.

## What the repaired harness changes

- An external controller owns deadlines and diagnostics. Work isolated to the fetch client can
  no longer delay its own watchdog; system-wide suspension can still delay both processes, so
  actual timer lateness is always recorded.
- Every request carries an `X-Repro-Id` shared by client and server boundary logs.
- Client logs separate request creation, body sent, headers received, wire framing complete,
  decoded text complete, rejection, and late settlement.
- A Harper preload logs request start plus response finish, close, and error.
- Harper stdout/stderr go directly to a file descriptor, so suspending the client cannot fill a
  pipe and backpressure Harper.
- Deadline captures include both PIDs, both TCP endpoints, platform TCP queues, and a second
  request that checks attempt-specific `run_id` and `updated_at` values for the target keys.
- The deterministic control pre-arms an independent resume, then synchronously stops only the
  client in the request-body-sent callback.
- A request unresolved past the threshold is reported neutrally. It is not called a Harper
  reproduction until the correlated boundaries are classified.

Global stack-capturing `async_hooks` instrumentation is opt-in (`ASYNC_HOOK_TRACE=1`). Native
`registryStatus()` capture is also disabled by default: rocksdb-js `2.3.0` reads its transaction
and closable maps without their mutex, so invoking it during the suspected race could perturb
the process. `REGISTRY_STATUS_CAPTURE=1` is intended only for a rocksdb-js build where that
diagnostic read has been synchronized. When enabled, its request-specific acknowledgement is
captured before the row probe is issued. `REGISTRY_STATUS_MODULE` must be the absolute path to
that exact synchronized rocksdb-js build so the preload cannot inspect a different npm install.
The signal snapshot's `active` list is isolate-local; it must not be used to rule out work owned
by another Node worker.

## Interpreting a capture

Use the last correlated stage rather than the elapsed time alone:

- no Harper request start: client/request-send path;
- request start but no server response finish: Harper operation/commit/response path;
- server response finish but no Undici headers: socket/client path;
- Undici headers but no body-framing completion: response-body/socket path;
- decoded client body complete followed by a stall classification: classifier defect.

Node's HTTP `finish` event means the response was handed to the operating system; it does not
prove the separate client received it. The interpretation also assumes a `preload_started` event
whose `pid` matches `deadline.harperPid` is present and the trace files are intact.

## Related changes

- Harper PR [#1696](https://github.com/HarperFast/harper/pull/1696) fixed an
  `ERR_TRY_AGAIN`/replication retry spin with a different signature and code path.
- rocksdb-js PR [#710](https://github.com/HarperFast/rocksdb-js/pull/710) corrects transaction
  reset/log publication around `TryAgain`; it does not directly explain a missing response after
  the target batch is already committed.
- rocksdb-js PR [#694](https://github.com/HarperFast/rocksdb-js/pull/694) replaces the implicated
  async-work commit path with a dedicated commit thread and TSFN delivery. It remains a useful
  A/B candidate, not a proven fix for this report.

A generic Harper-side timeout/retry is not a safe fix. Once commit outcome is unknown, retrying
can duplicate transaction-log or change-feed effects. Further work should first identify the
last completed boundary.

## Run

Install the pinned dependency from a clean checkout:

```sh
npm ci
```

Then follow [RERUN-INSTRUCTIONS.md](RERUN-INSTRUCTIONS.md). The historical `repro-logs/stall-*`
directories remain evidence from the superseded classifier and should not be interpreted using
the repaired harness's stage names.
