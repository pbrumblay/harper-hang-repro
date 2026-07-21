# Corrected issue #1785 rerun

The historical harness could not distinguish a Harper-side non-settlement from a response that
completed while the separate client was suspended. Its timer and synchronous diagnostics also
ran on the same event loop as `fetch()`.

The repaired harness uses a separate deadline controller, correlates client and server stages
with `X-Repro-Id`, records timer lateness and late settlement, and checks attempt-specific row
values during the deadline capture. Harper writes its logs directly to a file descriptor, so suspending the
client cannot backpressure the server through a harness-owned pipe.

The external controller protects against work isolated to the client process. System sleep or
process-group suspension can still delay both processes; always inspect `latenessMs`.

## Prerequisites

From a clean checkout:

```sh
npm ci
```

Run on macOS or Linux with Node.js 24. `ps` is required for the process snapshot. `lsof` plus
`netstat` (macOS) or `ss` (Linux) provide the optional socket details; unavailable commands are
recorded as capture errors rather than terminating the run.

Native `registryStatus()` capture is disabled by default. In rocksdb-js `2.3.0`, that function
reads transaction and closable maps without their mutex, so calling it during the suspected race
can itself perturb the process. Use `REGISTRY_STATUS_CAPTURE=1` only with a build where that read
has been synchronized, and set `REGISTRY_STATUS_MODULE` to the absolute path of that exact
rocksdb-js package. When enabled, the harness waits for its request-specific snapshot before
issuing the diagnostic row query; requiring an explicit path prevents a custom Harper run from
accidentally inspecting the harness checkout's different addon instance.

`ASYNC_HOOK_TRACE=1` can be used independently of registry capture. It adds stack-capturing
overhead and writes `harper-diagnostics.json` at a deadline. Its `active` list covers only the
Node isolate receiving the signal, so it cannot exclude work owned by another worker.

## Fast validation: exercise the old false-positive capability

This positive control sends one row, synchronously stops only the fetch client after its POST
body is sent, lets Harper finish, and uses the pre-armed controller to resume the client after the
deadline. Use a fresh run directory and a free port:

```sh
REPRO_CONTROL_DIR="$(mktemp -d "${TMPDIR:-/tmp}/harper-1785-control.XXXXXX")"
ROOTPATH="$REPRO_CONTROL_DIR/hdb" \
ISOLATED_HOME="$REPRO_CONTROL_DIR/home" \
LOG_DIR="$REPRO_CONTROL_DIR/logs" \
OPERATIONSAPI_NETWORK_PORT=19935 \
STALL_MS=1500 \
STALL_CONFIRM_MS=2500 \
SUSPEND_CLIENT_AFTER_BODY_MS=3500 \
BATCH_SIZE=1 \
TOTAL_BATCHES=1 \
node repro.js
```

Expected result: `progress.log` contains `DEADLINE_EXCEEDED_BUT_SETTLED`, and the terminal ends
with `NO REQUEST STALL`.

Verify the correlated files show:

- `http_server_response_finish` before `deadline_fired`;
- `fetch_headers_received` and `fetch_body_text_complete` after `client_resumed`;
- `row-probe.json` with `matchesExpectedAttempt: true`;
- `registry-status-skipped.txt` for the default non-perturbing run.

This demonstrates that the old classifier admitted a client-only false positive and validates
the repaired boundary capture. It does not prove client suspension caused either historical
standalone event.

## Sequential HTTP rerun

Use another fresh directory and free port:

```sh
REPRO_LONG_DIR="$(mktemp -d "${TMPDIR:-/tmp}/harper-1785-long.XXXXXX")"
ROOTPATH="$REPRO_LONG_DIR/hdb" \
ISOLATED_HOME="$REPRO_LONG_DIR/home" \
LOG_DIR="$REPRO_LONG_DIR/logs" \
OPERATIONSAPI_NETWORK_PORT=19936 \
STALL_MS=90000 \
TOTAL_BATCHES=100000 \
node repro.js
```

`START_BATCH` defaults to zero. When deliberately resuming a retained root, set it to the first
never-written batch index. `TOTAL_BATCHES` is the exclusive final batch index, not the number of
additional batches. Fresh roots are strongly preferred because each probe compares `run_id` and
`updated_at` from the current attempt.

Do not deliberately suspend either process during the long run. If the request remains
unsettled past the deadline and confirmation interval, the harness prints
`REQUEST_STALL_CAPTURED` and leaves the client, Harper, and watchdog alive for late-settlement
inspection. That label is neutral: classify the correlated boundaries before calling it a Harper
reproduction. Press Ctrl-C once to perform managed cleanup of all three processes.

Retain:

- `client-boundaries.jsonl`
- `server-boundaries.jsonl`
- `watchdog-boundaries.jsonl`
- the matching `deadline-*` directory, including `row-probe.json`
- `harper.log` and `progress.log`
- `harper-diagnostics.json` when async-hook or synchronized registry capture was explicitly used

## Boundary interpretation

Assuming a `preload_started` event whose `pid` matches `deadline.harperPid` exists and the trace
files are intact:

- no Harper request start: client/request-send path;
- request start but no server response finish: Harper operation/commit/response path;
- server response finish but no Undici headers: socket/client path;
- Undici headers but no body-framing completion: response-body/socket path;
- decoded client body complete followed by a stall classification: classifier defect.

HTTP `finish` means the server handed the response to the operating system; it does not prove the
separate client received it. Likewise, row visibility proves that attempt's values became
queryable, not which later completion boundary ran.

This sequential HTTP command addresses only the standalone path. The original in-process report
needs an instrumented in-process caller. The Linux row-absent report used concurrency four plus a
CPU quota and needs a separate test preserving those conditions.

For targeted follow-ups, `ACCEPT_ENCODING=identity` bypasses response compression and
`CONNECTION_CLOSE=1` disables connection reuse. Change one factor at a time after the baseline
run.
