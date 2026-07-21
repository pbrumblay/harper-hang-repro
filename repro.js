#!/usr/bin/env node
'use strict';

/**
 * Standalone repro for a Harper ingest hang under sustained sequential bulk upserts.
 *
 * Symptom (observed against harper@5.1.15 running as an in-process component,
 * ingesting ~50-60M JSONL rows via `operation({ operation: 'upsert', ... })`
 * batches of ~1000 records, applied sequentially/awaited -- not concurrent):
 *   - After anywhere from ~1M to ~40M cumulative row-writes in a long-lived
 *     process, ONE upsert batch's request simply never returns: no response,
 *     no error, no timeout.
 *   - The Harper process is otherwise idle (0% CPU, threads parked on
 *     kevent/condvar) -- not busy, not deadlocked in a spin. Lightweight
 *     concurrent requests (status polls) continue to succeed normally.
 *   - Recurs on retry against the same long-lived process, each time landing
 *     sooner than the last (worsening, not random).
 *   - No error surfaces in Harper's log; "JavaScript execution has taken too
 *     long..." watchdog warnings appear around the stall window.
 *
 * This harness reproduces the same *shape* of load (sustained, sequential,
 * large-batch upserts to one table via the plain Operations API -- no private
 * application code involved) against the pinned Harper version and captures
 * correlated diagnostics when a request crosses its deadline.
 *
 * Usage:
 *   node repro.js
 *
 * Env overrides:
 *   HARPER_CMD              default: ./node_modules/.bin/harper
 *   ROOTPATH                default: ./hdb  (isolated -- do not reuse another instance's data)
 *   OPERATIONSAPI_NETWORK_PORT  default: 9935
 *   BATCH_SIZE               default: 1000   (matches FEED_INGEST_UPSERT_CHUNK default in the real pipeline)
 *   TOTAL_BATCHES             default: 200000 (200M rows cap -- stop if we get this far without a hang)
 *   STALL_MS                  default: 90000 (report a hang if one batch takes longer than this)
 *   STALL_CONFIRM_MS          default: 5000 (grace period after the external deadline)
 *   STARTUP_WAIT_MS           default: 8000
 *   LOG_DIR                   default: ./repro-logs
 *   ACCEPT_ENCODING           unset uses fetch default; use identity to bypass response compression
 *   CONNECTION_CLOSE          set to 1 to disable fetch connection reuse
 *   BOUNDARY_TRACE            default: 1; set to 0 to disable correlated JSONL traces
 *   ASYNC_HOOK_TRACE          default: 0; set to 1 for stack-capturing async_hooks diagnostics
 *   REGISTRY_STATUS_CAPTURE   default: 0; opt-in only (unsafe with the bundled rocksdb-js 2.3.0)
 *   REGISTRY_STATUS_MODULE    absolute path to a synchronized rocksdb-js build; required above
 *   SUSPEND_CLIENT_AFTER_BODY_MS
 *                              test seam: SIGSTOP only the client after its POST body is sent
 *   SUSPEND_CLIENT_BATCH      batch to suspend; defaults to START_BATCH
 */

const fs = require('node:fs');
const path = require('node:path');
const { spawn } = require('node:child_process');
const diagnosticsChannel = require('node:diagnostics_channel');

const HARPER_CMD = process.env.HARPER_CMD || './node_modules/.bin/harper';
const ROOTPATH = path.resolve(process.env.ROOTPATH || './hdb');
const PORT = Number(process.env.OPERATIONSAPI_NETWORK_PORT || 9935);
const ENDPOINT = `http://127.0.0.1:${PORT}`;
const USERNAME = 'admin';
const PASSWORD = 'password';
const DATABASE = 'data';
const TABLE = 'BulkHangRepro';

const BATCH_SIZE = Number(process.env.BATCH_SIZE || 1000);
const TOTAL_BATCHES = Number(process.env.TOTAL_BATCHES || 200_000);
const START_BATCH = Number(process.env.START_BATCH || 0);
const STALL_MS = Number(process.env.STALL_MS || 90_000);
const STALL_CONFIRM_MS = Number(process.env.STALL_CONFIRM_MS || 5000);
const STARTUP_WAIT_MS = Number(process.env.STARTUP_WAIT_MS || 8000);
const LOG_DIR = path.resolve(process.env.LOG_DIR || './repro-logs');
const ACCEPT_ENCODING = process.env.ACCEPT_ENCODING;
const CONNECTION_CLOSE = process.env.CONNECTION_CLOSE === '1';
const BOUNDARY_TRACE = process.env.BOUNDARY_TRACE !== '0';
const ASYNC_HOOK_TRACE = process.env.ASYNC_HOOK_TRACE === '1';
const REGISTRY_STATUS_CAPTURE = process.env.REGISTRY_STATUS_CAPTURE === '1';
const REGISTRY_STATUS_MODULE = process.env.REGISTRY_STATUS_MODULE;
const SUSPEND_CLIENT_AFTER_BODY_MS = Number(process.env.SUSPEND_CLIENT_AFTER_BODY_MS || 0);
const SUSPEND_CLIENT_BATCH = Number(process.env.SUSPEND_CLIENT_BATCH || START_BATCH);
const RUN_ID = `${process.pid}-${Date.now()}`;

// `harper install` tracks a single canonical install via a boot-properties file under
// $HOME/.harperdb, keyed off the OS user -- NOT scoped by --ROOTPATH. Without isolating
// $HOME, this repro's install collides with any other harper install on this machine
// (it did, against the ralph-lauren-digital-composable dev instance).
const ISOLATED_HOME = path.resolve(process.env.ISOLATED_HOME || './home');
const diagnosticsPreload = path.resolve(__dirname, 'diagnostics-preload.cjs');
const watchdogPath = path.resolve(__dirname, 'watchdog.cjs');
const clientBoundaryLogPath = path.join(LOG_DIR, 'client-boundaries.jsonl');
const serverBoundaryLogPath = path.join(LOG_DIR, 'server-boundaries.jsonl');
const controllerLogPath = path.join(LOG_DIR, 'watchdog-boundaries.jsonl');
const diagnosticsRequestPath = path.join(LOG_DIR, 'diagnostics-request.json');
const nodeOptions = process.env.DIAGNOSTICS_PRELOAD === '0'
	? process.env.NODE_OPTIONS
	: [process.env.NODE_OPTIONS, `--require=${diagnosticsPreload}`].filter(Boolean).join(' ');
// The installer is a separate lifecycle from the Harper server under test. Keep the
// caller's environment, but do not inject server-only diagnostic hooks into it.
const installEnv = {
	...process.env,
	ROOTPATH,
	OPERATIONSAPI_NETWORK_PORT: String(PORT),
	HOME: ISOLATED_HOME,
};
const childEnv = {
	...process.env,
	ROOTPATH,
	OPERATIONSAPI_NETWORK_PORT: String(PORT),
	HOME: ISOLATED_HOME,
	ISSUE_1785_RUN_ID: RUN_ID,
	ISSUE_1785_SERVER_BOUNDARY_LOG: BOUNDARY_TRACE ? serverBoundaryLogPath : '',
	ISSUE_1785_DIAGNOSTICS_DIR: LOG_DIR,
	ISSUE_1785_DIAGNOSTICS_REQUEST: diagnosticsRequestPath,
	ISSUE_1785_ASYNC_HOOK_TRACE: ASYNC_HOOK_TRACE ? '1' : '0',
	ISSUE_1785_REGISTRY_STATUS_CAPTURE: REGISTRY_STATUS_CAPTURE ? '1' : '0',
	ISSUE_1785_REGISTRY_STATUS_MODULE: REGISTRY_STATUS_MODULE || '',
	...(nodeOptions ? { NODE_OPTIONS: nodeOptions } : {}),
};

const harperLogPath = path.join(LOG_DIR, 'harper.log');
const progressLogPath = path.join(LOG_DIR, 'progress.log');

let harperProcess = null;
let installerProcess = null;
let watchdogProcess = null;
let shuttingDown = false;
let watchdogFailure = null;
let clientBoundaryFd = null;
let activeClientRequest = null;
let suspensionRequested = false;
let cleanupPromise = null;
const deadlineWaiters = new Map();
const captureWaiters = new Map();
const suspensionReadyWaiters = new Map();
const settlementWaiters = new Map();
const observedDeadlines = new Set();
const intentionalWatchdogShutdowns = new WeakSet();

function clientBoundary(stage, fields = {}) {
	if (!BOUNDARY_TRACE) return;
	if (clientBoundaryFd === null) {
		fs.mkdirSync(LOG_DIR, { recursive: true });
		clientBoundaryFd = fs.openSync(clientBoundaryLogPath, 'a');
	}
	fs.writeSync(
		clientBoundaryFd,
		`${JSON.stringify({
			at: new Date().toISOString(),
			monotonicNs: process.hrtime.bigint().toString(),
			runId: RUN_ID,
			pid: process.pid,
			stage,
			...fields,
		})}\n`
	);
}

function failWatchdog(error) {
	watchdogFailure = error;
	clientBoundary('watchdog_failure', { error: error.stack || String(error) });
	for (const waiter of deadlineWaiters.values()) waiter.reject(error);
	deadlineWaiters.clear();
	for (const waiter of captureWaiters.values()) {
		waiter.resolve({ type: 'capture_error', error: error.stack || String(error) });
	}
	captureWaiters.clear();
	observedDeadlines.clear();
	for (const waiter of suspensionReadyWaiters.values()) waiter.reject(error);
	suspensionReadyWaiters.clear();
	for (const waiter of settlementWaiters.values()) waiter.reject(error);
	settlementWaiters.clear();
}

function startWatchdog() {
	watchdogFailure = null;
	watchdogProcess = spawn(process.execPath, [watchdogPath], {
		stdio: ['ignore', 'inherit', 'inherit', 'ipc'],
	});
	const child = watchdogProcess;
	watchdogProcess.on('message', (message) => {
		if (!message || typeof message !== 'object') return;
		clientBoundary(`watchdog_${message.type}`, message);
		if (message.type === 'deadline') {
			observedDeadlines.add(message.requestId);
			deadlineWaiters.get(message.requestId)?.resolve(message);
		} else if (message.type === 'capture_complete' || message.type === 'capture_error') {
			captureWaiters.get(message.requestId)?.resolve(message);
			captureWaiters.delete(message.requestId);
			observedDeadlines.delete(message.requestId);
		} else if (message.type === 'suspend_ready') {
			const waiter = suspensionReadyWaiters.get(message.requestId);
			if (waiter) {
				suspensionReadyWaiters.delete(message.requestId);
				waiter.resolve(message);
			}
		} else if (message.type === 'suspend_error') {
			const waiter = suspensionReadyWaiters.get(message.requestId);
			if (waiter) {
				suspensionReadyWaiters.delete(message.requestId);
				waiter.reject(new Error(message.error || 'Unable to prepare client suspension'));
			}
		} else if (message.type === 'settled_ack') {
			const waiter = settlementWaiters.get(message.requestId);
			if (waiter) {
				settlementWaiters.delete(message.requestId);
				waiter.resolve(message);
			}
		}
	});
	watchdogProcess.on('error', (error) => {
		if (!intentionalWatchdogShutdowns.has(child)) failWatchdog(error);
	});
	watchdogProcess.on('exit', (code, signal) => {
		clientBoundary('watchdog_exit', { code, signal });
		const intentional = intentionalWatchdogShutdowns.has(child);
		if (watchdogProcess === child) watchdogProcess = null;
		if (!intentional) {
			failWatchdog(new Error(`External watchdog exited unexpectedly (code=${code}, signal=${signal})`));
		}
	});
	return new Promise((resolve, reject) => {
		child.once('spawn', resolve);
		child.once('error', reject);
	});
}

function sendWatchdog(message) {
	return new Promise((resolve, reject) => {
		if (shuttingDown || (watchdogProcess && intentionalWatchdogShutdowns.has(watchdogProcess))) {
			resolve();
			return;
		}
		if (watchdogFailure) {
			reject(watchdogFailure);
			return;
		}
		const child = watchdogProcess;
		if (!child?.connected) {
			const error = new Error('External watchdog IPC is not connected');
			failWatchdog(error);
			reject(error);
			return;
		}
		child.send(message, (error) => {
			if (error) {
				failWatchdog(error);
				reject(error);
			} else {
				resolve();
			}
		});
	});
}

function armWatchdog(requestId, startedAt, expectedRecords) {
	let resolveDeadline;
	let rejectDeadline;
	let resolveCapture;
	const deadlinePromise = new Promise((resolve, reject) => {
		resolveDeadline = resolve;
		rejectDeadline = reject;
	});
	const capturePromise = new Promise((resolve) => {
		resolveCapture = resolve;
	});
	deadlineWaiters.set(requestId, { resolve: resolveDeadline, reject: rejectDeadline });
	captureWaiters.set(requestId, { resolve: resolveCapture });
	void sendWatchdog({
		type: 'arm',
		requestId,
		clientPid: process.pid,
		harperPid: harperProcess.pid,
		startedAt,
		dueAt: startedAt + STALL_MS,
		logDir: LOG_DIR,
		controllerLogPath: BOUNDARY_TRACE ? controllerLogPath : undefined,
		diagnosticsSignalEnabled:
			process.env.DIAGNOSTICS_PRELOAD !== '0' && (REGISTRY_STATUS_CAPTURE || ASYNC_HOOK_TRACE),
		registryStatusEnabled: REGISTRY_STATUS_CAPTURE,
		diagnosticsRequestPath,
		probe: {
			endpoint: ENDPOINT,
			username: USERNAME,
			password: PASSWORD,
			database: DATABASE,
			table: TABLE,
			expected: expectedRecords,
		},
	}).catch((error) => {
		rejectDeadline(error);
		resolveCapture({ type: 'capture_error', requestId, error: error.stack || String(error) });
	});
	return { deadlinePromise, capturePromise };
}

async function settleWatchdog(requestId, outcome, acknowledge = false) {
	deadlineWaiters.delete(requestId);
	if (!observedDeadlines.has(requestId) && !acknowledge) captureWaiters.delete(requestId);
	let acknowledgementPromise;
	if (acknowledge) {
		acknowledgementPromise = new Promise((resolve, reject) => {
			const timer = setTimeout(() => {
				settlementWaiters.delete(requestId);
				reject(new Error(`Timed out waiting for watchdog settlement acknowledgement: ${requestId}`));
			}, 20_000);
			settlementWaiters.set(requestId, {
				resolve(value) {
					clearTimeout(timer);
					resolve(value);
				},
				reject(error) {
					clearTimeout(timer);
					reject(error);
				},
			});
		});
	}
	const sendPromise = sendWatchdog({
		type: 'settled',
		requestId,
		outcome,
		settledAt: Date.now(),
		acknowledge,
	});
	if (!acknowledgementPromise) {
		await sendPromise;
		return undefined;
	}
	let acknowledgement;
	try {
		[, acknowledgement] = await Promise.all([sendPromise, acknowledgementPromise]);
	} catch (error) {
		const waiter = settlementWaiters.get(requestId);
		settlementWaiters.delete(requestId);
		waiter?.reject(error);
		throw error;
	}
	if (!acknowledgement.matched) {
		throw new Error(`Watchdog had no active request matching settlement: ${requestId}`);
	}
	captureWaiters.delete(requestId);
	observedDeadlines.delete(requestId);
	return acknowledgement;
}

async function prepareClientSuspension(requestId) {
	if (process.platform === 'win32') {
		throw new Error('SUSPEND_CLIENT_AFTER_BODY_MS requires POSIX SIGSTOP/SIGCONT support');
	}
	if (!Number.isFinite(SUSPEND_CLIENT_AFTER_BODY_MS) || SUSPEND_CLIENT_AFTER_BODY_MS <= 0) {
		throw new Error('SUSPEND_CLIENT_AFTER_BODY_MS must be a finite positive number');
	}
	const readyPromise = new Promise((resolve, reject) => {
		const timer = setTimeout(() => {
			suspensionReadyWaiters.delete(requestId);
			reject(new Error(`Timed out preparing client suspension for ${requestId}`));
		}, 5000);
		suspensionReadyWaiters.set(requestId, {
			resolve(value) {
				clearTimeout(timer);
				resolve(value);
			},
			reject(error) {
				clearTimeout(timer);
				reject(error);
			},
		});
	});
	try {
		const [, ready] = await Promise.all([
			sendWatchdog({
				type: 'prepare_client_suspend',
				requestId,
				clientPid: process.pid,
				durationMs: SUSPEND_CLIENT_AFTER_BODY_MS,
				controllerLogPath: BOUNDARY_TRACE ? controllerLogPath : undefined,
			}),
			readyPromise,
		]);
		return ready;
	} catch (error) {
		const waiter = suspensionReadyWaiters.get(requestId);
		suspensionReadyWaiters.delete(requestId);
		waiter?.reject(error);
		throw error;
	}
}

async function stopWatchdog() {
	const child = watchdogProcess;
	if (!child) return;
	if (!childIsRunning(child)) {
		if (!intentionalWatchdogShutdowns.has(child)) {
			failWatchdog(
				new Error(
					`External watchdog was already stopped before shutdown (code=${child.exitCode}, signal=${child.signalCode})`
				)
			);
		}
		if (watchdogProcess === child) watchdogProcess = null;
		return;
	}
	intentionalWatchdogShutdowns.add(child);
	deadlineWaiters.clear();
	captureWaiters.clear();
	observedDeadlines.clear();
	suspensionReadyWaiters.clear();
	settlementWaiters.clear();
	await new Promise((resolve) => {
		let finished = false;
		let terminateTimer;
		let killTimer;
		const finish = () => {
			if (finished) return;
			finished = true;
			clearTimeout(terminateTimer);
			clearTimeout(killTimer);
			resolve();
		};
		child.once('exit', finish);
		terminateTimer = setTimeout(() => {
			if (childIsRunning(child)) child.kill('SIGTERM');
			killTimer = setTimeout(() => {
				if (childIsRunning(child)) child.kill('SIGKILL');
			}, 2000);
		}, 12_000);
		if (!child.connected) {
			child.kill('SIGTERM');
			return;
		}
		child.send({ type: 'shutdown' }, (error) => {
			if (error) {
				child.kill('SIGTERM');
			}
		});
	});
	if (watchdogProcess === child) watchdogProcess = null;
}

for (const [channelName, stage] of [
	['undici:request:create', 'undici_request_create'],
	['undici:request:bodySent', 'undici_request_body_sent'],
	['undici:request:headers', 'undici_response_headers'],
	['undici:request:trailers', 'undici_response_body_framing_complete'],
	['undici:request:error', 'undici_request_error'],
]) {
	diagnosticsChannel.subscribe(channelName, (message) => {
		const context = activeClientRequest;
		if (!context) return;
		clientBoundary(stage, {
			requestId: context.requestId,
			batchIndex: context.batchIndex,
			method: message.request?.method,
			origin: message.request?.origin,
			path: message.request?.path,
			statusCode: message.response?.statusCode,
			error: message.error?.stack || (message.error ? String(message.error) : undefined),
		});
		if (
			channelName === 'undici:request:bodySent' &&
			SUSPEND_CLIENT_AFTER_BODY_MS > 0 &&
			context.batchIndex === SUSPEND_CLIENT_BATCH &&
			!suspensionRequested
		) {
			suspensionRequested = true;
			clientBoundary('client_suspend_after_body_requested', {
				requestId: context.requestId,
				durationMs: SUSPEND_CLIENT_AFTER_BODY_MS,
			});
			const child = watchdogProcess;
			try {
				if (!child?.connected) throw new Error('External watchdog IPC is not connected');
				// Queue the start notification while this callback still owns the
				// client event loop, then stop synchronously. This prevents a fast
				// response from winning the old asynchronous SIGSTOP race. The
				// watchdog has already armed an independent safety resume.
				child.send(
					{
						type: 'client_suspending',
						requestId: context.requestId,
						clientPid: process.pid,
						durationMs: SUSPEND_CLIENT_AFTER_BODY_MS,
					},
					(error) => {
						if (error) failWatchdog(error);
					}
				);
				process.kill(process.pid, 'SIGSTOP');
				clientBoundary('client_resumed_from_self_suspend', { requestId: context.requestId });
			} catch (error) {
				clientBoundary('client_suspend_error', {
					requestId: context.requestId,
					error: error?.stack || String(error),
				});
				void sendWatchdog({ type: 'cancel_client_suspend', requestId: context.requestId }).catch(() => {});
			}
		}
	});
}

function sleep(ms) {
	return new Promise((resolve) => setTimeout(resolve, ms));
}
function childIsRunning(child) {
	return Boolean(child && child.exitCode === null && child.signalCode === null);
}
async function terminateOwnedChild(child, graceMs = 8000) {
	if (!childIsRunning(child)) return;
	await new Promise((resolve) => {
		let killTimer;
		let finished = false;
		const finish = () => {
			if (finished) return;
			finished = true;
			clearTimeout(killTimer);
			resolve();
		};
		child.once('exit', finish);
		if (!childIsRunning(child)) {
			finish();
			return;
		}
		try {
			if (!child.kill('SIGTERM') && !childIsRunning(child)) {
				finish();
				return;
			}
		} catch {
			finish();
			return;
		}
		killTimer = setTimeout(() => {
			if (!childIsRunning(child)) {
				finish();
				return;
			}
			try {
				child.kill('SIGKILL');
			} catch {
				finish();
			}
		}, graceMs);
	});
}
function nowIso() {
	return new Date().toISOString();
}
function appendLine(filePath, line) {
	fs.appendFileSync(filePath, `${line}\n`);
}
function authHeader() {
	return `Basic ${Buffer.from(`${USERNAME}:${PASSWORD}`).toString('base64')}`;
}

async function harperOperation(payload, timeoutMs, requestId) {
	const controller = timeoutMs ? new AbortController() : undefined;
	const timer = timeoutMs ? setTimeout(() => controller.abort(), timeoutMs) : undefined;
	const headers = {
		Authorization: authHeader(),
		'Content-Type': 'application/json',
		...(requestId ? { 'X-Repro-Id': requestId } : {}),
		...(ACCEPT_ENCODING ? { 'Accept-Encoding': ACCEPT_ENCODING } : {}),
		...(CONNECTION_CLOSE ? { Connection: 'close' } : {}),
	};
	clientBoundary('fetch_call', {
		requestId,
		operation: payload.operation,
		acceptEncoding: ACCEPT_ENCODING || 'fetch-default',
		connection: CONNECTION_CLOSE ? 'close' : 'fetch-default',
	});
	try {
		const resp = await fetch(ENDPOINT, {
			method: 'POST',
			headers,
			body: JSON.stringify(payload),
			signal: controller?.signal,
		});
		clientBoundary('fetch_headers_received', {
			requestId,
			statusCode: resp.status,
			contentType: resp.headers.get('content-type'),
			contentEncoding: resp.headers.get('content-encoding'),
			contentLength: resp.headers.get('content-length'),
			transferEncoding: resp.headers.get('transfer-encoding'),
		});
		const text = await resp.text();
		clientBoundary('fetch_body_text_complete', {
			requestId,
			statusCode: resp.status,
			decodedBytes: Buffer.byteLength(text),
		});
		return { ok: resp.ok, status: resp.status, text };
	} catch (error) {
		clientBoundary('fetch_rejected', { requestId, error: error?.stack || String(error) });
		throw error;
	} finally {
		if (timer) clearTimeout(timer);
	}
}

async function startHarper() {
	fs.mkdirSync(LOG_DIR, { recursive: true });
	appendLine(harperLogPath, `\n${nowIso()} === starting harper (rootpath=${ROOTPATH} port=${PORT}) ===`);
	const logFd = fs.openSync(harperLogPath, 'a');
	let child;
	try {
		// Give Harper the log descriptor directly. Routing its output through the
		// fetch client would let a suspended client backpressure the server.
		child = spawn(HARPER_CMD, ['run'], {
			stdio: ['ignore', logFd, logFd],
			env: childEnv,
		});
	} finally {
		fs.closeSync(logFd);
	}
	child.on('exit', (code, signal) => {
		appendLine(harperLogPath, `${nowIso()} harper_exit code=${code} signal=${signal}`);
	});
	await new Promise((resolve, reject) => {
		child.once('spawn', resolve);
		child.once('error', reject);
	});
	return child;
}

async function installIfNeeded() {
	if (fs.existsSync(ROOTPATH)) {
		console.log(`[setup] ROOTPATH already exists, skipping install: ${ROOTPATH}`);
		return;
	}
	console.log('[setup] running harper install...');
	fs.mkdirSync(ISOLATED_HOME, { recursive: true });
	const child = spawn(
		HARPER_CMD,
		[
			'install',
			`--ROOTPATH=${ROOTPATH}`,
			`--HDB_ADMIN_USERNAME=${USERNAME}`,
			`--HDB_ADMIN_PASSWORD=${PASSWORD}`,
			'--DEFAULTS_MODE=dev',
			`--OPERATIONSAPI_NETWORK_PORT=${PORT}`,
			'--TC_AGREEMENT=yes',
			'--THREADS_COUNT=1',
			'--LOGGING_STDSTREAMS=true',
			'--LOGGING_CONSOLE=true',
		],
		{ stdio: 'inherit', env: installEnv }
	);
	installerProcess = child;
	try {
		await new Promise((resolve, reject) => {
			child.once('error', reject);
			child.once('exit', (code, signal) =>
				code === 0
					? resolve()
					: reject(new Error(`install exited code=${code} signal=${signal}`))
			);
		});
	} finally {
		if (installerProcess === child) installerProcess = null;
	}
}

async function waitForListening() {
	const deadline = Date.now() + 60_000;
	while (Date.now() < deadline) {
		if (harperProcess && !childIsRunning(harperProcess)) {
			throw new Error(
				`Harper exited before listening (code=${harperProcess.exitCode}, signal=${harperProcess.signalCode})`
			);
		}
		try {
			// system_information shells out through the systeminformation package,
			// while describe_all can be slow after reopening a very large database.
			const result = await harperOperation({ operation: 'registration_info' }, 5000);
			if (result.ok) return;
		} catch {
			// not up yet
		}
		await sleep(1000);
	}
	throw new Error('Harper did not start listening in time');
}

async function ensureTable() {
	const result = await harperOperation({
		operation: 'create_table',
		database: DATABASE,
		table: TABLE,
		hash_attribute: 'id',
		schema: [
			{ attribute: 'id', type: 'string' },
			{ attribute: 'seq', type: 'number' },
			{ attribute: 'batch', type: 'number' },
			{ attribute: 'run_id', type: 'string' },
			{ attribute: 'payload', type: 'string' },
			{ attribute: 'updated_at', type: 'string' },
		],
	});
	console.log(`[setup] create_table status=${result.status} ${result.text.slice(0, 200)}`);
}

// Fixed padding string to approximate real-world row size without needing real data.
const PAYLOAD_PAD = 'x'.repeat(200);

function buildBatch(batchIndex, size) {
	const records = new Array(size);
	for (let i = 0; i < size; i++) {
		const seq = batchIndex * size + i;
		records[i] = {
			// New distinct keys every batch, like a real full/delta catalog scan --
			// not repeatedly upserting the same handful of ids.
			id: `row-${seq}`,
			seq,
			batch: batchIndex,
			run_id: RUN_ID,
			payload: PAYLOAD_PAD,
			updated_at: nowIso(),
		};
	}
	return records;
}

async function main() {
	fs.mkdirSync(LOG_DIR, { recursive: true });
	if (REGISTRY_STATUS_CAPTURE && (!REGISTRY_STATUS_MODULE || !path.isAbsolute(REGISTRY_STATUS_MODULE))) {
		throw new Error(
			'REGISTRY_STATUS_CAPTURE=1 requires an absolute REGISTRY_STATUS_MODULE path to the synchronized rocksdb-js build used by Harper'
		);
	}
	appendLine(
		progressLogPath,
		`${nowIso()} starting_repro run_id=${RUN_ID} endpoint=${ENDPOINT} batch_size=${BATCH_SIZE} start_batch=${START_BATCH} final_batch_exclusive=${TOTAL_BATCHES} stall_ms=${STALL_MS} stall_confirm_ms=${STALL_CONFIRM_MS} accept_encoding=${ACCEPT_ENCODING || 'fetch-default'} connection=${CONNECTION_CLOSE ? 'close' : 'fetch-default'} registry_status_capture=${REGISTRY_STATUS_CAPTURE}`
	);
	const logPaths = [harperLogPath, progressLogPath];
	if (BOUNDARY_TRACE) logPaths.push(clientBoundaryLogPath, serverBoundaryLogPath, controllerLogPath);
	console.log(`Logs:\n  ${logPaths.join('\n  ')}`);

	await installIfNeeded();
	harperProcess = await startHarper();
	await startWatchdog();
	console.log(`[main] harper pid=${harperProcess.pid}`);
	await sleep(STARTUP_WAIT_MS);
	await waitForListening();
	console.log('[main] harper is listening');
	await ensureTable();

	let totalRows = START_BATCH * BATCH_SIZE;
	const overallStart = Date.now();

	for (let batchIndex = START_BATCH; batchIndex < TOTAL_BATCHES; batchIndex++) {
		const records = buildBatch(batchIndex, BATCH_SIZE);
		const requestId = `${RUN_ID}/batch-${batchIndex}`;
		const probeRecords = [records[0], records[Math.floor(records.length / 2)], records.at(-1)]
			.filter((record, index, selected) => record && selected.findIndex(({ id }) => id === record.id) === index)
			.map(({ id, batch, run_id, updated_at }) => ({ id, batch, run_id, updated_at }));
		activeClientRequest = { requestId, batchIndex, probeRecords };
		if (SUSPEND_CLIENT_AFTER_BODY_MS > 0 && batchIndex === SUSPEND_CLIENT_BATCH) {
			await prepareClientSuspension(requestId);
		}
		const started = Date.now();
		const { deadlinePromise, capturePromise } = armWatchdog(requestId, started, probeRecords);

		// No per-call timeout here -- we want to see it actually hang, not have
		// our own client abort mask the server-side symptom. The deadline is
		// owned by a separate process so work isolated to the fetch client cannot
		// delay its watchdog or block diagnostics. System-wide suspension can
		// still delay both processes, so every capture records timer lateness.
		const operationOutcome = harperOperation(
			{ operation: 'upsert', database: DATABASE, table: TABLE, records },
			undefined,
			requestId
		).then(
			(result) => ({ kind: 'fulfilled', result, settledAt: Date.now() }),
			(error) => ({ kind: 'rejected', error, settledAt: Date.now() })
		);

		let outcome = await Promise.race([
			operationOutcome,
			deadlinePromise.then((deadline) => ({ kind: 'deadline', deadline })),
		]);
		let requireSettlementAcknowledgement = false;

		if (outcome.kind === 'deadline') {
			const deadline = outcome.deadline;
			appendLine(
				progressLogPath,
				`${nowIso()} WATCHDOG_DEADLINE request_id=${requestId} batch=${batchIndex} elapsed_ms=${deadline.elapsedMs} timer_lateness_ms=${deadline.latenessMs} capture_dir=${deadline.captureDir}`
			);

			outcome = await Promise.race([
				operationOutcome,
				sleep(STALL_CONFIRM_MS).then(() => ({ kind: 'still_unsettled' })),
			]);
			if (outcome.kind === 'still_unsettled') {
				clientBoundary('request_still_unsettled_after_confirmation', {
					requestId,
					batchIndex,
					elapsedMs: Date.now() - started,
					deadlineLatenessMs: deadline.latenessMs,
				});
				operationOutcome.then(async (lateOutcome) => {
					const lateElapsedMs = lateOutcome.settledAt - started;
					clientBoundary('operation_settled_after_confirmed_stall', {
						requestId,
						batchIndex,
						outcome: lateOutcome.kind,
						elapsedMs: lateElapsedMs,
						error: lateOutcome.error?.stack || (lateOutcome.error ? String(lateOutcome.error) : undefined),
					});
					appendLine(
						progressLogPath,
						`${nowIso()} REQUEST_LATE_SETTLEMENT request_id=${requestId} batch=${batchIndex} outcome=${lateOutcome.kind} elapsed_ms=${lateElapsedMs}`
					);
					try {
						await settleWatchdog(requestId, lateOutcome.kind);
					} catch (error) {
						clientBoundary('late_settlement_watchdog_error', {
							requestId,
							error: error.stack || String(error),
						});
					}
					if (activeClientRequest?.requestId === requestId) activeClientRequest = null;
				});
				const capture = await capturePromise;
				onStall(batchIndex, totalRows, started, requestId, deadline, capture);
				return;
			}
			const capture = await capturePromise;
			clientBoundary('deadline_capture_result', {
				requestId,
				captureType: capture.type,
				captureDir: capture.captureDir,
				error: capture.error,
			});

			const elapsedMs = outcome.settledAt - started;
			appendLine(
				progressLogPath,
				`${nowIso()} DEADLINE_EXCEEDED_BUT_SETTLED request_id=${requestId} batch=${batchIndex} outcome=${outcome.kind} elapsed_ms=${elapsedMs} timer_lateness_ms=${deadline.latenessMs}`
			);
			clientBoundary('operation_settled_during_confirmation', {
				requestId,
				batchIndex,
				outcome: outcome.kind,
				elapsedMs,
				deadlineLatenessMs: deadline.latenessMs,
			});
		} else if (outcome.settledAt - started >= STALL_MS) {
			// The response and the external watchdog notification can both be
			// queued while this client is suspended. If the response callback wins
			// on resume, preserve the exceeded deadline instead of silently treating
			// it as an ordinary fast request.
			const elapsedMs = outcome.settledAt - started;
			appendLine(
				progressLogPath,
				`${nowIso()} DEADLINE_EXCEEDED_BUT_SETTLED request_id=${requestId} batch=${batchIndex} outcome=${outcome.kind} elapsed_ms=${elapsedMs} notification_order=operation-first`
			);
			clientBoundary('operation_settled_after_deadline_before_notification', {
				requestId,
				batchIndex,
				outcome: outcome.kind,
				elapsedMs,
			});
			requireSettlementAcknowledgement = true;
		}

		requireSettlementAcknowledgement ||= batchIndex === TOTAL_BATCHES - 1;
		const settlementAcknowledgement = await settleWatchdog(
			requestId,
			outcome.kind,
			requireSettlementAcknowledgement
		);
		if (settlementAcknowledgement) {
			clientBoundary('settlement_acknowledged', {
				requestId,
				deadlineFired: settlementAcknowledgement.deadlineFired,
				captureFinished: settlementAcknowledgement.captureFinished,
			});
		}
		if (activeClientRequest?.requestId === requestId) activeClientRequest = null;
		if (outcome.kind === 'rejected') throw outcome.error;
		const result = outcome.result;

		if (!result.ok) {
			appendLine(
				progressLogPath,
				`${nowIso()} upsert_fail batch=${batchIndex} status=${result.status} elapsed_ms=${Date.now() - started} body=${result.text.slice(0, 300)}`
			);
			console.error(`[main] batch ${batchIndex} failed: ${result.status} ${result.text.slice(0, 300)}`);
			process.exitCode = 1;
			await stopHarper();
			return;
		}

		totalRows += records.length;
		const elapsedMs = Date.now() - started;
		if (batchIndex % 20 === 0 || elapsedMs > 5000) {
			const totalElapsedS = ((Date.now() - overallStart) / 1000).toFixed(1);
			const line = `${nowIso()} batch=${batchIndex} rows_in_batch=${records.length} total_rows=${totalRows} batch_ms=${elapsedMs} total_elapsed_s=${totalElapsedS}`;
			appendLine(progressLogPath, line);
			if (batchIndex % 200 === 0) console.log(`[progress] ${line}`);
		}
	}

	appendLine(progressLogPath, `${nowIso()} completed_without_stall total_rows=${totalRows}`);
	const executedBatches = Math.max(0, TOTAL_BATCHES - START_BATCH);
	console.log(
		`\nRESULT: NO REQUEST STALL in ${executedBatches} executed batches ` +
			`(${executedBatches * BATCH_SIZE} rows this run; ${totalRows} cumulative logical rows).`
	);
	console.log('Consider raising TOTAL_BATCHES, or this may need concurrent writers / longer sustained load.');
	await stopHarper();
}

function onStall(batchIndex, totalRowsBeforeStall, batchStartedAt, requestId, deadline, capture) {
	const stalledMs = Date.now() - batchStartedAt;
	const line = `${nowIso()} REQUEST_STALL_CAPTURED request_id=${requestId} batch=${batchIndex} total_rows_before_stall=${totalRowsBeforeStall} unresolved_for_ms=${stalledMs} timer_lateness_ms=${deadline.latenessMs} capture_status=${capture.type} capture_dir=${deadline.captureDir}`;
	appendLine(progressLogPath, line);
	console.error(`\n[REQUEST STALL] ${line}`);
	console.error(`External-watchdog diagnostics: ${deadline.captureDir}`);
	console.error(
		'\nRESULT: REQUEST REMAINED UNSETTLED PAST THE CONFIGURED THRESHOLD. ' +
			'Classify the last correlated server/client boundary before attributing it to Harper.'
	);
	console.error(
		`Processes left running for late-settlement inspection: client=${process.pid} ` +
			`harper=${harperProcess?.pid} watchdog=${watchdogProcess?.pid}. Press Ctrl-C for managed cleanup.`
	);
	console.error(`Query its state directly, e.g.:\n  curl -u ${USERNAME}:${PASSWORD} -X POST ${ENDPOINT} -H 'Content-Type: application/json' -d '{"operation":"system_information"}'`);
	process.exitCode = 2;
}

async function stopHarper() {
	if (cleanupPromise) return cleanupPromise;
	shuttingDown = true;
	cleanupPromise = (async () => {
		// Let an active watchdog capture finish while Harper is still queryable.
		await stopWatchdog();
		await terminateOwnedChild(installerProcess);
		await terminateOwnedChild(harperProcess);
		if (clientBoundaryFd !== null) {
			fs.closeSync(clientBoundaryFd);
			clientBoundaryFd = null;
		}
	})();
	return cleanupPromise;
}

let terminationStarted = false;
for (const [signal, exitCode] of [
	['SIGINT', 130],
	['SIGTERM', 143],
	['SIGHUP', 129],
]) {
	process.on(signal, () => {
		if (terminationStarted) return;
		terminationStarted = true;
		console.log(`\nReceived ${signal}; cleaning up child processes.`);
		void stopHarper().then(
			() => process.exit(exitCode),
			(error) => {
				console.error(error);
				process.exit(1);
			}
		);
	});
}

main().catch(async (err) => {
	if (shuttingDown) return;
	appendLine(progressLogPath, `${nowIso()} fatal_error ${String(err && err.stack ? err.stack : err)}`);
	console.error(err);
	await stopHarper();
	process.exitCode = 1;
});
