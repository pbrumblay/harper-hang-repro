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
 * large-batch upserts to one table via the plain Operations API -- no RL
 * app code involved) against a clean harper@5.1.18 instance, and captures
 * diagnostics automatically the moment progress stalls.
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
 *   STARTUP_WAIT_MS           default: 8000
 *   LOG_DIR                   default: ./repro-logs
 */

const fs = require('node:fs');
const path = require('node:path');
const { spawn } = require('node:child_process');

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
const STALL_MS = Number(process.env.STALL_MS || 90_000);
const STARTUP_WAIT_MS = Number(process.env.STARTUP_WAIT_MS || 8000);
const LOG_DIR = path.resolve(process.env.LOG_DIR || './repro-logs');

// `harper install` tracks a single canonical install via a boot-properties file under
// $HOME/.harperdb, keyed off the OS user -- NOT scoped by --ROOTPATH. Without isolating
// $HOME, this repro's install collides with any other harper install on this machine
// (it did, against the ralph-lauren-digital-composable dev instance).
const ISOLATED_HOME = path.resolve(process.env.ISOLATED_HOME || './home');
const childEnv = { ...process.env, ROOTPATH, OPERATIONSAPI_NETWORK_PORT: String(PORT), HOME: ISOLATED_HOME };

const harperLogPath = path.join(LOG_DIR, 'harper.log');
const progressLogPath = path.join(LOG_DIR, 'progress.log');

let harperProcess = null;

function sleep(ms) {
	return new Promise((resolve) => setTimeout(resolve, ms));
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

async function harperOperation(payload, timeoutMs) {
	const controller = timeoutMs ? new AbortController() : undefined;
	const timer = timeoutMs ? setTimeout(() => controller.abort(), timeoutMs) : undefined;
	try {
		const resp = await fetch(ENDPOINT, {
			method: 'POST',
			headers: { Authorization: authHeader(), 'Content-Type': 'application/json' },
			body: JSON.stringify(payload),
			signal: controller?.signal,
		});
		const text = await resp.text();
		return { ok: resp.ok, status: resp.status, text };
	} finally {
		if (timer) clearTimeout(timer);
	}
}

function startHarper() {
	fs.mkdirSync(LOG_DIR, { recursive: true });
	appendLine(harperLogPath, `\n${nowIso()} === starting harper (rootpath=${ROOTPATH} port=${PORT}) ===`);
	const child = spawn(HARPER_CMD, ['run'], {
		stdio: ['ignore', 'pipe', 'pipe'],
		env: childEnv,
	});
	child.stdout.on('data', (buf) => fs.appendFileSync(harperLogPath, buf));
	child.stderr.on('data', (buf) => fs.appendFileSync(harperLogPath, buf));
	child.on('exit', (code, signal) => {
		appendLine(harperLogPath, `${nowIso()} harper_exit code=${code} signal=${signal}`);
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
	await new Promise((resolve, reject) => {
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
			{ stdio: 'inherit', env: childEnv }
		);
		child.on('exit', (code) => (code === 0 ? resolve() : reject(new Error(`install exited ${code}`))));
	});
}

async function waitForListening() {
	const deadline = Date.now() + 60_000;
	while (Date.now() < deadline) {
		try {
			const result = await harperOperation({ operation: 'system_information' }, 5000);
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
			payload: PAYLOAD_PAD,
			updated_at: nowIso(),
		};
	}
	return records;
}

async function main() {
	fs.mkdirSync(LOG_DIR, { recursive: true });
	appendLine(
		progressLogPath,
		`${nowIso()} starting_repro endpoint=${ENDPOINT} batch_size=${BATCH_SIZE} total_batches=${TOTAL_BATCHES} stall_ms=${STALL_MS}`
	);
	console.log(`Logs:\n  ${harperLogPath}\n  ${progressLogPath}`);

	await installIfNeeded();
	harperProcess = startHarper();
	console.log(`[main] harper pid=${harperProcess.pid}`);
	await sleep(STARTUP_WAIT_MS);
	await waitForListening();
	console.log('[main] harper is listening');
	await ensureTable();

	let totalRows = 0;
	const overallStart = Date.now();

	for (let batchIndex = 0; batchIndex < TOTAL_BATCHES; batchIndex++) {
		const records = buildBatch(batchIndex, BATCH_SIZE);
		const started = Date.now();

		// No per-call timeout here -- we want to see it actually hang, not have
		// our own client abort mask the server-side symptom. We race a stall
		// watchdog instead so we can capture diagnostics the moment it happens.
		const opPromise = harperOperation({ operation: 'upsert', database: DATABASE, table: TABLE, records });

		let stalled = false;
		const stallTimer = setTimeout(async () => {
			stalled = true;
			await onStall(batchIndex, totalRows, started);
		}, STALL_MS);

		const result = await opPromise;
		clearTimeout(stallTimer);

		if (stalled) {
			// onStall already captured diagnostics and will exit the process.
			return;
		}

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
	console.log(`\nRESULT: DID NOT REPRODUCE within ${TOTAL_BATCHES} batches (${totalRows} rows).`);
	console.log('Consider raising TOTAL_BATCHES, or this may need concurrent writers / longer sustained load.');
	await stopHarper();
}

async function captureDiagnostics(label) {
	const dir = path.join(LOG_DIR, `stall-${label}-${Date.now()}`);
	fs.mkdirSync(dir, { recursive: true });
	const { execSync } = require('node:child_process');
	const run = (cmd) => {
		try {
			return execSync(cmd, { encoding: 'utf8', maxBuffer: 1024 * 1024 * 50 });
		} catch (err) {
			return `ERROR running "${cmd}": ${err.message}\n${err.stdout || ''}`;
		}
	};
	const pid = harperProcess?.pid;
	fs.writeFileSync(path.join(dir, 'ps.txt'), run(`ps -o pid,ppid,pcpu,pmem,state,etime,command -p ${pid}`));
	fs.writeFileSync(path.join(dir, 'top.txt'), run(`top -pid ${pid} -l 3 -stats pid,command,cpu,th,state,time`));
	fs.writeFileSync(path.join(dir, 'sample.txt'), run(`sample ${pid} 5 -mayDie 2>&1`));
	fs.writeFileSync(path.join(dir, 'lsof.txt'), run(`lsof -p ${pid} 2>&1`));
	// tail of harper's own log, captured separately from the growing main log file
	try {
		const full = fs.readFileSync(harperLogPath, 'utf8');
		fs.writeFileSync(path.join(dir, 'harper-log-tail.txt'), full.slice(-20000));
	} catch {}
	return dir;
}

async function onStall(batchIndex, totalRowsBeforeStall, batchStartedAt) {
	const stalledMs = Date.now() - batchStartedAt;
	const line = `${nowIso()} STALL DETECTED batch=${batchIndex} total_rows_before_stall=${totalRowsBeforeStall} stalled_for_ms=${stalledMs}`;
	appendLine(progressLogPath, line);
	console.error(`\n[STALL] ${line}\nCapturing diagnostics...`);
	const dir = await captureDiagnostics(`batch${batchIndex}`);
	console.error(`Diagnostics written to: ${dir}`);
	console.error(`\nRESULT: REPRODUCED. Harper process pid=${harperProcess?.pid} left running (not killed) for further live inspection.`);
	console.error(`Query its state directly, e.g.:\n  curl -u ${USERNAME}:${PASSWORD} -X POST ${ENDPOINT} -H 'Content-Type: application/json' -d '{"operation":"system_information"}'`);
	process.exitCode = 2;
}

async function stopHarper() {
	if (!harperProcess || harperProcess.exitCode !== null) return;
	harperProcess.kill('SIGTERM');
	await sleep(2000);
}

process.on('SIGINT', async () => {
	console.log('\nInterrupted.');
	process.exit(130);
});

main().catch(async (err) => {
	appendLine(progressLogPath, `${nowIso()} fatal_error ${String(err && err.stack ? err.stack : err)}`);
	console.error(err);
	process.exitCode = 1;
});
