'use strict';

/**
 * External deadline controller for repro.js.
 *
 * This deliberately runs in a separate process so work isolated to a stalled
 * or suspended fetch client cannot delay its watchdog or diagnostics. A
 * system-wide sleep or process-group suspension can still delay both, which is
 * why every deadline records its actual lateness.
 */

const fs = require('node:fs');
const path = require('node:path');
const { execFile, spawn } = require('node:child_process');

let active = null;
const capturesInProgress = new Map();
const preparedSuspensions = new Map();
let exiting = false;

const RESCUE_SCRIPT = `
const pid = Number(process.argv[1]);
const delay = Number(process.argv[2]);
setTimeout(() => {
	try { process.kill(pid, 'SIGCONT'); } catch {}
}, delay);
`;

function appendJson(filePath, record) {
	fs.mkdirSync(path.dirname(filePath), { recursive: true });
	fs.appendFileSync(filePath, `${JSON.stringify(record)}\n`);
}

function controllerEvent(stage, fields = {}) {
	const logPath = active?.controllerLogPath || fields.controllerLogPath;
	if (!logPath) return;
	appendJson(logPath, {
		at: new Date().toISOString(),
		monotonicNs: process.hrtime.bigint().toString(),
		pid: process.pid,
		stage,
		...fields,
	});
}

function sendParent(message) {
	if (!process.connected) return;
	try {
		process.send(message, () => {});
	} catch {
		// The parent may be terminating while a diagnostic capture finishes.
	}
}

function run(file, args) {
	return new Promise((resolve) => {
		try {
			execFile(
				file,
				args,
				{ encoding: 'utf8', maxBuffer: 50 * 1024 * 1024, timeout: 5000, killSignal: 'SIGKILL' },
				(error, stdout, stderr) => {
					resolve([
						`command=${file} ${args.join(' ')}`,
						`status=${error?.code ?? 0} signal=${error?.signal || ''}`,
						error?.stack || '',
						stdout || '',
						stderr || '',
					].join('\n'));
				}
			);
		} catch (error) {
			resolve([
				`command=${file} ${args.join(' ')}`,
				`status=${error?.code || 'spawn-error'} signal=${error?.signal || ''}`,
				error?.stack || String(error),
			].join('\n'));
		}
	});
}

function safeLabel(value) {
	return String(value).replace(/[^a-zA-Z0-9_.-]/g, '_');
}

async function probeRows(probe) {
	if (!probe?.expected?.length) return { skipped: 'No expected records supplied' };
	const ids = probe.expected.map(({ id }) => id);
	try {
		const authorization = `Basic ${Buffer.from(`${probe.username}:${probe.password}`).toString('base64')}`;
		const response = await fetch(probe.endpoint, {
			method: 'POST',
			headers: { Authorization: authorization, 'Content-Type': 'application/json' },
			body: JSON.stringify({
				operation: 'search_by_hash',
				database: probe.database,
				table: probe.table,
				hash_values: ids,
				get_attributes: ['id', 'batch', 'run_id', 'updated_at'],
			}),
			signal: AbortSignal.timeout(5000),
		});
		const body = await response.text();
		let observed;
		try {
			observed = JSON.parse(body);
		} catch {
			observed = null;
		}
		const matchesExpectedAttempt =
			response.ok &&
			Array.isArray(observed) &&
			probe.expected.every((expected) =>
				observed.some(
					(row) =>
						row.id === expected.id &&
						row.batch === expected.batch &&
						row.run_id === expected.run_id &&
						row.updated_at === expected.updated_at
				)
			);
		return {
			expected: probe.expected,
			status: response.status,
			ok: response.ok,
			matchesExpectedAttempt,
			observed,
			body: observed === null ? body : undefined,
		};
	} catch (error) {
		return { expected: probe.expected, error: error?.stack || String(error) };
	}
}

function waitForFile(filePath, timeoutMs) {
	return new Promise((resolve, reject) => {
		const deadline = Date.now() + timeoutMs;
		const poll = () => {
			if (fs.existsSync(filePath)) {
				resolve();
				return;
			}
			if (Date.now() >= deadline) {
				reject(new Error(`Timed out waiting for preload diagnostics snapshot: ${filePath}`));
				return;
			}
			setTimeout(poll, 25);
		};
		poll();
	});
}

async function capturePreloadDiagnostics(snapshot, captureDir, firedAt) {
	if (!snapshot.registryStatusEnabled) {
		fs.writeFileSync(
			path.join(captureDir, 'registry-status-skipped.txt'),
			'Registry capture disabled. rocksdb-js 2.3.0 registryStatus() reads native maps without their mutex; opt in only on a synchronized build.\n'
		);
	}
	if (!snapshot.diagnosticsSignalEnabled) {
		return { status: 'disabled' };
	}

	const outputPath = path.join(captureDir, 'harper-diagnostics.json');
	const request = {
		requestId: snapshot.requestId,
		requestedAt: new Date().toISOString(),
		requestedAtMs: Date.now(),
		outputPath,
	};
	try {
		fs.writeFileSync(snapshot.diagnosticsRequestPath, JSON.stringify(request));
		process.kill(snapshot.harperPid, 'SIGUSR2');
		await waitForFile(outputPath, 5000);
		const captured = JSON.parse(fs.readFileSync(outputPath, 'utf8'));
		if (captured.requestId !== snapshot.requestId || Date.parse(captured.capturedAt) < firedAt) {
			throw new Error('Preload diagnostics acknowledgement did not match this deadline');
		}
		return {
			status: captured.registryStatusError ? 'captured_with_error' : 'captured',
			outputPath,
			error: captured.registryStatusError || undefined,
		};
	} catch (error) {
		fs.writeFileSync(path.join(captureDir, 'preload-diagnostics-error.txt'), error?.stack || String(error));
		return { status: 'error', error: error?.stack || String(error) };
	} finally {
		try {
			fs.unlinkSync(snapshot.diagnosticsRequestPath);
		} catch {
			// The preload may already have removed the request marker.
		}
	}
}

async function captureDeadline(snapshot) {
	const firedAt = Date.now();
	const captureDir = path.join(
		snapshot.logDir,
		`deadline-${safeLabel(snapshot.requestId)}-${firedAt}`
	);
	const metadata = {
		requestId: snapshot.requestId,
		clientPid: snapshot.clientPid,
		harperPid: snapshot.harperPid,
		startedAt: snapshot.startedAt,
		dueAt: snapshot.dueAt,
		firedAt,
		elapsedMs: firedAt - snapshot.startedAt,
		latenessMs: firedAt - snapshot.dueAt,
		captureDir,
	};
	// Notify the client before any filesystem or command capture that can fail.
	// A diagnostic failure must never disable the request deadline itself.
	sendParent({ type: 'deadline', ...metadata });

	fs.mkdirSync(captureDir, { recursive: true });
	fs.writeFileSync(path.join(captureDir, 'deadline.json'), JSON.stringify(metadata, null, 2));
	controllerEvent('deadline_fired', metadata);

	const commandCaptures = Promise.all([
		run('ps', [
			'-o',
			'pid,ppid,pcpu,pmem,state,etime,command',
			'-p',
			`${snapshot.clientPid},${snapshot.harperPid}`,
		]),
		run('lsof', ['-nP', '-a', '-p', String(snapshot.clientPid), '-iTCP']),
		run('lsof', ['-nP', '-a', '-p', String(snapshot.harperPid), '-iTCP']),
		process.platform === 'darwin' ? run('netstat', ['-anv', '-p', 'tcp']) : run('ss', ['-tinp']),
	]);
	const preloadCapture = await capturePreloadDiagnostics(snapshot, captureDir, firedAt);
	// The probe is deliberately sequenced after a request-specific preload
	// acknowledgement. When registry capture is enabled, issuing the query first
	// could create the very transaction that registryStatus() reports. If the
	// acknowledgement failed, the signal handler may still be pending.
	const rowProbe =
		preloadCapture.status === 'error'
			? { skipped: 'Preload snapshot was not acknowledged; row probe withheld to preserve ordering' }
			: await probeRows(snapshot.probe);
	const [psOutput, clientLsofOutput, harperLsofOutput, tcpQueueOutput] = await commandCaptures;
	fs.writeFileSync(path.join(captureDir, 'ps-client-server.txt'), psOutput);
	fs.writeFileSync(path.join(captureDir, 'lsof-client-tcp.txt'), clientLsofOutput);
	fs.writeFileSync(path.join(captureDir, 'lsof-harper-tcp.txt'), harperLsofOutput);
	fs.writeFileSync(path.join(captureDir, 'tcp-queues.txt'), tcpQueueOutput);
	fs.writeFileSync(path.join(captureDir, 'row-probe.json'), JSON.stringify(rowProbe, null, 2));

	sendParent({ type: 'capture_complete', ...metadata, preloadDiagnostics: preloadCapture.status });
}

function arm(message) {
	if (active?.timer) clearTimeout(active.timer);
	active = { ...message, fired: false, timer: null };
	const delay = Math.max(0, message.dueAt - Date.now());
	controllerEvent('deadline_armed', {
		requestId: message.requestId,
		startedAt: message.startedAt,
		dueAt: message.dueAt,
		delayMs: delay,
		clientPid: message.clientPid,
		harperPid: message.harperPid,
	});
	active.timer = setTimeout(() => {
		if (!active || active.requestId !== message.requestId) return;
		active.fired = true;
		const snapshot = { ...active };
		const capture = captureDeadline(snapshot).catch((error) => {
			controllerEvent('capture_error', {
				controllerLogPath: snapshot.controllerLogPath,
				requestId: snapshot.requestId,
				error: error?.stack || String(error),
			});
			sendParent({
				type: 'capture_error',
				requestId: snapshot.requestId,
				error: error?.stack || String(error),
			});
		}).finally(() => {
			capturesInProgress.delete(snapshot.requestId);
		});
		capturesInProgress.set(snapshot.requestId, capture);
	}, delay);
}

async function settle(message) {
	if (!active || active.requestId !== message.requestId) {
		if (message.acknowledge) {
			sendParent({ type: 'settled_ack', requestId: message.requestId, matched: false });
		}
		return;
	}
	const deadlineFired = active.fired;
	if (active.timer) clearTimeout(active.timer);
	controllerEvent(deadlineFired ? 'settled_after_deadline' : 'settled_before_deadline', {
		requestId: message.requestId,
		outcome: message.outcome,
		settledAt: message.settledAt,
		elapsedMs: message.settledAt - active.startedAt,
	});
	active = null;
	resumeClient(message.requestId, 'request_settled');
	if (message.acknowledge) {
		const capture = capturesInProgress.get(message.requestId);
		if (capture) await capture;
		sendParent({
			type: 'settled_ack',
			requestId: message.requestId,
			matched: true,
			deadlineFired,
			captureFinished: deadlineFired,
		});
	}
}

function signalContinue(prepared, reason) {
	try {
		process.kill(prepared.clientPid, 'SIGCONT');
		controllerEvent('client_resumed', {
			controllerLogPath: prepared.controllerLogPath,
			requestId: prepared.requestId,
			clientPid: prepared.clientPid,
			reason,
		});
	} catch (error) {
		controllerEvent('client_resume_error', {
			controllerLogPath: prepared.controllerLogPath,
			requestId: prepared.requestId,
			reason,
			error: error?.stack || String(error),
		});
	}
}

function resumeClient(requestId, reason) {
	const prepared = preparedSuspensions.get(requestId);
	if (!prepared) return;
	clearTimeout(prepared.timer);
	preparedSuspensions.delete(requestId);
	if (prepared.rescue && prepared.rescue.exitCode === null && prepared.rescue.signalCode === null) {
		try {
			prepared.rescue.kill('SIGTERM');
		} catch {
			// It may have fired and exited between the state check and kill.
		}
	}
	signalContinue(prepared, reason);
}

function safetyResumePulse(requestId) {
	const prepared = preparedSuspensions.get(requestId);
	if (!prepared) return;
	signalContinue(prepared, 'safety_pulse');
	// Keep the rescue alive until the request settles or the controller sees
	// client_suspending. A one-shot SIGCONT that fires before a delayed bodySent
	// would otherwise leave a later self-SIGSTOP with no rescue.
	prepared.timer = setTimeout(() => safetyResumePulse(requestId), 1000);
}

function resumeAllClients(reason) {
	for (const requestId of [...preparedSuspensions.keys()]) resumeClient(requestId, reason);
}

async function prepareClientSuspend(message) {
	const clientPid = Number(message.clientPid);
	const durationMs = Number(message.durationMs);
	if (
		process.platform === 'win32' ||
		!Number.isSafeInteger(clientPid) ||
		clientPid <= 0 ||
		!Number.isFinite(durationMs) ||
		durationMs <= 0
	) {
		sendParent({
			type: 'suspend_error',
			requestId: message.requestId,
			error: 'Client suspension requires POSIX and finite positive PID/duration values',
		});
		return;
	}
	resumeClient(message.requestId, 'reprepared');
	const safetyDelayMs = durationMs + 30_000;
	const prepared = {
		requestId: message.requestId,
		clientPid,
		durationMs,
		controllerLogPath: message.controllerLogPath,
		timer: null,
		rescue: null,
	};
	try {
		// This detached one-shot survives even an uncatchable watchdog crash. The
		// watchdog normally resumes sooner and terminates it during cleanup.
		prepared.rescue = spawn(
			process.execPath,
			['-e', RESCUE_SCRIPT, String(clientPid), String(safetyDelayMs)],
			{ detached: true, stdio: 'ignore' }
		);
		await new Promise((resolve, reject) => {
			prepared.rescue.once('spawn', resolve);
			prepared.rescue.once('error', reject);
		});
		prepared.rescue.unref();
	} catch (error) {
		sendParent({
			type: 'suspend_error',
			requestId: message.requestId,
			error: `Unable to arm independent SIGCONT rescue: ${error?.stack || String(error)}`,
		});
		return;
	}
	prepared.timer = setTimeout(() => safetyResumePulse(message.requestId), safetyDelayMs);
	preparedSuspensions.set(message.requestId, prepared);
	controllerEvent('client_suspend_prepared', {
		controllerLogPath: message.controllerLogPath,
		requestId: message.requestId,
		clientPid,
		durationMs,
		safetyDelayMs,
	});
	sendParent({ type: 'suspend_ready', requestId: message.requestId });
}

function clientSuspending(message) {
	const prepared = preparedSuspensions.get(message.requestId);
	if (!prepared || prepared.clientPid !== Number(message.clientPid)) {
		controllerEvent('client_suspend_not_prepared', { requestId: message.requestId });
		return;
	}
	clearTimeout(prepared.timer);
	prepared.timer = setTimeout(
		() => resumeClient(message.requestId, 'configured_duration_elapsed'),
		prepared.durationMs
	);
	controllerEvent('client_suspend_started', {
		requestId: message.requestId,
		clientPid: prepared.clientPid,
		durationMs: prepared.durationMs,
	});
}

async function shutdown(reason, exitCode = 0) {
	if (exiting) return;
	exiting = true;
	if (active?.timer) clearTimeout(active.timer);
	resumeAllClients(reason);
	await Promise.allSettled([...capturesInProgress.values()]);
	process.exit(exitCode);
}

process.on('message', (message) => {
	if (!message || typeof message !== 'object') return;
	switch (message.type) {
		case 'arm':
			arm(message);
			break;
		case 'settled':
			void settle(message);
			break;
		case 'prepare_client_suspend':
			void prepareClientSuspend(message);
			break;
		case 'client_suspending':
			clientSuspending(message);
			break;
		case 'cancel_client_suspend':
			resumeClient(message.requestId, 'cancelled');
			break;
		case 'shutdown':
			void shutdown('controller_shutdown');
	}
});

process.on('disconnect', () => {
	void shutdown('parent_disconnect');
});

for (const signal of ['SIGINT', 'SIGTERM', 'SIGHUP']) {
	process.on(signal, () => {
		void shutdown(`watchdog_${signal}`, 1);
	});
}

process.on('exit', () => resumeAllClients('watchdog_exit'));
