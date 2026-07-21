'use strict';

const asyncHooks = require('node:async_hooks');
const diagnosticsChannel = require('node:diagnostics_channel');
const fs = require('node:fs');
const path = require('node:path');
const { threadId } = require('node:worker_threads');

const serverBoundaryLogPath = process.env.ISSUE_1785_SERVER_BOUNDARY_LOG;
const runId = process.env.ISSUE_1785_RUN_ID;
let serverBoundaryFd = null;

function serverBoundary(stage, fields = {}) {
	if (!serverBoundaryLogPath) return;
	try {
		if (serverBoundaryFd === null) {
			serverBoundaryFd = fs.openSync(serverBoundaryLogPath, 'a');
		}
		fs.writeSync(
			serverBoundaryFd,
			`${JSON.stringify({
				at: new Date().toISOString(),
				monotonicNs: process.hrtime.bigint().toString(),
				runId,
				pid: process.pid,
				threadId,
				stage,
				...fields,
			})}\n`
		);
	} catch {
		// Diagnostic write failures must not propagate into Harper's request path.
	}
}

function requestId(request) {
	const value = request?.headers?.['x-repro-id'];
	return Array.isArray(value) ? value[0] : value;
}

function socketFields(socket) {
	return {
		localAddress: socket?.localAddress,
		localPort: socket?.localPort,
		remoteAddress: socket?.remoteAddress,
		remotePort: socket?.remotePort,
		bytesRead: socket?.bytesRead,
		bytesWritten: socket?.bytesWritten,
		socketDestroyed: socket?.destroyed,
	};
}

diagnosticsChannel.subscribe('http.server.request.start', ({ request, response, socket }) => {
	const id = requestId(request);
	if (!id) return;
	serverBoundary('http_server_request_start', {
		requestId: id,
		method: request.method,
		url: request.url,
		acceptEncoding: request.headers?.['accept-encoding'],
		contentLength: request.headers?.['content-length'],
		...socketFields(socket),
	});

	request.once('aborted', () => {
		serverBoundary('http_server_request_aborted', { requestId: id, ...socketFields(socket) });
	});
	request.once('error', (error) => {
		serverBoundary('http_server_request_error', {
			requestId: id,
			error: error?.stack || String(error),
			...socketFields(socket),
		});
	});
	response.once('finish', () => {
		serverBoundary('server_response_finish_event', {
			requestId: id,
			statusCode: response.statusCode,
			contentType: response.getHeader?.('content-type'),
			contentEncoding: response.getHeader?.('content-encoding'),
			contentLength: response.getHeader?.('content-length'),
			transferEncoding: response.getHeader?.('transfer-encoding'),
			writableEnded: response.writableEnded,
			writableFinished: response.writableFinished,
			...socketFields(socket),
		});
	});
	response.once('close', () => {
		serverBoundary('server_response_close_event', {
			requestId: id,
			statusCode: response.statusCode,
			writableEnded: response.writableEnded,
			writableFinished: response.writableFinished,
			...socketFields(socket),
		});
	});
	response.once('error', (error) => {
		serverBoundary('server_response_error', {
			requestId: id,
			error: error?.stack || String(error),
			...socketFields(socket),
		});
	});
});

diagnosticsChannel.subscribe('http.server.response.finish', ({ request, response, socket }) => {
	const id = requestId(request);
	if (!id) return;
	serverBoundary('http_server_response_finish', {
		requestId: id,
		statusCode: response.statusCode,
		contentType: response.getHeader?.('content-type'),
		contentEncoding: response.getHeader?.('content-encoding'),
		contentLength: response.getHeader?.('content-length'),
		transferEncoding: response.getHeader?.('transfer-encoding'),
		writableEnded: response.writableEnded,
		writableFinished: response.writableFinished,
		...socketFields(socket),
	});
});

serverBoundary('preload_started');
process.once('exit', (code) => serverBoundary('environment_exit', { code }));

const active = new Map();
const interesting = /commit|rocksdb|transaction/i;
const asyncHookTrace = process.env.ISSUE_1785_ASYNC_HOOK_TRACE === '1';
const registryStatusCapture = process.env.ISSUE_1785_REGISTRY_STATUS_CAPTURE === '1';
if (asyncHookTrace) {
	asyncHooks.createHook({
		init(asyncId, type, triggerAsyncId) {
			if (interesting.test(type)) {
				active.set(asyncId, {
					asyncId,
					type,
					triggerAsyncId,
					createdAt: Date.now(),
					stack: new Error().stack,
				});
			}
		},
		destroy(asyncId) {
			active.delete(asyncId);
		},
		promiseResolve(asyncId) {
			active.delete(asyncId);
		},
	}).enable();
}

if (registryStatusCapture || asyncHookTrace) {
	process.on('SIGUSR2', () => {
		try {
			const diagnosticsDir = path.resolve(process.env.ISSUE_1785_DIAGNOSTICS_DIR || process.cwd());
			const requestPath = process.env.ISSUE_1785_DIAGNOSTICS_REQUEST;
			if (!requestPath) throw new Error('Missing ISSUE_1785_DIAGNOSTICS_REQUEST');
			const request = JSON.parse(fs.readFileSync(requestPath, 'utf8'));
			const outputPath = path.resolve(request.outputPath);
			if (!outputPath.startsWith(`${diagnosticsDir}${path.sep}`)) {
				throw new Error(`Refusing registry snapshot path outside diagnostics directory: ${outputPath}`);
			}
			const snapshot = {
				requestId: request.requestId,
				pid: process.pid,
				threadId,
				capturedAt: new Date().toISOString(),
				registryStatus: null,
				registryStatusError: null,
				registryStatusCapture,
				asyncHookTrace,
				active: [...active.values()].map((entry) => ({
					...entry,
					ageMs: Date.now() - entry.createdAt,
				})),
			};
			if (registryStatusCapture) {
				try {
					const registryModule = process.env.ISSUE_1785_REGISTRY_STATUS_MODULE;
					if (!registryModule || !path.isAbsolute(registryModule)) {
						throw new Error('Registry capture requires an absolute synchronized module path');
					}
					const rocksdbEntry = require.resolve(registryModule);
					snapshot.registryStatus = require(rocksdbEntry).registryStatus();
				} catch (error) {
					snapshot.registryStatusError = error?.stack || String(error);
				}
			}
			fs.mkdirSync(path.dirname(outputPath), { recursive: true });
			const temporaryPath = `${outputPath}.${process.pid}.${Date.now()}.tmp`;
			fs.writeFileSync(temporaryPath, JSON.stringify(snapshot, null, 2));
			fs.renameSync(temporaryPath, outputPath);
		} catch (error) {
			serverBoundary('registry_snapshot_error', { error: error?.stack || String(error) });
		}
	});
}
