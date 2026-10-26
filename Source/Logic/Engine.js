self.Shard = self.Shard || {};
(function () {
let onmessageImpl; const fetch = (...a) => Shard.fetch(...a);
// HTTP read worker + persistent block cache: serves every file read of the engine threads (platform/file/httpfs_wasm.cpp).
//
// Engine threads used to read with their own synchronous XMLHttpRequest, behind a service worker that cached the blocks. Each response is a fresh ArrayBuffer (plus the
// request's own copy of the body) that the browser frees only when that worker's GC runs, and an engine thread that is mostly inside wasm or blocked in Atomics.wait
// almost never does: the bytes read piled up as ~1.5 GB of renderer memory (reproduced with 30 blank workers reading 1.8 GB: 3.6 GB working set, whatever is done to
// the buffers afterwards), and the service worker added another ~0.9 GB of its own.
// This worker has an event loop and streams every response chunk by chunk straight into a persistent store in the Origin Private File System; reads are then served
// from the store into the shared wasm heap. No JavaScript buffers are involved, so nothing has to be garbage collected.
//
// Store: `store.bin` is append-only. A range fetch reserves room at the end (whole 256 KB blocks of the file), streams the body into it, and records where every block
// went in `journal.bin` (16-byte entries: file id, block, offset low, offset high) after the data has been flushed. The journal header carries the manifest version;
// another version (or a foreign magic) starts an empty store. Without OPFS (or when another tab has the store open: sync access handles are exclusive) blocks are
// only kept in a 48 MB memory cache.
//
// Protocol with the engine threads (all in the shared wasm heap, `table` = address of an Int32 table, see httpfs_wasm.cpp):
//   header: [0] doorbell (incremented by every request or hint), [1] slot counter (each engine thread takes one slot on its first read),
//           [2] word offset of the hint ring, [3] its entries, [4] hints claimed by the engine, [5] hints consumed here
//   slot i (16 words at 16 + 16*i): [0] state 0 idle / 1 requested / 3 taken by this worker / 2 done, [1] file id, [2..3] offset, [4..5] destination address, [6] length, [7] result (bytes or -1)
//   hint ring (4 words per entry): file id, offset low, offset high, length (written last; 0 = free): a read the engine has queued and will perform later, one at a time (the
//   streamer's single reader thread); fetching it now, HINT_PAR at a time, turns ~3 reads/s (one round trip each) into as many as the link carries. See drainHints.
'use strict';
let mem, HEAP32, HEAPU8, table;
let files = [], base = '', bc = null, pendingBytes = 0, lastPost = 0, noHints = false, dataQuery = '';		// noHints: ?nohints=1 (diagnostics), see drainHints; dataQuery: ?v=<manifest version> on every data URL
// Store block size 4 KB. The engine mounts ~1,200 archives at boot and reads only each one's table of contents (16 bytes, the entries, the names: median 3 KB, 4.9 MB for all
// of them, measured with ?trace=1); fetching 256 KB (first version) or 16 KB blocks plus a growing read-ahead (second) made the boot download 25x larger for those files.
// Read-ahead now only follows *large* sequential reads (streamed resources), see serve().
const BS = 4096, MAX_RUN = 256, MAX_AHEAD = 512 * 1024, FIRST_AHEAD = 64 * 1024, AHEAD_MIN_READ = 65536;
const MBS = 65536;		// block size of the memory-only fallback (no store)
let remoteLog = false;		// ?log=1 on the page (loader.js passes it in the init message): this worker's diagnostics go to the dev server
function log(text) { if (remoteLog) fetch('/log', { method: 'POST', body: text }).catch(() => {}); }

const pathIndex = new Map();
const fileBytes = new Map();		// diagnostics: network bytes per file path, top of the list goes to the server log every 25 MB
let statTotal = 0, statNext = 25 * 1048576, statT0 = performance.now();
function tally(f, n) {
	fileBytes.set(f.path, (fileBytes.get(f.path) || 0) + n);
	statTotal += n;
	if (statTotal >= statNext) {
		statNext += 25 * 1048576;
		const top = [...fileBytes].sort((a, b) => b[1] - a[1]).slice(0, 10).map(([p, b]) => p.split('/').slice(-2).join('/') + ' ' + (b / 1048576 | 0) + 'MB').join(' | ');
		const ext = new Map(), sizes = [0, 0, 0, 0];		// bytes by extension; bytes by fetched amount per file: <1 MB, <8 MB, <32 MB, more
		for (const [pth, b] of fileBytes) {
			const e = (pth.match(/\.(\w+)$/) || [, '?'])[1]; ext.set(e, (ext.get(e) || 0) + b);
			sizes[b < 1048576 ? 0 : b < 8388608 ? 1 : b < 33554432 ? 2 : 3] += b;
		}
		log('[io] by extension: ' + [...ext].sort((a, b) => b[1] - a[1]).slice(0, 8).map(([e, b]) => e + ' ' + (b / 1048576 | 0) + 'MB').join(' ') + ' | by per-file bytes: <1MB ' + (sizes[0] / 1048576 | 0) + ' <8MB ' + (sizes[1] / 1048576 | 0) + ' <32MB ' + (sizes[2] / 1048576 | 0) + ' MB');
		const r = reqStats, mb = (b) => (b / 1048576).toFixed(0);
		let wholeN = 0, wholeB = 0, partN = 0, partB = 0; const wholeBig = [];
		for (const [pth, b] of fileBytes) {
			const f = files[pathIndex.get(pth)];
			if (f.size > 262144 && b >= 0.9 * f.size) { wholeN++; wholeB += b; wholeBig.push([pth, b]); } else { partN++; partB += b; }
		}
		wholeBig.sort((a, b) => b[1] - a[1]);
		log('[io] files read (almost) completely: ' + wholeN + ' = ' + (wholeB / 1048576 | 0) + ' MB; everything else: ' + partN + ' files = ' + (partB / 1048576 | 0) + ' MB; biggest whole reads: ' + wholeBig.slice(0, 12).map(([pth, b]) => pth.split('/').slice(-2).join('/') + ' ' + (b / 1048576 | 0)).join(' | '));
		log('[io] engine requests: ' + r.n + ' (' + mb(r.bytes) + ' MB asked) <=64K: ' + r.small[0] + ' (' + mb(r.small[1]) + ' MB), <=1M: ' + r.mid[0] + ' (' + mb(r.mid[1]) + ' MB), >1M: ' + r.big[0] + ' (' + mb(r.big[1]) + ' MB); starting in the first 1 MB of a file: ' + r.head[0] + ' (' + mb(r.head[1]) + ' MB)');
		log('[io] ' + ((performance.now() - statT0) / 1000 | 0) + 's ' + (statTotal / 1048576 | 0) + ' MB fetched, ' + fileBytes.size + ' files; top: ' + top);
	}
}
const reqStats = { n: 0, bytes: 0, small: [0, 0], mid: [0, 0], big: [0, 0], head: [0, 0] };		// diagnostics: requests by size class; `head` = starting in the first 1 MB of a file
// ?log=1: every 5 s, how the network is used (how many fetches are in flight is the speed: a fetch costs a round trip) and how often and how long the engine waited for it
const netStat = { started: 0, active: 0, maxActive: 0, demand: 0, demandMiss: 0, demandWaitMs: 0, cold: 0, slowLogged: 0 };		// cold: reads that had to start their own fetch (nobody hinted them); the other misses joined a fetch in flight (hinted, but not finished yet)
function startNetStats() {
	let last = { started: 0, demand: 0, demandMiss: 0, demandWaitMs: 0, bytes: 0, cold: 0 }, t = performance.now();
	setInterval(() => {
		const now = performance.now(), s = (now - t) / 1000, mb = (statTotal - last.bytes) / 1048576;
		const started = netStat.started - last.started, demand = netStat.demand - last.demand, miss = netStat.demandMiss - last.demandMiss, wait = netStat.demandWaitMs - last.demandWaitMs, cold = netStat.cold - last.cold;
		t = now; last = { started: netStat.started, demand: netStat.demand, demandMiss: netStat.demandMiss, demandWaitMs: netStat.demandWaitMs, bytes: statTotal, cold: netStat.cold };
		if (!started && !demand) return;
		log('[io] net ' + s.toFixed(0) + ' s: ' + mb.toFixed(1) + ' MB (' + (mb / s).toFixed(2) + ' MB/s), fetches started ' + started + ', in flight now ' + netStat.active + ' (most ' + netStat.maxActive + '), engine reads ' + demand + ', of which ' + miss + ' waited for the network (' + cold + ' not hinted; ' + (miss ? (wait / miss).toFixed(0) : 0) + ' ms each), hint queue ' + hintQueue.length + ', hints seen ' + hintsSeen + ' fetched ' + hintsFetched);
		netStat.maxActive = netStat.active;
	}, 5000);
}
let traceOn = false, traceBuf = [], traceN = 0;
function noteTrace(id, off, len) {		// ?trace=1: every engine request (file index, offset, length), posted in batches: tools analyse them offline
	if (traceN++ > 60000) return;
	traceBuf.push(id + ',' + off + ',' + len);
	if (traceBuf.length >= 2000) { log('[trace] ' + traceBuf.join(';')); traceBuf = []; }
}
function noteRequest(off, len) {
	const r = reqStats; r.n++; r.bytes += len;
	const c = len <= 65536 ? r.small : len <= 1048576 ? r.mid : r.big; c[0]++; c[1] += len;
	if (off < 1048576) { r.head[0]++; r.head[1] += len; }
}
function report(n) {
	pendingBytes += n;
	const now = performance.now();
	if (now - lastPost > 400) { lastPost = now; bc.postMessage({ dl: pendingBytes }); pendingBytes = 0; }
}

// ---- persistent store --------------------------------------------------------------------------------------------------------------------------------------
let sh = null, jh = null, storeEnd = 0, journalEnd = 16;
const index = new Map();		// id * 1048576 + block -> offset in store.bin
const pendingJournal = [];
const inflight = new Map();		// same key -> Promise of the run fetching the block
const memCache = new Map();		// fallback without a store: key -> Uint8Array (LRU)
let memBytes = 0;
const blockLen = (f, block) => Math.min(BS, f.size - block * BS);
// The server's copy of a file is shorter than the manifest says (it changed after the manifest was made: serve.py warns at start): from now on the file is that long, so
// reads past its end come back short (end of file) instead of failing over and over (the engine retries a failed read forever: CFileMgr::ReadLine on loadingtime.dat).
function shrink(f, size) {
	if (size >= f.size) return;
	log('[io] ' + f.path + ' is ' + size + ' bytes on the server, not ' + f.size + ' as the manifest says: reading it as ' + size + ' bytes (regenerate the manifest)');
	f.size = size;
}
// Indexes the blocks a..b of a run of file f stored at `offset`, of which `got` of `fullBytes` bytes arrived (fewer: the file ends inside the run).
function indexRun(id, f, a, b, offset, got, fullBytes) {
	const keep = (k) => { index.set(id * 1048576 + k, offset + (k - a) * BS); pendingJournal.push([id, k, offset + (k - a) * BS]); };
	if (got >= fullBytes) { for (let k = a; k <= b; k++) keep(k); return; }
	shrink(f, a * BS + got);
	const whole = Math.floor(got / BS);
	for (let k = a; k < a + whole; k++) keep(k);
	// The file's new last block, partly filled: this session only. The journal would bring it back next time under the manifest's longer size, and reads would run past its
	// bytes into whatever follows in the store.
	if (got % BS) index.set(id * 1048576 + a + whole, offset + whole * BS);
}

async function openStore(version) {
	try {
		const root = await navigator.storage.getDirectory();
		const dir = await root.getDirectoryHandle('gamedata', { create: true });
		// A reload while the previous page's io worker is still shutting down finds the files locked (sync access handles are exclusive): wait for it to let go.
		const openHandle = async (name) => {
			for (let attempt = 0; ; attempt++) {
				try { return await (await dir.getFileHandle(name, { create: true })).createSyncAccessHandle(); }
				catch (e) { if (attempt >= 40 || e.name !== 'NoModificationAllowedError') throw e; await new Promise((r) => setTimeout(r, 250)); }		// up to 10 s
			}
		};
		const s = await openHandle('store.bin');
		let j;
		try { j = await openHandle('journal.bin'); } catch (e) { s.close(); throw e; }
		const head = new DataView(new ArrayBuffer(16));
		let ok = false;
		if (j.getSize() >= 16) {
			j.read(new Uint8Array(head.buffer), { at: 0 });
			ok = head.getUint32(0, true) === 0x4a415449 && head.getFloat64(8, true) === version;
		}
		if (!ok) {
			s.truncate(0); j.truncate(0);
			head.setUint32(0, 0x4a415449, true); head.setFloat64(8, version, true);
			j.write(new Uint8Array(head.buffer), { at: 0 });
			j.flush();
		}
		storeEnd = s.getSize();
		const size = j.getSize();
		const n = Math.floor((size - 16) / 16);
		const buf = new Uint8Array(n * 16);
		if (n) j.read(buf, { at: 16 });
		const dv = new DataView(buf.buffer);
		let good = 0;
		for (let i = 0; i < n; i++) {
			const id = dv.getUint32(i * 16, true), block = dv.getUint32(i * 16 + 4, true), off = dv.getUint32(i * 16 + 8, true) + dv.getUint32(i * 16 + 12, true) * 4294967296;
			const f = files[id];
			if (f && off + blockLen(f, block) <= storeEnd) { index.set(id * 1048576 + block, off); good++; }
		}
		journalEnd = 16 + n * 16;
		sh = s; jh = j;
		log('[io] persistent store: ' + good + ' blocks (' + (good * BS / 1048576 | 0) + ' MB), store.bin ' + (storeEnd / 1048576 | 0) + ' MB');
	} catch (e) {
		sh = jh = null;
		log('[io] no persistent store (' + e.message + '): blocks are cached in memory only');
	}
}

// ---- boot read set: recorded with ?record=1, replayed at page load ----------------------------------------------------------------------------------------
// The engine reads (almost) the same ~600 MB of archive headers and start-up data on every boot. A run with ?record=1 logs the block ranges per file in order of first
// touch (POST /log, record_bootset.py extracts them); every later page load fetches that set right away, with several requests in flight, in parallel with the download
// and start-up of the engine instead of one blocking request at a time from its threads.
let recording = false;
const touched = new Map();		// path -> [[first, last], ...]
function recordTouch(id, a, b) {		// byte range actually asked for by the engine (no read-ahead, independent of the block size)
	const p = files[id].path;
	let r = touched.get(p);
	if (!r) { r = []; touched.set(p, r); if (touched.size === 1) setTimeout(dumpRecording, 75000); }
	r.push([a, b]);
}
function dumpRecording() {
	const out = [];
	for (const [p, r] of touched) {
		r.sort((x, y) => x[0] - y[0]);
		const m = [];
		for (const [a, b] of r) { const l = m[m.length - 1]; if (l && a <= l[1] + 4096) l[1] = Math.max(l[1], b); else m.push([a, b]); }
		out.push([p, m]);
	}
	log('[bootset] ' + JSON.stringify(out));
}

// An overloaded host answers 503/500/429 (seen 2026-10-06: 10,000 visitors in a day, thousands of error responses, and the engine quits when a data file cannot be read): such an
// answer, or none, is retried up to 8 times with growing, jittered waits (~20 s in all). Only the start of a response is retried (nothing of its body has been used yet).
async function fetchRetry(url, init) {
	for (let attempt = 0; ; attempt++) {
		let res = null, err = null;
		try { res = await fetch(url, init); } catch (e) { err = e; }
		if (res && res.status < 500 && res.status !== 429) return res;
		if (attempt >= 7) { if (res) return res; throw err; }
		netStat.retries = (netStat.retries || 0) + 1;
		await new Promise((r) => setTimeout(r, Math.min(5000, 300 * 2 ** attempt) * (0.5 + Math.random())));
	}
}
async function sha1Hex(s) { return Array.from(new Uint8Array(await crypto.subtle.digest('SHA-1', new TextEncoder().encode(s))), (b) => b.toString(16).padStart(2, '0')).join(''); }
let dataVersion = '';		// the manifest's version (set when it is loaded): part of a cached batch's name
// One POST /data/batch answers a list of block runs with one streamed body: thousands of small archive pieces cost one round trip per batch instead of one each.
// The boot set's batches are the same for every visitor (`wanted` marks the files this visitor still needs; the rest of the batch is read and dropped), so the host keeps each one as a
// static file named after a hash of its request (host/index.php save_batch): it is asked for with a plain GET first, which Cloudflare caches, and only if that fails (not built yet,
// an old host, no DecompressionStream) does the POST build it.
function batchFetch(runsIn, compressed, wanted) {
	const runs = runsIn.map((r) => {
		const f = files[r.id], bytes = (r.b - r.a) * BS + blockLen(f, r.b), skip = !!wanted && !wanted.has(r.id), offset = skip ? 0 : storeEnd;
		if (!skip) storeEnd += bytes;
		return { id: r.id, a: r.a, b: r.b, f, bytes, offset, skip };
	});
	netStat.started++; if (++netStat.active > netStat.maxActive) netStat.maxActive = netStat.active;
	const p = (async () => {
		const body = JSON.stringify(runs.map((r) => [r.f.path, r.a * BS, r.a * BS + r.bytes - 1]));
		let lens = runs.map((r) => r.bytes);
		const consume = async (reader) => {
			let ri = 0, inRun = 0;
			while (ri < runs.length && lens[ri] === 0) ri++;
			for (;;) {
				const { done, value } = await reader.read();
				if (done) break;
				report(value.length);
				for (let pos = 0; pos < value.length && ri < runs.length;) {
					const r = runs[ri], n = Math.min(value.length - pos, lens[ri] - inRun);
					if (!r.skip) { sh.write(value.subarray(pos, pos + n), { at: r.offset + inRun }); tally(r.f, n); }
					inRun += n; pos += n;
					if (inRun === lens[ri]) { ri++; inRun = 0; while (ri < runs.length && lens[ri] === 0) ri++; }
				}
			}
			if (ri !== runs.length) throw new Error('short batch answer: ' + ri + ' of ' + runs.length + ' runs');
		};
		let cached = false;
		if (compressed && dataVersion && self.crypto && crypto.subtle && typeof DecompressionStream !== 'undefined') {
			try {
				const res = await fetch(base + 'batchc/' + await sha1Hex(dataVersion + ':' + body) + '.bin' + dataQuery, { priority: 'low' });
				if (res.ok && res.body) { await consume(res.body.pipeThrough(new DecompressionStream('gzip')).getReader()); cached = true; netStat.batchCached = (netStat.batchCached || 0) + 1; }
			} catch (e) { /* not built yet or unusable: the POST below builds and sends it (blocks written so far are written again at the same places) */ }
		}
		if (!cached) {
			const res = await fetchRetry(base + (compressed ? 'batch?gz=1' + (dataVersion ? '&c=1&v=' + encodeURIComponent(dataVersion) : '') : 'batch'), { method: 'POST', priority: 'low', body });
			if (!res.ok) throw new Error('HTTP ' + res.status + ' for a batch');
			// the length of each range as sent (a range is clamped at the end of the server's copy of the file); without the header, the lengths asked for
			const sent = (res.headers.get('X-Run-Lengths') || '').split(',').map(Number);
			lens = sent.length === runs.length && sent.every((n, i) => n >= 0 && n <= runs[i].bytes) ? sent : runs.map((r) => r.bytes);
			await consume(res.body.getReader());
		}
		runs.forEach((r, i) => { if (!r.skip) indexRun(r.id, r.f, r.a, r.b, r.offset, lens[i], r.bytes); });
		scheduleFlush();
	})();
	const done = () => { netStat.active--; for (const r of runs) if (!r.skip) for (let k = r.a; k <= r.b; k++) inflight.delete(r.id * 1048576 + k); };
	for (const r of runs) if (!r.skip) for (let k = r.a; k <= r.b; k++) inflight.set(r.id * 1048576 + k, p);
	p.then(done, done);
	return p;
}

// Lanes: the host answers a Range request (Apache) at a few hundred KB/s per stream whatever the link is, and the speed grows with the number of streams (measured from here:
// 6 in flight 3.4 MB/s, 32 3.6, 64 7.1, 128 14.1 MB/s): the boot set (~580 MB) is fetched as ranges, RUN_LANES at a time. Compressible small files still go through the host's
// PHP (compressed batches), few at a time: PHP answers about 16 requests at once.
const RUN_LANES = 32, BATCH_LANES = 4, RUN_GAP = 64;		// RUN_GAP: blocks; two ranges of a file closer than this are fetched as one (the bytes between are read next to them)
async function prefetch(name) {
	let set;
	try { const r = await fetchRetry(base + name, { cache: 'no-store' }); if (!r.ok) return; set = await r.json(); } catch (e) { return; }
	// in boot order: compressible small files whole, in compressed batches; everything else as runs of at most MAX_RUN blocks (1 MB)
	const runs = [], batches = [];
	let cbatch = [], cbytes = 0;
	const addRuns = (id, a, b) => { for (let k = a; k <= b; k += MAX_RUN) runs.push({ id, a: k, b: Math.min(b, k + MAX_RUN - 1) }); };
	for (const [path, ranges] of set) {
		const id = pathIndex.get(path);
		if (id === undefined) continue;
		const f = files[id], lastBlock = Math.ceil(f.size / BS) - 1;
		if (COMPRESSIBLE.test(f.path) && f.size <= WHOLE_MAX) {		// small compressible files: whole files, several per request, compressed by the server
			cbatch.push({ id, a: 0, b: lastBlock }); cbytes += f.size;
			if (cbytes >= 4194304 || cbatch.length >= 300) { batches.push(cbatch); cbatch = []; cbytes = 0; }
			continue;
		}
		let cur = null;
		for (const [x, y] of ranges) {
			const a = Math.floor(x / BS), b = Math.min(Math.floor(y / BS), lastBlock);
			if (cur && a <= cur.b + RUN_GAP) cur.b = Math.max(cur.b, b);
			else { if (cur) addRuns(id, cur.a, cur.b); cur = { a, b }; }
		}
		if (cur) addRuns(id, cur.a, cur.b);
	}
	if (cbatch.length) batches.push(cbatch);
	const t0 = performance.now();
	log('[io] prefetching the boot set: ' + set.length + ' files, ' + runs.length + ' ranges, ' + batches.length + ' compressed batches');
	let nextRun = 0, nextBatch = 0;
	const runLane = async () => {
		while (nextRun < runs.length) {
			const r = runs[nextRun++];
			try { await ensureBlocks(r.id, r.a, r.b, true); } catch (e) { log('[io] prefetch failed: ' + e.message); }		// blocks already stored or on their way cost nothing
		}
	};
	const batchLane = async () => {
		while (nextBatch < batches.length) {
			const full = batches[nextBatch++], wanted = new Set(full.filter((it) => untouched(it.id, files[it.id])).map((it) => it.id));		// files the engine already fetched meanwhile are dropped from the answer, not from the request: the request is the same for everybody
			try { if (wanted.size) await batchFetch(full, true, wanted); } catch (e) { log('[io] prefetch failed: ' + e.message); }
		}
	};
	await Promise.all([...Array.from({ length: RUN_LANES }, runLane), ...Array.from({ length: BATCH_LANES }, batchLane)]);
	log('[io] boot set prefetched in ' + ((performance.now() - t0) / 1000 | 0) + ' s, ' + (statTotal / 1048576 | 0) + ' MB fetched so far; ' + (netStat.batchCached || 0) + ' of ' + batches.length + ' batches from the host\'s static copies, ' + (netStat.retries || 0) + ' retried requests');
}

let flushTimer = 0;
function writeJournal() {
	if (!pendingJournal.length || !jh || !sh) return;
	const n = pendingJournal.length;
	const buf = new DataView(new ArrayBuffer(n * 16));
	pendingJournal.forEach((e, i) => { buf.setUint32(i * 16, e[0], true); buf.setUint32(i * 16 + 4, e[1], true); buf.setUint32(i * 16 + 8, e[2] % 4294967296, true); buf.setUint32(i * 16 + 12, Math.floor(e[2] / 4294967296), true); });
	pendingJournal.length = 0;
	try {
		sh.flush();		// the data first, then the entries that point at it
		jh.write(new Uint8Array(buf.buffer), { at: journalEnd });
		journalEnd += n * 16;
		jh.flush();
	} catch (e) { log('[io] journal write failed: ' + e.message); }
}
function scheduleFlush() {
	if (flushTimer || !jh) return;
	flushTimer = setTimeout(() => { flushTimer = 0; writeJournal(); }, 2000);
}

// ---- fetching --------------------------------------------------------------------------------------------------------------------------------------------------
// Streams bytes [start, end] of file f; onChunk(u8, positionInRange) receives the body as it arrives. `low`: speculative (boot set, read-ahead): the browser serves it after everything
// else on the connection (fetch priority), so that a read the engine is blocked on is not queued behind megabytes of it (measured: engine reads waited up to 6.6 s behind 32 prefetch streams).
async function fetchRange(f, start, end, onChunk, whole, low) {
	const local = self.Shard && Shard.files && Shard.files.get('data/' + f.path);
	if (local) {
		const bytes = new Uint8Array(await local.slice(start, end + 1).arrayBuffer());
		report(bytes.length); tally(f, bytes.length);
		onChunk(bytes, 0);
		return bytes.length;
	}
	netStat.started++; if (++netStat.active > netStat.maxActive) netStat.maxActive = netStat.active;
	try { return await fetchRangeRaw(f, start, end, onChunk, whole, low); } finally { netStat.active--; }
}
async function fetchRangeRaw(f, start, end, onChunk, whole, low) {
	const url = base + f.path.split('/').map(encodeURIComponent).join('/') + dataQuery;		// ?v=<manifest version>: the same URL always has the same bytes, so the host (and Cloudflare, with a rule for /data/) may cache it for ever
	// no-store: the host's own static serving of a range (Apache, host/data/.htaccess) sends no Cache-Control, and Chrome would keep every 206 in its HTTP cache next to this store
	const init = { cache: 'no-store', priority: low ? 'low' : 'high' };
	if (!whole) init.headers = { Range: 'bytes=' + start + '-' + end };		// whole: the server sends a compressed copy, the browser decodes it
	const res = await fetchRetry(url, init);
	if (res.status !== 206 && res.status !== 200) throw new Error('HTTP ' + res.status + ' for ' + f.path);
	let skip = res.status === 200 ? start : 0;		// a server that ignores Range sends the whole file
	const total = end - start + 1;
	const reader = res.body.getReader();
	let pos = 0;
	for (;;) {
		const { done, value } = await reader.read();
		if (done) break;
		report(value.length); tally(f, value.length);
		let chunk = value;
		if (skip) {
			const drop = Math.min(skip, chunk.length);
			skip -= drop; chunk = chunk.subarray(drop);
		}
		if (chunk.length > total - pos) chunk = chunk.subarray(0, total - pos);
		if (chunk.length) { onChunk(chunk, pos); pos += chunk.length; }
		if (pos >= total) { reader.cancel().catch(() => {}); break; }
	}
	return pos;
}

// Makes sure blocks first..last of file id are in the store; returns when they are.
// Compressible small files (shader effects, metadata) are fetched whole, compressed by the server: the engine reads them completely anyway.
const COMPRESSIBLE = /\.(fxc|meta|xml|dat|ymt|txt|csv|gfx|json|sps|cfg)$/i, WHOLE_MAX = 8 * 1048576;
function untouched(id, f) {
	if (!COMPRESSIBLE.test(f.path) || f.size > WHOLE_MAX) return false;
	for (let b = 0, n = Math.ceil(f.size / BS); b < n; b++) if (index.has(id * 1048576 + b) || inflight.has(id * 1048576 + b)) return false;
	return true;
}
const SLICE_BLOCKS = 32;		// 128 KB: see startRun
async function ensureBlocks(id, first, last, low) {
	const f = files[id], waits = [];
	last = Math.min(last, Math.ceil(f.size / BS) - 1);		// the file may have turned out shorter than the manifest says (shrink)
	if (first > last) return;
	let runStart = -1;
	if (untouched(id, f)) { first = 0; last = Math.ceil(f.size / BS) - 1; }
	const whole = first === 0 && last === Math.ceil(f.size / BS) - 1 && untouched(id, f);
	const startRun = (a, b, wholeFile) => {
		const offset = storeEnd, bytes = (b - a) * BS + blockLen(f, b);		// a run is whole blocks of the file: only the last can be short
		storeEnd += bytes;
		const p = (async () => {
			// A read the engine may be blocked on (not low) is cut into slices fetched side by side: one stream through the host moves ~0.15 MB/s after its round trip of ~0.6 s (a 512 KB
			// read took 2-5 s, measured), so eight of them in parallel finish in about a second. Speculative runs (low) stay whole: their speed is the number in flight, not their latency.
			const slice = wholeFile || low ? b - a + 1 : SLICE_BLOCKS, jobs = [];
			for (let s = a; s <= b; s += slice) {
				const e = Math.min(b, s + slice - 1), pos = (s - a) * BS, n = (e - s) * BS + blockLen(f, e);
				jobs.push(fetchRange(f, s * BS, s * BS + n - 1, (chunk, at) => sh.write(chunk, { at: offset + pos + at }), wholeFile, low).then((g) => [g, n]));
			}
			let got = 0;
			for (const [g, n] of await Promise.all(jobs)) { got += g; if (g < n) break; }		// a short slice: the file ends there
			indexRun(id, f, a, b, offset, got, bytes);
			scheduleFlush();
		})();
		for (let k = a; k <= b; k++) inflight.set(id * 1048576 + k, p);
		p.then(() => { for (let k = a; k <= b; k++) inflight.delete(id * 1048576 + k); }, () => { for (let k = a; k <= b; k++) inflight.delete(id * 1048576 + k); });
		waits.push(p);
	};
	if (whole) { startRun(0, last, true); await Promise.all(waits); return; }
	for (let b = first; b <= last + 1; b++) {
		const need = b <= last && !index.has(id * 1048576 + b) && !inflight.has(id * 1048576 + b);
		if (need && runStart < 0) runStart = b;
		if (runStart >= 0 && (!need || b - runStart + 1 > MAX_RUN)) {
			startRun(runStart, b - 1);
			runStart = need ? b : -1;
		}
		if (b <= last && inflight.has(id * 1048576 + b)) waits.push(inflight.get(id * 1048576 + b));
	}
	await Promise.all(waits);
}

const seq = new Map();		// file id -> { end: offset after the last read, ahead: current read-ahead bytes }
let sharedReadFails = false;
// Copies [off, off + len) of file id from the store into the heap at dst.
function readFromStore(id, off, len, dst) {
	let done = 0;
	while (done < len) {
		const pos = off + done, block = Math.floor(pos / BS);
		let storeOff = index.get(id * 1048576 + block) + (pos - block * BS), n = Math.min(len - done, (block + 1) * BS - pos);
		// merge the following blocks while they are contiguous in the store
		for (let b = block + 1; done + n < len; b++) {
			const nextOff = index.get(id * 1048576 + b);
			if (nextOff === undefined || nextOff !== storeOff + n) break;
			n += Math.min(len - done - n, BS);
		}
		let got;
		if (!sharedReadFails) {
			try { got = sh.read(HEAPU8.subarray(dst + done, dst + done + n), { at: storeOff }); }
			catch (e) { sharedReadFails = true; log('[io] store read into the shared heap failed (' + e.message + '): going through a temporary buffer'); }
		}
		if (sharedReadFails) {
			const tmp = new Uint8Array(n);
			got = sh.read(tmp, { at: storeOff });
			HEAPU8.set(tmp, dst + done);
		}
		if (got !== n) throw new Error('store read returned ' + got + ' of ' + n);
		done += n;
	}
}

// ---- without a store ---------------------------------------------------------------------------------------------------------------------------------------
async function getMemBlock(id, block) {
	const key = id * 1048576 + block;
	const hit = memCache.get(key);
	if (hit) { memCache.delete(key); memCache.set(key, hit); return hit; }
	let p = inflight.get(key);
	if (!p) {
		const f = files[id];
		p = (async () => {
			let data = new Uint8Array(Math.min(MBS, f.size - block * MBS));
			let got = await fetchRange(f, block * MBS, block * MBS + data.length - 1, (chunk, at) => data.set(chunk, at));
			if (got < data.length) { shrink(f, block * MBS + got); data = data.subarray(0, got); }
			memCache.set(key, data); memBytes += data.length;
			while (memBytes > 128 * 1048576) { const old = memCache.keys().next().value; memBytes -= memCache.get(old).length; memCache.delete(old); }
			return data;
		})();
		inflight.set(key, p);
		p.then(() => inflight.delete(key), () => inflight.delete(key));
	}
	return p;
}

// Shard (local files, no store): a latency-tolerant reader. Small reads come from 64 KB blocks fetched in parallel; big reads are one request for exactly the bytes.
// The heap is an unshared memory here, so its views must be refreshed after every await (a grow detaches them).
let demand = 0;		// engine reads in flight: the prefetch below backs off while any is waiting
async function readWithoutStore(id, off, len, dst) {
	demand++; const t0 = performance.now();
	try { return await readLocal(id, off, len, dst); } finally { demand--; const d = performance.now() - t0, c = Shard.io || (Shard.io = { n: 0, b: 0, ms: 0, max: 0 }); c.n++; c.b += len; c.ms += d; if (d > c.max) c.max = d; }
}
async function readLocal(id, off, len, dst) {
	const f = files[id];
	if (len >= 4 * MBS) {
		const data = new Uint8Array(len);
		const got = await fetchRange(f, off, off + len - 1, (chunk, at) => data.set(chunk, at));
		views(); HEAPU8.set(got < len ? data.subarray(0, got) : data, dst);
		return got;
	}
	const first = Math.floor(off / MBS), last = Math.floor((off + len - 1) / MBS);
	const blocks = await Promise.all(Array.from({ length: last - first + 1 }, (_, i) => getMemBlock(id, first + i)));
	views();
	let done = 0;
	for (let k = 0; k < blocks.length && done < len; k++) {
		const pos = off + done, block = first + k, data = blocks[k];
		const inBlock = pos - block * MBS, n = Math.min(len - done, data.length - inBlock);
		if (n <= 0) break;
		HEAPU8.set(data.subarray(inBlock, inBlock + n), dst + done);
		done += n;
	}
	return done;
}
// Reads the small ranges of the boot set (archive tables of contents, ~90 MB in ~3,600 ranges) ahead, 16 at a time, so mounting the ~1,200 archives does not wait on one read after another.
async function localPrefetch(name) {
	let set; try { const r = await fetchRetry(base + name, { cache: 'no-store' }); if (!r.ok) return; set = await r.json(); } catch (e) { return; }
	const jobs = [];
	for (const [p, ranges] of set) { const id = pathIndex.get(p); if (id === undefined) continue; for (const [a, b] of ranges) if (b - a < 262144) jobs.push([id, Math.floor(a / MBS), Math.floor(b / MBS)]); }
	const st = Shard.prefetch = { total: jobs.length, done: 0 };
	let next = 0;
	let busy = 0;
	const lane = async () => { for (;;) { while (demand > 0 && busy >= 2) await new Promise((r) => setTimeout(r, 15)); const i = next++; if (i >= jobs.length || memBytes > 160 * 1048576) return; const [id, a, b] = jobs[i]; busy++; try { const ps = []; for (let k = a; k <= b; k++) ps.push(getMemBlock(id, k)); await Promise.all(ps); } catch (e) {} busy--; st.done++; } };
	await Promise.all(Array.from({ length: 16 }, lane));
}

// ---- requests ---------------------------------------------------------------------------------------------------------------------------------------------------
function views() {
	if (HEAPU8.length !== mem.buffer.byteLength) { HEAP32 = new Int32Array(mem.buffer); HEAPU8 = new Uint8Array(mem.buffer); }
}

async function serve(slot) {
	views();
	const w = Math.floor(table / 4) + 16 + 16 * slot;		// word index of the slot (no bit shift: the memory can grow past 4 GB)
	const id = HEAP32[w + 1], off = (HEAP32[w + 2] >>> 0) + (HEAP32[w + 3] >>> 0) * 4294967296;
	const dst = (HEAP32[w + 4] >>> 0) + (HEAP32[w + 5] >>> 0) * 4294967296;
	let len = HEAP32[w + 6];
	let result = -1;
	try {
		const f = files[id];
		noteRequest(off, len); netStat.demand++;
		if (traceOn) noteTrace(id, off, len);
		if (off >= f.size) result = 0;
		else {
			if (off + len > f.size) len = f.size - off;
			if (sh) {
				// read-ahead: a read that continues the previous one of this file (a sequential scan) also fetches the next bytes, doubling up to MAX_AHEAD; anything else fetches only what it needs
				const st = seq.get(id) || { end: -1, ahead: 0 };
				// radio and talk-radio streams (audio/sfx/RADIO_*.rpf) are read as ~33 KB blocks, one after another and each a network round trip, with nothing queued behind for the
				// hints to use: a read that starts at or soon after the end of the previous one (blocks of one track) counts as sequential whatever its size
				const radio = /\/RADIO_/i.test(f.path);
				const sequential = radio ? (st.end >= 0 && off >= st.end && off - st.end <= 65536) : (off === st.end && len >= AHEAD_MIN_READ);
				st.ahead = sequential ? Math.min(MAX_AHEAD, st.ahead ? st.ahead * 2 : FIRST_AHEAD) : 0;
				st.end = off + len;
				seq.set(id, st);
				const lastByte = Math.min(f.size, off + len + st.ahead) - 1;
				if (recording) recordTouch(id, off, off + len - 1);
				// Only the requested blocks are waited for: the read-ahead is started but the engine's read completes as soon as its own bytes are in (it waited for the read-ahead
				// download too). A request whose blocks are all stored is served synchronously, without the async block bookkeeping.
				const first = Math.floor(off / BS), needLast = Math.floor((off + len - 1) / BS), aheadLast = Math.floor(lastByte / BS);
				let need = null, cold = false; const waitStart = performance.now();
				for (let b = first; b <= needLast; b++) if (!index.has(id * 1048576 + b)) { cold = cold || !inflight.has(id * 1048576 + b); need = need || true; }
				if (need) need = ensureBlocks(id, first, needLast);
				if (aheadLast > needLast) ensureBlocks(id, needLast + 1, aheadLast, true).catch((e) => log('[io] read-ahead failed: ' + e.message));
				if (need) {
					await need; views();
					const waited = performance.now() - waitStart;
					netStat.demandMiss++; netStat.demandWaitMs += waited; if (cold) netStat.cold++;
					if (waited > 1500 && netStat.slowLogged++ < 60) log('[io] slow read ' + (waited | 0) + ' ms (' + (cold ? 'not hinted' : 'hinted, not finished') + '): ' + f.path + ' at ' + off + ' for ' + len + ' bytes, in flight ' + netStat.active);
				}
				if (off + len > f.size) len = Math.max(0, f.size - off);		// the file turned out shorter than the manifest says (shrink)
				readFromStore(id, off, len, dst);
				result = len;
			} else result = await readWithoutStore(id, off, len, dst);
		}
	} catch (e) {
		log('[io] read failed: ' + e.message);
	}
	views();
	Atomics.store(HEAP32, w + 7, result);
	Atomics.store(HEAP32, w, 2);
	Shard.futexWake(w * 4, 1);
}

// Hints (read announcements from the engine, see the protocol above): queued here and fetched into the store; a demand read that arrives meanwhile joins the fetch in flight
// (ensureBlocks), one that arrives after finds its blocks stored. Hints for blocks already stored or on their way cost nothing. Two kinds: reads the engine has queued (normal) and
// look-ahead at objects it has requested but not queued yet (bit 30 of the length: strStreamingInfoManager::WasmAnnounceUpcoming); the first are fetched first, the second only while
// fewer than LOW_PAR are in flight and at low fetch priority, so that the reads the engine blocks on (the audio engine's included) are not queued behind them.
const HINT_PAR = 96, LOW_PAR = 48, HINT_QUEUE_MAX = 2000;		// 96 in flight: a small read takes ~1.5 s whatever the link, so the speed is the number in flight (measured: 15 in flight = 1.3 MB/s)
const hintQueue = [], lowQueue = [];
let hintActive = 0, lowActive = 0, hintsSeen = 0, hintsFetched = 0;
function pumpHints() {
	for (;;) {
		const low = !hintQueue.length;
		if (hintActive + lowActive >= HINT_PAR || (low && (!lowQueue.length || lowActive >= LOW_PAR))) return;
		const [id, off, len] = (low ? lowQueue : hintQueue).shift();
		const f = files[id];
		if (!f || off >= f.size) continue;
		const a = Math.floor(off / BS), b = Math.floor((Math.min(f.size, off + len) - 1) / BS);
		let need = false;
		for (let k = a; k <= b && !need; k++) need = !index.has(id * 1048576 + k) && !inflight.has(id * 1048576 + k);
		if (!need) continue;
		if (low) lowActive++; else hintActive++;
		hintsFetched++;
		ensureBlocks(id, a, b, low).catch(() => {}).finally(() => { if (low) lowActive--; else hintActive--; pumpHints(); });
	}
}
function drainHints(bell) {
	const ring = Atomics.load(HEAP32, bell + 2), cap = Atomics.load(HEAP32, bell + 3);
	if (!ring || !cap || !sh || noHints) return;		// an engine without hints, no store to fetch into, or ?nohints=1
	const head = Atomics.load(HEAP32, bell + 4) >>> 0;
	let tail = Atomics.load(HEAP32, bell + 5) >>> 0;
	if (((head - tail) >>> 0) > cap) tail = (head - cap) >>> 0;		// the engine lapped us: the oldest hints were overwritten
	while (tail !== head) {
		const e = bell + ring + 4 * (tail % cap);
		const raw = Atomics.load(HEAP32, e + 3);
		if (!raw) break;		// claimed but not written yet: its writer rings the doorbell again when it is
		(raw & 0x40000000 ? lowQueue : hintQueue).push([HEAP32[e], (HEAP32[e + 1] >>> 0) + (HEAP32[e + 2] >>> 0) * 4294967296, raw & 0x3fffffff]);
		hintsSeen++;
		Atomics.store(HEAP32, e + 3, 0);
		tail = (tail + 1) >>> 0;
	}
	Atomics.store(HEAP32, bell + 5, tail);
	if (hintQueue.length > HINT_QUEUE_MAX) hintQueue.splice(0, hintQueue.length - HINT_QUEUE_MAX);
	if (lowQueue.length > HINT_QUEUE_MAX) lowQueue.splice(0, lowQueue.length - HINT_QUEUE_MAX);
	pumpHints();
}

async function loop() {
	const bell = Math.floor(table / 4);
	for (;;) {
		views();
		const seen = Atomics.load(HEAP32, bell);		// read before the scan: a request posted during the scan changes the doorbell and the wait below returns at once
		const n = Atomics.load(HEAP32, bell + 1);
		for (let slot = 0; slot < n; slot++)
			if (Atomics.compareExchange(HEAP32, bell + 16 + 16 * slot, 1, 3) === 1)
				serve(slot);
		drainHints(bell);
		await Shard.futexWaitAsync(bell * 4, seen, -1);
	}
}

let ready = null;
async function init(m) {
	base = m.base; bc = new BroadcastChannel('game-progress'); remoteLog = !!m.log; noHints = !!m.noHints;
	const j = await (await fetchRetry(base + 'manifest.json', { cache: 'no-store' })).json();
	files = j.files.map((f) => ({ path: f[0], size: f[1] }));
	dataQuery = j.version ? '?v=' + encodeURIComponent(j.version) : ''; dataVersion = j.version ? String(j.version) : '';
	files.forEach((f, i) => pathIndex.set(f.path, i));
	recording = !!m.record; traceOn = !!m.trace;
	if (remoteLog) startNetStats();
	if (false) await openStore(Number(String(j.version).replace(/\D/g, '')) || 0);
	if (sh && m.bootset && !m.record) prefetch(m.bootset); else if (!sh && m.bootset) localPrefetch(m.bootset);
}

// The page tells us when it is going away (pagehide): close the handles at once so the next load can take them.
new BroadcastChannel('game-io').onmessage = (ev) => {
	if (ev.data !== 'close') return;
	if (flushTimer) { clearTimeout(flushTimer); flushTimer = 0; }
	writeJournal();
	try { if (sh) sh.close(); if (jh) jh.close(); } catch (e) {}
	sh = jh = null;
};

// ---- the engine's per-user files (savegames, settings): platform/file/userdata_wasm.cpp posts {userdata: {path, data, mtime}} when a file under /userdata/Documents has settled and
// {userdataDelete: path} when one is gone; they are kept in IndexedDB "gta5-userdata" / store "files" (key: path, value: {data, mtime}) and put back into the engine's
// in-memory /userdata by loader.js before it starts. IndexedDB, not the OPFS store above: that one is exclusive to a single tab and is keyed to the game data's version.
let userdataDb = null;
const openUserdata = () => userdataDb || (userdataDb = new Promise((resolve, reject) => {
	const r = indexedDB.open('gta5-userdata', 1);
	r.onupgradeneeded = () => r.result.createObjectStore('files');
	r.onsuccess = () => resolve(r.result);
	r.onerror = () => { userdataDb = null; reject(r.error); };
}));
async function userdataWrite(path, record) {
	try {
		const db = await openUserdata();
		await new Promise((resolve, reject) => {
			const t = db.transaction('files', 'readwrite');
			if (record) t.objectStore('files').put(record, path); else t.objectStore('files').delete(path);
			t.oncomplete = resolve;
			t.onerror = t.onabort = () => reject(t.error);
		});
		log('[io] userdata ' + (record ? 'stored ' + path + ' (' + record.data.length + ' bytes)' : 'deleted ' + path));
	} catch (e) {
		fetch('/log', { method: 'POST', body: '[io] userdata ' + path + ' NOT stored (the save will be lost when the tab closes): ' + e }).catch(() => {});		// whatever ?log=1 says: a lost save is worth a line
	}
}

onmessageImpl = async (ev) => {
	const m = ev.data;
	if (m.userdata) { userdataWrite(m.userdata.path, { data: m.userdata.data, mtime: m.userdata.mtime }); return; }
	if (m.userdataDelete) { userdataWrite(m.userdataDelete, null); return; }
	if (m.init) { ready = init(m); return; }		// sent by loader.js as soon as the page starts
	if (m.table === undefined) return;
	mem = wasmMemory; HEAP32 = new Int32Array(mem.buffer); HEAPU8 = new Uint8Array(mem.buffer);
	table = m.table; Shard.ioTable = table;
	await ready;		// the store is open and the manifest is loaded
	loop();
};


Shard.IO = { postMessage(m) { return onmessageImpl({ data: m }); }, set onmessage(f) {} };
})();
// Engine-agent side of the separate GPU worker. The engine writes graphics commands into the ring in its heap exactly as before; this loop copies what was published since the last
// pass (commands carry their data inline) to the GPU worker over a message port, and the worker's replies (ring tail, fences, readbacks, query results, statistics) are written back
// into the heap here. The ring's tail is the worker's, so a slow GPU worker still back-pressures the producers through the ring.
(function () {
const S = self.Shard, RING_DATA = 64, OP_WRAP = 1;
let port = null, sentPres = 0, donePres = 0, lastAckT = 0, ringBase = 0, sent = RING_DATA, hBuf = null, hI32 = null, hU32 = null, hU8 = null, failed = false;
const heap = () => { const b = wasmMemory.buffer; if (b !== hBuf) { hBuf = b; hI32 = new Int32Array(b); hU32 = new Uint32Array(b); hU8 = new Uint8Array(b); } };
const mc = new MessageChannel(); let yq = null; mc.port1.onmessage = () => { const r = yq; yq = null; if (r) r(); };
const yieldTask = () => new Promise((r) => { yq = r; mc.port2.postMessage(0); });
const wake = (byteAddr) => S.futexWake(byteAddr);
function onPort(ev) {
	const m = ev.data; heap();
	const w = ringBase / 4;
	if (m.ack !== undefined) { Atomics.store(hI32, w + 1, m.ack); wake(ringBase + 4); donePres = m.pres; lastAckT = performance.now(); S.gpuBehind = sentPres - donePres > 2; }
	else if (m.fence) { const [a, v] = m.fence; Atomics.store(hI32, a / 4, v); wake(a); }
	else if (m.q) { const [a, lo, hi, seq] = m.q, b = a / 4; Atomics.store(hI32, b + 2, lo); Atomics.store(hI32, b + 3, hi); Atomics.store(hI32, b, seq); wake(a); }
	else if (m.rb) { for (const [a, bytes] of m.rb) hU8.set(new Uint8Array(bytes.buffer || bytes), a); if (m.flag) { Atomics.store(hI32, m.flag / 4, 0); wake(m.flag); } }
	else if (m.ready) Atomics.store(hI32, w + 2, 1);
	else if (m.failed) { failed = true; S.gpuBehind = false; Atomics.store(hI32, w + 2, 2); S.gpuLoopError = 'gpu init failed: ' + m.failed; }
}
function send(head) {
	heap();
	const base = ringBase / 4, segs = []; let pos = sent, start = sent;
	while (pos !== head) {
		const i = base + (pos >> 2), op = hU32[i], n = hU32[i + 1];
		if (op === OP_WRAP) { segs.push([start, pos + 8]); pos = RING_DATA; start = pos; continue; }
		if (op === 7) sentPres++;
		pos += n * 4 + 8;
	}
	if (pos !== start) segs.push([start, pos]);
	const out = [], tr = [];
	for (const [a, b] of segs) { const buf = hU8.slice(ringBase + a, ringBase + b).buffer; out.push([a, buf]); tr.push(buf); }
	S.gpuBehind = sentPres - donePres > 2 && performance.now() - lastAckT < 2000;
	port.postMessage({ segs: out, head }, tr);
	sent = head;
}
async function pump() {
	for (;;) {
		heap();
		const w = ringBase / 4, head = Atomics.load(hI32, w);
		if (failed) { Atomics.store(hI32, w + 1, head); wake(ringBase + 4); await new Promise((r) => setTimeout(r, 5)); continue; }
		if (head === sent) {
			Atomics.store(hI32, w + 5, 1);		// producers only notify while this is set
			if (Atomics.load(hI32, w) !== sent) { Atomics.store(hI32, w + 5, 0); continue; }
			await S.futexWaitAsync(ringBase, sent, 100);
			Atomics.store(hI32, w + 5, 0);
			continue;
		}
		send(head);
		await yieldTask();		// the engine runs a time slice, then the next pass ships what it published
	}
}
S.GPU = {
	postMessage(msg) {
		ringBase = msg.ring; S.gpuRing = msg.ring; S.gpuRingSize = msg.size;
		port = S.gpuPort; port.onmessage = onPort;
		port.postMessage({ start: { size: msg.size, shaderUrl: msg.shaderUrl, shotEvery: msg.shotEvery, query: S.gpuQuery || '' } });
		heap(); Atomics.store(hI32, ringBase / 4 + 1, RING_DATA);
		pump();
	},
	set onmessage(f) {},
};
})();

// Shard: page <-> engine plumbing that used to be shared-memory (input block, audio ring). Appended to shard-host.js (runs in the loader worker, same agent as the engine).
(function () {
'use strict';
const S = self.Shard = self.Shard || {};
// ---- input: the page keeps a local copy of the engine's WasmInputBlock (448 bytes, same layout) and posts snapshots; the engine side applies them to the real block in the heap
// words (int32): keys 0..63 (256 bytes), 64 MX, 65 MY, 66 DX, 67 DY, 68 DZ, 69 BTN, 70 FOCUS, 71 LOCKED, 72 HEAD, 73 TAIL, 74..105 text ring (64 x uint16), 106 dbgDrawLimit, 107 dbgFrameDraws, 108 winW, 109 winH, 110 startMode
let block = 0, last = null;
S.inputStart = (b) => { block = b; last = null; postMessage({ input: { block: b } }); };
function applyInput(snap) {
	if (!block) return;
	growMemViews();
	const L = new Int32Array(snap), U8 = new Uint8Array(snap), U16 = new Uint16Array(snap, 296, 64);
	const H = HEAP32, base = block / 4;			// block is 4-byte aligned; heap word index of the block (no bit shifts: heap may pass 4 GB)
	HEAPU8.set(U8.subarray(0, 256), block);
	const prev = last || new Int32Array(110);
	for (const i of [64, 65, 69, 70, 71, 108, 109]) Atomics.store(H, base + i, L[i]);
	for (const i of [66, 67, 68]) { const d = L[i] - prev[i]; if (d) Atomics.add(H, base + i, d); }
	const ringBase = block + 296, headNow = L[72] | 0;
	for (let h = prev[72] | 0; h !== headNow; h = (h + 1) | 0) new Uint16Array(HEAPU8.buffer, ringBase, 64)[h & 63] = U16[h & 63];
	if ((prev[72] | 0) !== headNow) Atomics.store(H, base + 72, headNow);
	if (L[110]) Atomics.store(H, base + 110, L[110]);
	last = new Int32Array(L.subarray(0, 111));
	postMessage({ inputTail: Atomics.load(H, base + 73) });
}
S.onPageMessage = (d) => { if (d.inputSnap) applyInput(d.inputSnap); };
// ---- audio: the engine mixer writes interleaved stereo float frames into a ring in the heap (header int32 words: 0 write, 1 read, 2 capacity, 3 heartbeat, 4 peak; data at +64 bytes).
// The engine plays no sound here (-noaudio: no device, nothing plays), but its own clock follows the mixer, so the ring is drained here and the mixer never waits for space. The sound
// system itself stays on (no -nosound): scripts wait for their sounds, and without them some missions and the benchmark flight never go on.
let aRing = 0, aTimer = 0;
S.audioStart = (ring, capacity) => {
	aRing = ring;
	if (aTimer) clearInterval(aTimer);
	let rateW = 0, rateT = 0;
	aTimer = setInterval(() => {
		growMemViews(); const w = aRing / 4, written = Atomics.load(HEAP32, w);
		Atomics.add(HEAP32, w + 3, 1); Atomics.store(HEAP32, w + 1, written);
		const t = performance.now();		// how fast the mixer's clock runs (written per second; real time is about 48000): the engine's own timing follows it, so a cutscene is only as fast as this
		if (!rateT) { rateT = t; rateW = written; } else if (t - rateT >= 2000) { S.audioRate = Math.round(((written - rateW) >>> 0) * 1000 / (t - rateT)); rateT = t; rateW = written; if (S.pushStatus) S.pushStatus(); }
	}, 10);
};
const prevOnPage = S.onPageMessage;
S.onPageMessage = (d) => {
	prevOnPage(d);
};
})();

// Local-file support: fetch() of a 'shard:<path>' URL is answered from the File objects the page collected from the folder the player picked (Shard.files: path -> File), with
// Range support. Everything else goes to the real fetch (which fails harmlessly on file://).
(function () {
'use strict';
const S = self.Shard = self.Shard || {};
S.files = new Map();
try { new BroadcastChannel('game-progress').onmessage = (e) => { if (e.data && e.data.world) S.world = true; }; } catch (e) { /* no channel */ }
const realFetch = globalThis.fetch.bind(globalThis);
const mime = (p) => p.endsWith('.wasm') ? 'application/wasm' : p.endsWith('.json') ? 'application/json' : p.endsWith('.js') ? 'text/javascript' : 'application/octet-stream';
S.fetch = (url, init) => typeof url === 'string' && url.startsWith('shard:') ? S.localFetch(url, init) : realFetch(url, init);
S.manifest = async () => new Uint8Array(await S.files.get('data/manifest.json').arrayBuffer());
S.localFetch = async (url, init) => {
	let p = decodeURIComponent(url.slice(6)); const q = p.indexOf('?'); if (q >= 0) p = p.slice(0, q);
	const f = S.files.get(p);
	if (!f) { if (S.noteMissing) S.noteMissing(p); return new Response(null, { status: 404 }); }
	const h = init && init.headers, range = h && (h.Range || h.range || (typeof h.get === 'function' && h.get('Range')));
	const m = range && /bytes=(\d+)-(\d*)/.exec(range);
	if (m) {
		const a = +m[1], b = m[2] ? Math.min(+m[2], f.size - 1) : f.size - 1;
		if (a >= f.size) return new Response(null, { status: 416 });
		return new Response(f.slice(a, b + 1), { status: 206, headers: { 'Content-Range': 'bytes ' + a + '-' + b + '/' + f.size, 'Content-Length': String(b - a + 1), 'Content-Type': 'application/octet-stream' } });
	}
	return new Response(f, { status: 200, headers: { 'Content-Length': String(f.size), 'Content-Type': mime(p) } });
};
})();

// Worker that hosts the engine ("main runtime thread" of the Emscripten module). importScripts('game.js') runs the static constructors
// and main() here; the loop blocks this worker, which is fine (nothing else runs on it). game.js also runs in every pthread worker.
'use strict';
let started = false;
self.onmessage = (ev) => {
	if (started) { if (self.Shard && Shard.onPageMessage) Shard.onPageMessage(ev.data); return; }
	started = true;
	const m = ev.data;
	// ?cores=N (debug): pretend to be a machine with N logical cores; the engine sizes its worker pools from it
	if (m.cores) Object.defineProperty(navigator, 'hardwareConcurrency', { value: m.cores });
	// The GPU worker must be up before the engine blocks this thread: Chrome fetches the script of a worker nested in a worker through
	// the parent's event loop. It idles until the engine sends its start message (wgpu_backend.cpp: wgpu_start_worker).
	const gq = new URLSearchParams();		// the GPU worker reads its options from its own URL
	if (m.slots) gq.set('slots', m.slots);
	if (m.syncPipelines) gq.set('syncpipelines', '1');
	if (m.remoteLog) gq.set('log', '1');		// ?log=1 on the page: its log lines go to the dev server (off by default)
	if (m.lowMemory) gq.set('low', '1');		// the low-memory profile: its own pipeline seed (wgpu_worker.js loadRecipes)
	if (m.noPack) gq.set('nopack', '1');		// ?nopack=1: shaders one by one instead of from the packs (diagnostics)
	if (m.shotRt) gq.set('shotrt', '1');		// ?shotrt=1 (with ?shot=N): every render target of one frame after the world is shown goes to the dev server (diagnosis)
	if (m.gpuLimits) gq.set('limits', m.gpuLimits);		// ?limits=name:value,...: a smaller device (diagnosis of weaker GPUs)
	const B = m.base || ''; Shard.files = new Map(m.files); Shard.gpuPort = m.gpuPort; Shard.ready = (async () => { globalThis.__httpfsManifest = await Shard.manifest(); })();		// the page's URL prefix for everything it loads (index.html BASE): /b/<build> on the PHP host, empty otherwise
	Shard.gpuQuery = gq.toString(); const gpu = Shard.GPU;
	const io = Shard.IO;
	io.postMessage({ init: true, base: 'shard:data/', noStore: !!m.noStore, record: !!m.record, trace: !!m.trace, log: !!m.remoteLog, noHints: !!m.noHints, bootset: m.lowMemory ? 'bootset_low.json' : 'bootset.json' });		// starts the prefetch of the boot read set at once		// HTTP reads of all engine threads (platform/file/httpfs_wasm.cpp); same reason to create it up front
	let loaded = 0;
	io.onmessage = (e) => { if (e.data.loaded && ++loaded === 2) start(); };
	gpu.onmessage = (e) => {
		if (e.data.loaded && ++loaded === 2) start();
	};
	// An overloaded host answers 503/500/429 (2026-10-06): retried up to 8 times with growing, jittered waits (~20 s in all) instead of compiling an error page.
	const fetchWasm = async () => {
		for (let attempt = 0; ; attempt++) {
			let res = null, err = null;
			try { res = await Shard.fetch('shard:b/8b0b5899ed/game.wasm'); } catch (e) { err = e; }
			if (res && res.ok) return res;
			if (attempt >= 7) { if (res) throw new Error('HTTP ' + res.status + ' for game.wasm'); throw err; }
			bc0.postMessage({ label: 'The server is busy, retrying (' + (attempt + 1) + ')' });
			await new Promise((r) => setTimeout(r, Math.min(5000, 300 * 2 ** attempt) * (0.5 + Math.random())));
		}
	};
	const bc0 = new BroadcastChannel('game-progress');
	const start = () => {
		const bc = new BroadcastChannel('game-progress');
		self.Module = {
			// Download game.wasm ourselves to report progress (0-20 %); emscripten hands the compiled module on to the pthread workers.
			instantiateWasm: (imports, done) => {
				// Streaming compilation: the module compiles while it downloads (no compile wait after the download, no 2 x 63 MB buffer copy, and Chrome can cache the
				// compiled code of a fetched response for the next visit). Progress is counted on a clone of the response. Any failure falls back to download-then-compile.
				const buffered = async () => {
					const res = await fetchWasm();
					const total = +(res.headers.get('X-Uncompressed-Length') || res.headers.get('Content-Length')) || 0;
					const reader = res.body.getReader(), chunks = [];
					let got = 0;
					for (;;) {
						const { done: end, value } = await reader.read();
						if (end) break;
						chunks.push(value);
						got += value.length;
						bc.postMessage({ pct: total ? 20 * got / total : 0, label: 'Downloading the engine (' + (got / 1048576 | 0) + ' MB)' });
					}
					const bytes = new Uint8Array(got);
					let o = 0;
					for (const c of chunks) { bytes.set(c, o); o += c.length; }
					bc.postMessage({ pct: 20, label: 'Compiling the engine' });
					return WebAssembly.instantiate(bytes, imports);
				};
				const streaming = async () => {
					const res = await fetchWasm();
					const total = +(res.headers.get('X-Uncompressed-Length') || res.headers.get('Content-Length')) || 0;		// the body is decoded while it is read: count decoded bytes
					const counter = res.clone().body.getReader();
					(async () => {
						let got = 0;
						for (;;) {
							const { done: end, value } = await counter.read();
							if (end) break;
							got += value.length;
							bc.postMessage({ pct: total ? 20 * got / total : 0, label: 'Downloading and compiling the engine (' + (got / 1048576 | 0) + ' MB)' });
						}
						bc.postMessage({ pct: 20, label: 'Compiling the engine' });
					})().catch(() => {});
					return WebAssembly.instantiateStreaming(res, imports);
				};
				(async () => {
					let r;
					try { r = await streaming(); }
					catch (e) { console.warn('streaming instantiation failed (' + e + '): downloading first'); r = await buffered(); }
					bc.postMessage({ pct: 22, label: 'Starting the engine' });
					done(r.instance, r.module);
				})().catch((e) => { bc.postMessage({ error: 'engine download failed: ' + e }); });
				return {};
			},
			canvas: m.canvas,
			arguments: m.args,
			wgpuWorker: gpu,
			ioWorker: io,
			fullConsole: !!m.fullConsole,		// ?console=1: every engine line in the browser console (default: errors, warnings, the port's lines)
			remoteLog: !!m.remoteLog,		// ?log=1: every engine line to the dev server's log (prejs.js; default: none)
			wgpuShaderUrl: 'shard:b/8b0b5899ed/shaders',
			wgpuShotEvery: m.shotEvery,
			keepThreads: m.keepThreads|0,		// bit mask of engine thread groups that are NOT skipped (1 replay, 2 net, 4 bink), see ipc_wasm.cpp
			mainScriptUrlOrBlob: B + '/game.js' + ((m.fullConsole || m.remoteLog) ? '?' + [m.fullConsole ? 'console=1' : '', m.remoteLog ? 'log=1' : ''].filter(Boolean).join('&') : ''),		// pthreads read both from it, and take game.wasm's folder from it
			locateFile: (p) => B + '/' + p,
			onExit: (code) => { console.error('EXIT ' + code); self.__log('EXIT ' + code); self.__logFlush(); if (code) self.__crash('exit', 'EXIT ' + code); },
			onAbort: (what) => { console.error('ABORT ' + what); self.__log('ABORT ' + what); self.__logFlush(); self.__crash('abort', 'ABORT ' + what); },
			// Savegames and settings kept in IndexedDB by io_worker.js (platform/file/userdata_wasm.cpp sends them): put them back into the in-memory /userdata before the engine looks at it. The run
			// dependency holds main() until they are in (or 8 s, so a broken IndexedDB cannot keep the game from starting). Only /userdata/ paths are accepted.
			preRun: [() => {
				if (typeof FS === 'undefined' || typeof addRunDependency !== 'function' || typeof indexedDB === 'undefined') return;
				addRunDependency('userdata');
				let finished = false;
				const finish = (note) => { if (finished) return; finished = true; self.__log('[loader] userdata: ' + note); self.__logFlush(); removeRunDependency('userdata'); };
				setTimeout(() => finish('timed out'), 8000);
				try {
					const r = indexedDB.open('gta5-userdata', 1);
					r.onupgradeneeded = () => r.result.createObjectStore('files');
					r.onerror = () => finish('IndexedDB unavailable: ' + r.error);
					r.onsuccess = () => {
						let n = 0, bytes = 0;
						try {
							const req = r.result.transaction('files', 'readonly').objectStore('files').openCursor();
							req.onerror = () => finish('read failed: ' + req.error);
							req.onsuccess = () => {
								const c = req.result;
								if (!c) { finish('restored ' + n + ' file(s), ' + bytes + ' bytes'); return; }
								const path = String(c.key);
								try {
									if (path.startsWith('/userdata/') && c.value && c.value.data) {
										FS.mkdirTree(path.slice(0, path.lastIndexOf('/')));
										FS.writeFile(path, c.value.data);
										FS.utime(path, c.value.mtime, c.value.mtime);
										n++; bytes += c.value.data.length;
									}
								} catch (e) { self.__log('[loader] userdata: ' + path + ' not restored: ' + e); }
								c.continue();
							};
						} catch (e) { finish('read failed: ' + e); }
					};
				} catch (e) { finish('failed: ' + e); }
			}],
		};
		// __log/__logFlush come from prejs.js, which only exists once game.js is loaded: note the start line in the console.
		console.log('loader: starting engine: ' + m.args.join(' ') + ' (cores ' + m.cores + ')');
		(0, eval)(m.game);
	};
	Shard.ready.then(() => { loaded = 2; start(); });
};
