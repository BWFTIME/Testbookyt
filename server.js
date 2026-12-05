import express from 'express';
import fs from 'node:fs';
import path from 'node:path';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { fileURLToPath } from 'node:url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const DEAD_DEFAULT_HOST = 'gbstudyselectionway.pages.dev';
const DEFAULT_UPSTREAM = process.env.L2R_API_UPSTREAM || `https://${DEAD_DEFAULT_HOST}`;
const SITE_ICON_URL = 'https://i.ibb.co/GfN6H9cB/IMG-20261128-091909-354.jpg';
const PORT = Number(process.env.PORT) || 3000;
const INDEX_FILE = path.join(__dirname, 'index.html');

const LOCAL_BATCH_PATHS = [
  path.join(__dirname, 'data', 'batches.json'),
  path.join(__dirname, 'public', 'assets', 'aistudio', 'batches_92cd53ba.json'),
  path.join(__dirname, 'batches.json'),
];

const LOCAL_DETAILS_STATIC_PATHS = [
  path.join(__dirname, 'data', 'batch_details.json'),
  path.join(__dirname, 'batch_details.json'),
];

const LOCAL_DETAILS_DIRS = [
  { dir: path.join(__dirname, 'data', 'batch_details'), prefix: '' },
  { dir: path.join(__dirname, 'public', 'assets', 'aistudio'), prefix: 'batch_details' },
];

const LOCAL_LIST_ROUTES = new Set([
  '/batches.json',
  '/api/batches',
  '/api/batch_list',
  '/api/batches_list',
  '/api/batchlist',
  '/api/all_batches',
  '/api/allbatches',
  '/api/get_batches',
  '/api/courses',
  '/api/batch',
  '/api/home',
]);

const app = express();
let cachedIcon = null;
let cachedBatches = { file: null, mtimeMs: -1, raw: null, parsed: null };
const cachedBatchDetails = new Map();
const warnedHosts = new Set();

function loadLocalBatches() {
  for (const filePath of LOCAL_BATCH_PATHS) {
    try {
      const stat = fs.statSync(filePath);
      if (!stat.isFile()) continue;
      if (
        cachedBatches.file === filePath &&
        cachedBatches.mtimeMs === stat.mtimeMs &&
        cachedBatches.raw
      ) {
        return cachedBatches;
      }
      const raw = fs.readFileSync(filePath, 'utf8');
      const parsed = JSON.parse(raw);
      cachedBatches = { file: filePath, mtimeMs: stat.mtimeMs, raw, parsed };
      return cachedBatches;
    } catch {
      // Try next candidate path
    }
  }
  return null;
}

function getLocalDetailsCandidates() {
  const files = [...LOCAL_DETAILS_STATIC_PATHS];
  for (const { dir, prefix } of LOCAL_DETAILS_DIRS) {
    try {
      const entries = fs.readdirSync(dir, { withFileTypes: true });
      for (const entry of entries) {
        if (!entry.isFile() || !entry.name.endsWith('.json')) continue;
        if (prefix && !entry.name.startsWith(prefix)) continue;
        files.push(path.join(dir, entry.name));
      }
    } catch {
      // Directory may not exist
    }
  }
  return files;
}

function extractBatchEntries(parsed) {
  const entries = [];
  const pushItem = (obj, fallbackId) => {
    if (!obj || typeof obj !== 'object') return;
    const root = obj?.data && typeof obj.data === 'object' && !Array.isArray(obj.data) ? obj.data : obj;
    const info = root?.batchInfo && typeof root.batchInfo === 'object' ? root.batchInfo : null;
    const classes = Array.isArray(root?.classes) ? root.classes : null;
    if (!info && !classes) return;
    const firstClass = classes?.[0] || null;
    const ids = new Set(
      [
        fallbackId,
        info?.id,
        info?._id,
        info?.course_id,
        info?.slug,
        root?.id,
        root?._id,
        root?.course_id,
        firstClass?.course_id,
      ]
        .filter((v) => v != null && v !== '')
        .map((v) => String(v)),
    );
    if (!ids.size) return;
    const payload = obj?.data && typeof obj.data === 'object' ? obj : { success: true, data: root };
    entries.push({ ids, raw: JSON.stringify(payload) });
  };

  if (Array.isArray(parsed)) {
    for (const item of parsed) pushItem(item, null);
  } else if (parsed && typeof parsed === 'object') {
    const root = parsed?.data && typeof parsed.data === 'object' && !Array.isArray(parsed.data) ? parsed.data : parsed;
    if (root?.batchInfo || Array.isArray(root?.classes)) {
      pushItem(parsed, null);
    } else {
      for (const [k, v] of Object.entries(parsed)) {
        if (v && typeof v === 'object') pushItem(v, k);
      }
    }
  }
  return entries;
}

function readLocalDetailsEntry(filePath) {
  try {
    const stat = fs.statSync(filePath);
    if (!stat.isFile()) return null;
    const prev = cachedBatchDetails.get(filePath);
    if (prev && prev.mtimeMs === stat.mtimeMs) return prev;
    const raw = fs.readFileSync(filePath, 'utf8');
    const parsed = JSON.parse(raw);
    const entries = extractBatchEntries(parsed);
    const single = entries.length === 1 && (parsed?.data?.batchInfo || parsed?.batchInfo || parsed?.classes);
    const indexed = single ? [{ ids: entries[0].ids, raw }] : entries;
    const record = { filePath, mtimeMs: stat.mtimeMs, items: indexed };
    cachedBatchDetails.set(filePath, record);
    return record;
  } catch {
    return null;
  }
}

function findLocalBatchDetails(courseId) {
  if (!courseId) return null;
  const target = String(courseId);
  for (const filePath of getLocalDetailsCandidates()) {
    const record = readLocalDetailsEntry(filePath);
    if (!record) continue;
    for (const item of record.items) {
      if (item.ids.has(target)) return item;
    }
    if (record.items.length === 1 && path.basename(filePath, '.json') === target) {
      return record.items[0];
    }
  }
  return null;
}

function findLocalBatchById(id) {
  if (!id) return null;
  const local = loadLocalBatches();
  const list = local?.parsed?.data;
  if (!Array.isArray(list)) return null;
  const target = String(id);
  return (
    list.find(
      (b) =>
        b &&
        (String(b.id ?? '') === target ||
          String(b._id ?? '') === target ||
          String(b.course_id ?? '') === target ||
          String(b.slug ?? '') === target),
    ) || null
  );
}

function isPublicHttpsUrl(rawUrl) {
  try {
    const u = new URL(String(rawUrl));
    if (u.protocol !== 'https:' || u.username || u.password) return null;
    const h = u.hostname.toLowerCase();
    if (
      !h ||
      h === 'localhost' ||
      h.endsWith('.local') ||
      h.endsWith('.internal') ||
      h.startsWith('127.') ||
      h.startsWith('10.') ||
      h.startsWith('169.254.') ||
      h.startsWith('192.168.') ||
      /^172\.(1[6-9]|2\d|3[0-1])\./.test(h) ||
      h === '::1' ||
      h.startsWith('[')
    ) {
      return null;
    }
    return u;
  } catch {
    return null;
  }
}

function forwardHeaders(upstreamRes, res, isDynamic) {
  res.status(upstreamRes.status);
  const hasEncoding = Boolean(upstreamRes.headers.get('content-encoding'));
  for (const key of [
    'content-type',
    'content-length',
    'content-range',
    'accept-ranges',
    'content-disposition',
    'etag',
    'last-modified',
  ]) {
    if (key === 'content-length' && hasEncoding) continue;
    const val = upstreamRes.headers.get(key);
    if (val) res.setHeader(key, val);
  }
  res.setHeader('cache-control', isDynamic ? 'no-store' : 'public, max-age=300');
}

function rewriteM3u8(text, baseUrl) {
  return text
    .split(/\r?\n/)
    .map((line) => {
      const trimmed = line.trim();
      if (!trimmed) return line;
      if (trimmed.startsWith('#')) {
        return line.replace(/URI="([^"]+)"/g, (_, uri) => {
          try {
            const abs = new URL(uri, baseUrl).toString();
            return `URI="/video?raw=${encodeURIComponent(abs)}"`;
          } catch {
            return `URI="${uri}"`;
          }
        });
      }
      try {
        const abs = new URL(trimmed, baseUrl).toString();
        return `/video?raw=${encodeURIComponent(abs)}`;
      } catch {
        return line;
      }
    })
    .join('\n');
}

const sendIndex = (_req, res) => {
  res.setHeader('cache-control', 'no-store');
  res.sendFile(INDEX_FILE);
};

const sendSiteIcon = async (req, res) => {
  try {
    if (!cachedIcon) {
      const iconRes = await fetch(SITE_ICON_URL, { signal: AbortSignal.timeout(10000) });
      if (!iconRes.ok) throw new Error(`HTTP ${iconRes.status}`);
      cachedIcon = {
        contentType: iconRes.headers.get('content-type') || 'image/jpeg',
        data: Buffer.from(await iconRes.arrayBuffer()),
      };
    }
    res.status(200);
    res.setHeader('content-type', cachedIcon.contentType);
    res.setHeader('content-length', String(cachedIcon.data.length));
    res.setHeader('cache-control', 'public, max-age=86400');
    if (req.method === 'HEAD') return res.end();
    return res.send(cachedIcon.data);
  } catch {
    return res.redirect(302, SITE_ICON_URL);
  }
};

function sendLocalBatches(req, res) {
  const local = loadLocalBatches();
  if (!local) return false;
  res.status(200);
  res.setHeader('content-type', 'application/json; charset=utf-8');
  res.setHeader('cache-control', 'no-store');
  if (req.method === 'HEAD') return res.end();
  res.send(local.raw);
  return true;
}

function sendLocalBatchDetails(courseId, req, res) {
  const entry = findLocalBatchDetails(courseId);
  if (!entry) return false;
  res.status(200);
  res.setHeader('content-type', 'application/json; charset=utf-8');
  res.setHeader('cache-control', 'no-store');
  if (req.method === 'HEAD') return res.end();
  res.send(entry.raw);
  return true;
}

async function streamDirectVideo(rawParam, req, res, ac) {
  const rawUrl = isPublicHttpsUrl(rawParam);
  if (!rawUrl) return false;

  const isM3u8Url =
    rawUrl.pathname.toLowerCase().endsWith('.m3u8') || req.query.format === 'm3u8';

  const videoHeaders = {};
  const headerKeys = isM3u8Url
    ? ['if-modified-since', 'if-none-match']
    : ['range', 'if-range', 'if-modified-since', 'if-none-match'];
  for (const key of headerKeys) {
    if (req.headers[key]) videoHeaders[key] = req.headers[key];
  }

  let directRes;
  for (let attempt = 0; attempt < 2; attempt++) {
    try {
      directRes = await fetch(rawUrl.toString(), {
        method: req.method,
        headers: videoHeaders,
        signal: ac.signal,
      });
      break;
    } catch (err) {
      if (attempt === 1 || err?.name === 'AbortError' || ac.signal.aborted) {
        throw err;
      }
      await new Promise((r) => setTimeout(r, 250));
    }
  }

  const ct = (directRes.headers.get('content-type') || '').toLowerCase();
  const isM3u8 = ct.includes('mpegurl') || isM3u8Url;

  if (directRes.ok && isM3u8 && req.method !== 'HEAD') {
    const text = await directRes.text();
    const rewritten = rewriteM3u8(text, rawUrl.toString());
    res.status(200);
    res.setHeader('content-type', 'application/vnd.apple.mpegurl; charset=utf-8');
    res.setHeader('cache-control', 'no-store');
    res.send(rewritten);
    return true;
  }

  forwardHeaders(directRes, res, true);
  if (req.method === 'HEAD' || !directRes.body) {
    res.end();
    return true;
  }
  await pipeline(Readable.fromWeb(directRes.body), res);
  return true;
}

app.get('/', sendIndex);
app.get('/index.html', sendIndex);
app.get(
  [
    '/favicon.ico',
    '/favicon.png',
    '/favicon.jpg',
    '/apple-touch-icon.png',
    '/apple-touch-icon-precomposed.png',
    '/app-logo.png',
    '/logo.png',
    '/icon.png',
  ],
  sendSiteIcon,
);

app.use(async (req, res) => {
  if (req.method !== 'GET' && req.method !== 'HEAD') {
    return res.status(405).json({ error: 'Method not allowed' });
  }

  const overrideRaw = req.headers['x-l2r-upstream'];
  const baseUrl = overrideRaw ? isPublicHttpsUrl(overrideRaw) : isPublicHttpsUrl(DEFAULT_UPSTREAM);
  if (!baseUrl) {
    return res.status(400).json({ success: false, error: 'Invalid upstream URL' });
  }

  const hasCustomUpstream =
    Boolean(overrideRaw) || baseUrl.hostname.toLowerCase() !== DEAD_DEFAULT_HOST;

  const courseId = req.query.course_id || req.query.id || req.query.batch_id;

  if (!hasCustomUpstream) {
    if (LOCAL_LIST_ROUTES.has(req.path) && sendLocalBatches(req, res)) {
      return;
    }
    if (req.path === '/api/batch_details' && sendLocalBatchDetails(courseId, req, res)) {
      return;
    }
    if (req.path.startsWith('/banners/')) {
      return sendSiteIcon(req, res);
    }
  }

  const ac = new AbortController();
  res.on('close', () => {
    if (!res.writableEnded) ac.abort();
  });

  if (!hasCustomUpstream && req.path === '/video' && typeof req.query.raw === 'string') {
    try {
      const handled = await streamDirectVideo(req.query.raw, req, res, ac);
      if (handled) return;
      return res.status(400).json({ success: false, error: 'Invalid video URL' });
    } catch (err) {
      if (err?.name === 'AbortError' || ac.signal.aborted || res.headersSent) {
        if (!res.writableEnded) res.end();
        return;
      }
      const code = err?.cause?.code || err?.code || 'VIDEO_STREAM_ERROR';
      return res.status(502).json({ success: false, code, error: `Video stream error (${code}).` });
    }
  }

  const upstreamHeaders = {};
  for (const key of ['accept', 'range', 'if-range', 'if-modified-since', 'if-none-match']) {
    if (req.headers[key]) upstreamHeaders[key] = req.headers[key];
  }

  try {
    const safePath = '/' + req.originalUrl.replace(/^\/+/, '');
    const targetUrl = new URL(safePath, baseUrl.origin);
    if (targetUrl.origin !== baseUrl.origin) {
      return res.status(400).json({ success: false, error: 'Invalid path' });
    }

    const upstreamRes = await fetch(targetUrl.toString(), {
      method: req.method,
      headers: upstreamHeaders,
      signal: ac.signal,
    });

    if (LOCAL_LIST_ROUTES.has(req.path) && !upstreamRes.ok) {
      if (sendLocalBatches(req, res)) return;
    }
    if (req.path === '/api/batch_details' && !upstreamRes.ok) {
      if (sendLocalBatchDetails(courseId, req, res)) return;
    }

    const isDynamic = req.path.startsWith('/api') || req.path.startsWith('/video');
    forwardHeaders(upstreamRes, res, isDynamic);

    if (req.method === 'HEAD' || !upstreamRes.body) {
      return res.end();
    }

    await pipeline(Readable.fromWeb(upstreamRes.body), res);
  } catch (err) {
    if (err?.name === 'AbortError' || ac.signal.aborted || res.headersSent) {
      if (!res.writableEnded) res.end();
      return;
    }

    if (LOCAL_LIST_ROUTES.has(req.path)) {
      if (sendLocalBatches(req, res)) return;
    }
    if (req.path === '/api/batch_details') {
      if (sendLocalBatchDetails(courseId, req, res)) return;
    }

    if (req.path.startsWith('/banners/')) {
      return sendSiteIcon(req, res);
    }

    // Fallback: if upstream pages.dev host is unreachable, stream safe raw video URLs directly
    if (req.path === '/video' && typeof req.query.raw === 'string') {
      try {
        const handled = await streamDirectVideo(req.query.raw, req, res, ac);
        if (handled) return;
      } catch {
        // Fall through to structured 424 error below
      }
    }

    const code = err?.cause?.code || err?.code || 'UPSTREAM_UNREACHABLE';
    if (!warnedHosts.has(baseUrl.hostname)) {
      warnedHosts.add(baseUrl.hostname);
      console.warn(`Upstream unreachable (${baseUrl.hostname}): ${code}`);
    }

    const localInfo =
      req.path === '/api/batch_details' && courseId ? findLocalBatchById(courseId) : null;

    return res.status(424).json({
      success: false,
      code,
      error: `Upstream server (${baseUrl.hostname}) unreachable (${code}).`,
      ...(localInfo ? { batchInfo: localInfo } : {}),
    });
  }
});

const server = app.listen(PORT, () => {
  console.log(`Server listening on http://0.0.0.0:${PORT}`);
});

const shutdown = () => {
  server.close(() => process.exit(0));
  if (typeof server.closeAllConnections === 'function') {
    server.closeAllConnections();
  }
};

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
