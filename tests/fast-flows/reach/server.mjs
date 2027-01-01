// Preloaded only in a coverage server. A connection before and after one flow delimits the interval.
// Nothing listens on a network port and the worker only receives repository-relative file names.
import { Session } from 'node:inspector/promises';
import { createServer } from 'node:net';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const session = new Session();
let enabled = false;

createServer(async (socket) => {
  if (!enabled) {
    session.connect();
    await session.post('Profiler.enable');
    await session.post('Profiler.startPreciseCoverage', { callCount: true, detailed: false });
    enabled = true;
  }
  // takePreciseCoverage resets the counters, so setup and the preceding flow are not part of this one.
  const { result } = await session.post('Profiler.takePreciseCoverage');
  const files = new Set();
  for (const { url, functions } of result) {
    if (!url.startsWith('file:') || !functions.some(f => f.ranges.some(r => r.count > 0))) continue;
    const file = path.relative(process.cwd(), fileURLToPath(url));
    if (/^(server|packages)\//.test(file) && !file.includes('/node_modules/')) files.add(file);
  }
  socket.end(JSON.stringify([...files].sort()));
}).listen(path.join(process.env.FLOWS_REACH, 'server.sock')).unref();
