// The original logs can name passing cases which never appear on a repeat.
// Keep observations from *all* jobs. They inform hints, not the verdict.
function addTree(lines, index, info) {
  const parents = [];
  for (let i = index; i < lines.length; i++) {
    const match = /^   ((?:  )*)([✓×❯↓]) (.+)$/.exec(lines[i]);
    if (!match || match[1].length / 2 > parents.length) break;
    parents.length = match[1].length / 2;
    const group = /^(.+) \(\d+\)$/.exec(match[3]);
    if (group && match[2] !== '×') parents.push(group[1]);
    else if (match[2] !== '❯') {
      info.names.add([...parents, match[3].replace(/ [\d.]+m?s$/, '')].join(' > '));
    }
  }
}

export function inventory(files, jobs, dirs, estimates) {
  const found = new Map(files.map(file => [file, { names: new Set(), total: 0, ms: 0 }]));
  if (!files.length) return found;
  for (const job of jobs) {
    if (!job.log || job.logError) continue;
    const lines = job.log.replace(/\x1b\[[0-9;]*m/g, '').replace(/^\uFEFF?[\dT:.-]+Z /gm, '').replace(/\r$/gm, '').split('\n');
    let root = '';
    const verbose = new Map();
    for (const [index, line] of lines.entries()) {
      const start = /^ *RUN +v\S+ +\/home\/runner\/work\/[^/]+\/[^/ ]+\/?(\S*)/.exec(line);
      if (start) root = start[1];
      const match = /^ *[✓❯✘×↓] +(?:(\S+) +)?(\S+\.(?:test|spec)\.\w+) (.*)$/.exec(line);
      if (!match) continue;
      const [, project, path, tail] = match;
      const file = [dirs[project] ?? root, path].filter(Boolean).join('/');
      const info = found.get(file);
      if (!info) continue;
      const time = / ([\d.]+)(ms|s) *$/.exec(tail);
      const ms = time ? Math.round(Number(time[1]) * (time[2] === 's' ? 1000 : 1)) : 0;
      const subtotal = /^\((\d+) tests?\b/.exec(tail);
      if (subtotal) {
        info.total = Math.max(info.total, Number(subtotal[1]));
        info.ms = Math.max(info.ms, ms);
        addTree(lines, index + 1, info);
      } else if (tail.startsWith('> ')) {
        info.names.add(tail.slice(2).replace(/ [\d.]+m?s *$/, ''));
        verbose.set(file, (verbose.get(file) ?? 0) + ms);
      }
    }
    for (const [file, ms] of verbose) found.get(file).ms = Math.max(found.get(file).ms, ms);
  }
  for (const [file, info] of found) {
    if (!info.ms && Number.isFinite(estimates[file])) info.ms = estimates[file];
  }
  return found;
}
