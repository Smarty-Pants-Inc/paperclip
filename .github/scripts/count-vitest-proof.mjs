// The line reader compares the reported error, but a code frame can replace
// its stack location. Independently preserve the ordered sites, including the
// helper and its callers. Never infer an original title from a later worker.
const relative = /^(?:[\w@-][\w.@-]*\/)*[\w@-][\w.@-]*$/;
const heading = /^ (?:FAIL|[✓×❯]) +(?:(\S+) +)?(\S+\.(?:test|spec)\.\w+) (.*)$/;
const join = (root, path) => root ? root + '/' + path : path;

function add(report, name, failed) {
  if (!name || report.cases.has(name)) report.invalid = true;
  report.cases.set(name, failed ? 'failed' : 'passed');
}

// Default reporter: the file count must be accounted for by its own indented
// tree. A collapsed passing suite, skip or short tree isn't a case inventory.
function tree(lines, start, report, total) {
  const parents = [];
  for (let i = start; i < lines.length; i++) {
    const hit = /^   ((?:  )*)([✓×❯]) (.+)$/.exec(lines[i]);
    if (!hit) break;
    const depth = hit[1].length / 2;
    if (depth > parents.length) break;
    parents.length = depth;
    const group = /^(.+) \(\d+\)$/.exec(hit[3]);
    if (group && hit[2] !== '×') {
      parents.push(group[1]);
      continue;
    }
    const leaf = /^(.+) [\d.]+m?s$/.exec(hit[3]);
    if (!leaf || hit[2] === '❯') break;
    add(report, [...parents, leaf[1]].join(' > '), hit[2] === '×');
  }
  if (report.cases.size !== total) report.invalid = true;
}

function stack(lines, start, root, file) {
  // Vitest groups consecutive FAIL headings that share a report.
  let i = start;
  while (/^ FAIL /.test(lines[i])) i++;
  const sites = [];
  for (; i < lines.length; i++) {
    const line = lines[i];
    if (/^\s*(?:FAIL |⎯{3,}|##\[|Test Files )/.test(line)) break;
    if (!/^\s*(?:❯|at)\s+/.test(line)) continue;
    const hit = /^\s*❯ (?:\S+ )?(\S+):(\d+):(\d+)$/.exec(line);
    if (!hit || !relative.test(hit[1])) return;
    sites.push([join(root, hit[1]), hit[2], hit[3]]);
  }
  if (sites.some(([path]) => path === file)) return sites;
}

export function vitestProof(log, dirs) {
  const reports = new Map();
  const text = log.replace(/\x1b\[[0-9;]*m/g, '').replace(/^\uFEFF?[\dT:.-]+Z /gm, '').replace(/\r$/gm, '');
  for (const run of text.split(/(?=^ *RUN +v\S+ )/m)) {
    const lines = run.split('\n');
    const start = /^ *RUN +v\S+ +\/home\/runner\/work\/[^/]+\/[^/ ]+\/?(\S*) *$/.exec(lines[0]);
    if (!start || (start[1] && !relative.test(start[1]))) continue;
    const files = new Map();
    for (const [i, line] of lines.entries()) {
      const match = heading.exec(line);
      if (!match) continue;
      const [, project, path, tail] = match;
      const root = project ? dirs[project] : start[1];
      if (typeof root !== 'string' || !relative.test(path)) continue;
      const file = join(root, path);
      if (!files.has(file)) files.set(file, { cases: new Map(), sites: new Map() });
      const report = files.get(file);
      if (line.startsWith(' FAIL ')) {
        const name = tail.slice(2);
        const sites = stack(lines, i + 1, root, file);
        if (!tail.startsWith('> ') || !sites || report.sites.has(name)) report.invalid = true;
        report.sites.set(name, sites);
      } else if (tail.startsWith('> ')) {
        const leaf = /^> (.+) [\d.]+m?s$/.exec(tail);
        if (!leaf || report.tree || line[1] === '❯') report.invalid = true;
        else add(report, leaf[1], line[1] === '×');
      } else {
        const total = /^\((\d+) tests?\b/.exec(tail);
        if (!total || report.tree || report.cases.size) report.invalid = true;
        else tree(lines, i + 1, report, Number(total[1]));
        report.tree = true;
      }
    }
    // Verbose output has no file subtotal. Require the entire invocation's
    // named rows to add up, not just the number of names on the four repeats.
    const totals = [...run.matchAll(/^ +Tests +.*\((\d+)\) *$/gm)];
    const count = [...files.values()].reduce((n, item) => n + item.cases.size, 0);
    for (const [file, report] of files) {
      if (reports.has(file) || !report.cases.size || totals.length !== 1 ||
          (!report.tree && Number(totals[0][1]) !== count)) report.invalid = true;
      for (const [name, status] of report.cases) {
        if ((status === 'failed') !== report.sites.has(name)) report.invalid = true;
      }
      for (const name of report.sites.keys()) if (!report.cases.has(name)) report.invalid = true;
      reports.set(file, report);
    }
  }
  return reports;
}
