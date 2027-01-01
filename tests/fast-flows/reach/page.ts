import fs from 'node:fs';
import path from 'node:path';
import { decodedMappings, TraceMap } from '@jridgewell/trace-mapping';

type Script = { url: string; functions: { ranges: { startOffset: number; endOffset: number; count: number }[] }[] };

// A chunk can contain many source files. Keep the span of each source, in UTF-16 offsets just like V8.
function spans(root: string, asset: string) {
  const file = path.join(root, 'server/ui-dist/assets', asset);
  const code = fs.readFileSync(file, 'utf8');
  const map = new TraceMap(fs.readFileSync(file + '.map', 'utf8'));
  const files = map.sources.map(s => s && path.relative(root, path.resolve(path.dirname(file), s)));
  const changes: { offset: number; source: string | null }[] = [];
  let line = 0;
  for (const segments of decodedMappings(map)) {
    for (const [column, index] of segments) {
      const source = index === undefined ? null : files[index];
      if (source !== changes.at(-1)?.source) changes.push({ offset: line + column, source });
    }
    line = code.indexOf('\n', line) + 1;
  }
  return { length: code.length, changes };
}

const cache = new Map<string, ReturnType<typeof spans>>();
export function pageFiles(root: string, scripts: Script[]) {
  const seen = new Set<string>();
  for (const script of scripts) {
    const asset = /^https?:\/\/[^/]+\/assets\/([\w.-]+\.js)(?:\?|$)/.exec(script.url)?.[1];
    // Vite also emits synthetic runtime and re-export chunks without source mappings.
    if (!asset || !fs.existsSync(path.join(root, 'server/ui-dist/assets', asset + '.map'))) continue;
    if (!cache.has(asset)) cache.set(asset, spans(root, asset));
    const { length, changes } = cache.get(asset)!;
    // Outer ranges include uncalled nested functions. The innermost range wins.
    const hits = new Uint8Array(length);
    const ranges = script.functions.flatMap(f => f.ranges);
    ranges.sort((a, b) => a.startOffset - b.startOffset || b.endOffset - a.endOffset);
    for (const { startOffset, endOffset, count } of ranges) hits.fill(Number(count > 0), startOffset, endOffset);
    for (const [i, { offset, source }] of changes.entries()) {
      if (!source || !/^(ui|packages)\//.test(source) || seen.has(source)) continue;
      if (hits.subarray(offset, changes[i + 1]?.offset).includes(1)) seen.add(source);
    }
  }
  return [...seen].sort();
}
