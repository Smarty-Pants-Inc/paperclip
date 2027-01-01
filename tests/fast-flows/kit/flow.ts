// The list of flows. A flow names itself in its own file; nothing else has to change when one is added.
import fs from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import type { Flow, Product } from './types.ts';

// Every flows/<area>.flow.ts gives its flows as its default export. Throws with every mistake in the list, before anything starts.
export async function load<X>(product: Product<any, X>, dir: string, sources: string): Promise<Map<string, Flow<X>>> {
  const flows = new Map<string, Flow<X>>(), from = new Map<string, string>(), wrong: string[] = [];
  const there = fs.existsSync(sources); // a machine that only runs flows has no sources
  for (const file of fs.readdirSync(dir).filter((f) => f.endsWith('.flow.ts')).sort()) {
    const { default: list } = await import(pathToFileURL(path.join(dir, file)).href) as { default: Flow<X>[] };
    for (const f of list) {
      const say = (what: string) => wrong.push(`${file}, "${f.name}": ${what}`);
      if (from.has(f.name)) say(`the same name stands in ${from.get(f.name)}`);
      if (!f.covers?.length) say('names no file it covers');
      for (const c of f.covers ?? []) if (there && !fs.existsSync(path.join(sources, c))) say(`covers ${c}, which does not exist`);
      if (!Object.keys(f.roles ?? {}).length) say('has no role');
      const sizes = f.sizes === undefined ? Object.keys(product.sizes) : f.sizes;
      if (!Array.isArray(sizes) || !sizes.length) say('no window size');
      else for (const s of sizes) {
        if (!Object.hasOwn(product.sizes, s)) say(`unknown window size: ${s}`);
        if (sizes.indexOf(s) !== sizes.lastIndexOf(s)) say(`repeated size: ${s}`);
      }
      flows.set(f.name, f); from.set(f.name, file);
    }
  }
  if (wrong.length) throw new Error(`mistakes in the list of flows:\n${wrong.join('\n')}`);
  return flows;
}
