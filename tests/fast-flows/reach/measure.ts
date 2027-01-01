import fs from 'node:fs';
import path from 'node:path';
import { connect } from 'node:net';
import type { surfaceOf } from '@e2e-dev/web';
import { product } from '../product.ts';
import { pageFiles } from './page.ts';

const out = process.env.FLOWS_REACH!;

async function serverFiles(): Promise<string[]> {
  const socket = connect(path.join(out, 'server.sock'));
  let data = '';
  for await (const part of socket) data += part;
  return JSON.parse(data);
}

export async function measure(id: string) {
  if (process.env.FLOWS_WORKERS !== '1') throw Error('server coverage needs one flow at a time');
  const { flowSurface } = globalThis as typeof globalThis & { flowSurface: ReturnType<typeof surfaceOf> };
  const { coverage } = flowSurface!.page();
  await coverage.startJSCoverage({ resetOnNavigation: false });
  await serverFiles();
  return async () => {
    const server = await serverFiles();
    const page = pageFiles(product.root, await coverage.stopJSCoverage());
    if (!page.length || !server.length) throw Error('no page or server coverage for ' + id);
    fs.appendFileSync(path.join(out, 'flows.jsonl'), JSON.stringify({ run: process.env.FLOWS_RUN, id, page, server }) + '\n');
  };
}
