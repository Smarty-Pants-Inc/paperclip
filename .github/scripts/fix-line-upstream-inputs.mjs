#!/usr/bin/env node
/**
 * fix-line-upstream-inputs.mjs
 *
 * One-time input extraction for the fix-line lockfile refresh of one reviewed upstream cutoff.
 * It reads Git objects from the upstream cutoff as data only.
 * It never checks out or runs upstream code. It writes exactly these nine files:
 * - the seven nested manifests: fix-line's bytes with upstream's dependencies/devDependencies;
 * - root package.json: fix-line's bytes with pnpm.overrides set to upstream's (scripts and
 *   patchedDependencies stay fix-line's);
 * - pnpm-workspace.yaml: the clean three-way merge of merge base, fix-line and upstream.
 * Every result must equal its independently reviewed blob, or nothing is written.
 *
 * Keep this file free of imports outside node:*.
 *
 * Usage: node .github/scripts/fix-line-upstream-inputs.mjs --base <fix-line sha> --upstream <sha>
 *          --merge-base <sha> --write
 *        node .github/scripts/fix-line-upstream-inputs.mjs --check
 * --check needs no upstream objects: each of the nine files must be a regular file with its reviewed blob.
 */
import { createHash } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { lstatSync, mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';

export const UPSTREAM_CUTOFF = '04fbf451366dd7558edfd3a478d1218ec2d328da';
export const UPSTREAM_MERGE_BASE = 'cab3913ebb12620ea2bda4615e604c095d59a779';
export const DEPENDENCY_FIELDS = ['dependencies', 'devDependencies'];
export const NESTED_MANIFESTS = [
  'packages/adapters/cursor-cloud/package.json',
  'packages/adapters/openclaw-gateway/package.json',
  'packages/google-sheets-mcp-server/package.json',
  'packages/kv-demo-mcp-server/package.json',
  'packages/mcp-server/package.json',
  'server/package.json',
  'ui/package.json',
];
export const ROOT_MANIFEST = 'package.json';
export const WORKSPACE = 'pnpm-workspace.yaml';
// Reviewed result blobs: an independently produced table of the expected file contents.
export const REVIEWED_BLOBS = Object.freeze({
  'packages/adapters/cursor-cloud/package.json': '96aee0b26d1b1e71f102a9d9965dd4007b5e7464',
  'packages/adapters/openclaw-gateway/package.json': '871301cceb567f5b93689be3f14736d039ef13a7',
  'packages/google-sheets-mcp-server/package.json': '3976b93ecc4a0bad42512d8de98a4fc1d0f71e09',
  'packages/kv-demo-mcp-server/package.json': '4ce5cf62a55c05d90e5d9ee31e86c3ee0bb0bc85',
  'packages/mcp-server/package.json': '17b99cb78806aa3c8912718365d62fbbceffcbdf',
  'server/package.json': 'b1e7259980ab6a1c725ef416247b8fd157e97751',
  'ui/package.json': '09f883a2bdeb1844059f0c35e56ba85233565656',
  'package.json': 'a8e5e7e0bf07dd552d768aa1d15c8f5c509e6aa7',
  'pnpm-workspace.yaml': '8afcb6315e0fbc7244edb0d26a4992f80f4abc65',
});
export const INPUT_FILES = Object.keys(REVIEWED_BLOBS);

export const gitBlob = (bytes) => createHash('sha1').update(`blob ${bytes.length}\0`).update(bytes).digest('hex');
const refuse = (reason) => { throw new Error(`Upstream input extraction refused: ${reason}`); };
const sameJson = (a, b) => JSON.stringify(a) === JSON.stringify(b);
const json = (text, file) => {
  const value = JSON.parse(text);
  // Rewriting must keep fix-line's formatting byte for byte.
  if (`${JSON.stringify(value, null, 2)}\n` !== text) refuse(`${file} is not 2-space JSON with a final newline`);
  return value;
};

/** Fix-line's manifest with only the dependency fields taken from upstream. */
export function mergeNestedManifest({ file, base, fixLine, upstream }) {
  const [b, f, u] = [json(base, file), json(fixLine, file), json(upstream, file)];
  if (!sameJson(b, f)) refuse(`${file} changed on fix-line since the merge base`);
  for (const key of new Set([...Object.keys(b), ...Object.keys(u)])) {
    if (!DEPENDENCY_FIELDS.includes(key) && !sameJson(b[key], u[key])) refuse(`upstream changed ${file}#${key}`);
  }
  const result = {};
  for (const [key, value] of Object.entries(f)) result[key] = DEPENDENCY_FIELDS.includes(key) ? u[key] : value;
  for (const key of DEPENDENCY_FIELDS) if (!(key in f) && key in u) refuse(`upstream added ${file}#${key}`);
  return `${JSON.stringify(result, null, 2)}\n`;
}

/** Fix-line's root manifest with pnpm.overrides taken from upstream. Nothing else moves. */
export function mergeRootManifest({ fixLine, upstream }) {
  const [f, u] = [json(fixLine, ROOT_MANIFEST), json(upstream, ROOT_MANIFEST)];
  const fixOverrides = f.pnpm?.overrides, upOverrides = u.pnpm?.overrides;
  if (!fixOverrides || !upOverrides) refuse('package.json#pnpm.overrides missing');
  // Upstream may add overrides. It may not change or drop one that fix-line keeps.
  for (const [name, range] of Object.entries(fixOverrides)) {
    if (upOverrides[name] !== range) refuse(`upstream changes or drops override ${name}`);
  }
  for (const [name, patch] of Object.entries(u.pnpm.patchedDependencies ?? {})) {
    if (f.pnpm.patchedDependencies?.[name] !== patch) refuse(`fix-line lacks upstream patch ${name}`);
  }
  return `${JSON.stringify({ ...f, pnpm: { ...f.pnpm, overrides: upOverrides } }, null, 2)}\n`;
}

/** Clean three-way text merge (merge base, fix-line, upstream). Any conflict refuses. */
export function mergeWorkspace({ base, fixLine, upstream }) {
  const root = mkdtempSync(path.join(tmpdir(), 'fix-line-workspace-'));
  try {
    const names = { base: 'base.yaml', fixLine: 'fix-line.yaml', upstream: 'upstream.yaml' };
    writeFileSync(path.join(root, names.base), base);
    writeFileSync(path.join(root, names.fixLine), fixLine);
    writeFileSync(path.join(root, names.upstream), upstream);
    try {
      return execFileSync('git', ['merge-file', '-p', names.fixLine, names.base, names.upstream], { cwd: root, encoding: 'utf8' });
    } catch {
      return refuse(`${WORKSPACE} does not merge cleanly`);
    }
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
}

/** Compute the nine inputs from Git objects and require each reviewed blob. */
export function extractInputs({ read, base, upstream, mergeBase }) {
  const out = {};
  for (const file of NESTED_MANIFESTS) {
    out[file] = mergeNestedManifest({ file, base: read(mergeBase, file), fixLine: read(base, file), upstream: read(upstream, file) });
  }
  out[ROOT_MANIFEST] = mergeRootManifest({ fixLine: read(base, ROOT_MANIFEST), upstream: read(upstream, ROOT_MANIFEST) });
  out[WORKSPACE] = mergeWorkspace({ base: read(mergeBase, WORKSPACE), fixLine: read(base, WORKSPACE), upstream: read(upstream, WORKSPACE) });
  const mismatched = INPUT_FILES.filter((file) => gitBlob(Buffer.from(out[file])) !== REVIEWED_BLOBS[file]);
  if (mismatched.length > 0) refuse(`result differs from the reviewed blob for ${mismatched.join(', ')}`);
  return out;
}

if (process.argv[1] && realpathSync(path.resolve(process.argv[1])) === realpathSync(fileURLToPath(import.meta.url))) {
  const { values } = parseArgs({ options: {
    base: { type: 'string' }, upstream: { type: 'string' }, 'merge-base': { type: 'string' },
    check: { type: 'boolean', default: false }, write: { type: 'boolean', default: false },
  } });
  const sha = (value) => /^[a-f0-9]{40}$/.test(value ?? '');
  const writeUsage = values.write && !values.check && sha(values.base) && values.upstream === UPSTREAM_CUTOFF
    && values['merge-base'] === UPSTREAM_MERGE_BASE;
  const checkUsage = values.check && !values.write && !values.base && !values.upstream && !values['merge-base'];
  if (!writeUsage && !checkUsage) {
    throw new Error('Usage: fix-line-upstream-inputs.mjs --base <sha> --upstream <cutoff> --merge-base <sha> --write | --check');
  }
  const root = execFileSync('git', ['rev-parse', '--show-toplevel'], { encoding: 'utf8' }).trim();
  const read = (revision, file) => execFileSync('git', ['show', `${revision}:${file}`], { cwd: root, encoding: 'utf8', maxBuffer: 16 * 1024 * 1024 });
  const inputs = values.write ? extractInputs({ read, base: values.base, upstream: values.upstream, mergeBase: values['merge-base'] }) : {};
  for (const file of INPUT_FILES) {
    const target = path.join(root, file);
    const stat = lstatSync(target);
    if (!stat.isFile() || stat.isSymbolicLink()) refuse(`${file} is not a regular file`);
    if (values.write) writeFileSync(target, inputs[file]);
    else if (gitBlob(readFileSync(target)) !== REVIEWED_BLOBS[file]) refuse(`${file} differs from the reviewed blob`);
    console.log(`${REVIEWED_BLOBS[file]} ${file}`);
  }
}
