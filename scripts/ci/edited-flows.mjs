#!/usr/bin/env node
/**
 * Which flows with a server of their own (tests/e2e/native-configs.json) a pull request adds or edits.
 * The ones marked "journeys" run before every merge anyway. Any other one used to wait for the landing, also when the
 * change had just written it. A flow is edited when the change touches
 *   - its test file, its config or its entry in the list (a newly measured time alone is no edit);
 *   - a helper: a file under tests/ that one of these imports or names, or that a helper does. Product code is no helper.
 *
 * The program and the list to compare with come from the base of the pull request, so a change can't choose its own.
 * It reads the change in the checkout it's started in. A flow stays "report" only if the base already lists it so: a new
 * one that is red counts, and so does one whose config is edited. In a "report" flow the count still reads the test
 * files that the change adds or edits. If the change can't be read, every flow runs.
 *
 *   node scripts/ci/edited-flows.mjs --base=DIR                 in the first job: the parts for e2e-native.yml, and the line
 *                                                               in the log that ci-count.mjs holds the results against
 *   node scripts/ci/edited-flows.mjs --base=DIR --print FILE... by hand: what a change of these files would run
 */
import { appendFileSync, existsSync, readdirSync, readFileSync, statSync } from 'node:fs';
import path from 'node:path';
import { deal, labelOf, piecesOf } from './flow-parts.mjs';
import { pullRequestChangedFiles } from './nightly-only-suites.mjs';

const E2E = 'tests/e2e';
const LIST = `${E2E}/native-configs.json`;
/** With the two to five minutes of set-up, a part of twelve minutes ends in about fifteen. */
const PART_SECONDS = 720;
const TEST = /\.(?:spec|journey|test)\.[cm]?[jt]sx?$/;
const CONFIG = /\.config\.ts$/;
/** Nearly every flow starts from this config. It also lists test files by name, for the shared run. */
const SHARED = `${E2E}/playwright.config.ts`;

const root = process.cwd();
const base = process.argv.find(arg => arg.startsWith('--base='))?.slice('--base='.length);
const isFile = file => statSync(path.join(root, file), { throwIfNoEntry: false })?.isFile() ?? false;
const read = file => readFileSync(path.join(root, file), 'utf8');
const configsIn = (dir) => {
  const { configs } = JSON.parse(readFileSync(path.join(dir, LIST), 'utf8'));
  for (const { config } of configs) if (!/^playwright-[\w.-]+\.config\.ts$/.test(config)) throw new Error(`${LIST}: ${config} is no config of a flow`);
  return configs;
};

/** The file that an import or a path in the text of `from` stands for, if it is under tests/. A file that the change deletes counts, too. */
function find(target, from, change) {
  const known = file => change.has(file) || isFile(file);
  for (const place of [path.posix.join(path.posix.dirname(from), target), path.posix.normalize(target)]) {
    if (!place.startsWith('tests/')) continue;
    const stem = place.replace(/\.[cm]?jsx?$/, '');
    const hit = [place, ...['.ts', '.tsx', '.mts', '.mjs', '.js', '/index.ts'].map(end => stem + end)].find(known);
    if (hit) return [hit];
    // A fixture can be a whole folder, such as a plugin. The folders above it are only the way there.
    if (place.split('/').length > 3 && /\/fixtures\/[^/]/.test(place) && existsSync(path.join(root, place))) {
      return readdirSync(path.join(root, place), { recursive: true }).map(name => path.posix.join(place, name)).filter(isFile);
    }
  }
  return [];
}

/** Everything under tests/ that a file imports or names, and what that does in turn. */
function reach(starts, change) {
  const seen = new Set(starts);
  for (const file of seen) {
    if (!isFile(file) || !/\.[cm]?[jt]sx?$|\/[^./]+$/.test(file)) continue;
    const text = read(file);
    const imports = new Set([...text.matchAll(/(?:from\s+|import\s+|(?:import|require)\s*\(\s*)["']([^"']+)["']/g)].map(([, target]) => target));
    for (const target of new Set([...imports, ...(text.match(/[\w@./-]+/g) ?? [])])) {
      if (!/[./]/.test(target)) continue;
      // Another flow's test or config that is only named, in a list or a comment, is not part of this one. Nor is the list.
      for (const hit of find(target, file, change)) if (imports.has(target) || !(TEST.test(hit) || CONFIG.test(hit) || hit === LIST)) seen.add(hit);
    }
  }
  return seen;
}

/** The test files of a config: `testMatch` without `testIgnore`. null if the text doesn't say it in plain strings, or none is there. */
function testsOf(config) {
  const text = read(`${E2E}/${config}`);
  const patterns = (key) => {
    const value = new RegExp(`^\\s*${key}:\\s*(\\[[^\\]]*\\]|"[^"]*"),?\\s*$`, 'm').exec(text)?.[1];
    return value && [...value.matchAll(/"([^"]+)"/g)].map(([, pattern]) => pattern);
  };
  const match = patterns('testMatch');
  if (!match?.length) return null;
  const ignored = patterns('testIgnore') ?? [];
  const fits = name => pattern => new RegExp(`(?:^|/)${pattern.replace(/[.+^${}()|[\]\\]/g, '\\$&').replace(/\*\*\/|\*/g, star => (star === '*' ? '[^/]*' : '(?:.*/)?'))}$`).test(name);
  const found = readdirSync(path.join(root, E2E), { recursive: true }).filter(name => TEST.test(name) && match.some(fits(name)) && !ignored.some(fits(name)))
    .map(name => `${E2E}/${name}`);
  return found.length ? found : null;
}

/** The shared config without the names of test files: a new name in its lists changes nothing for a flow of its own. */
const withoutTestNames = text => text.replace(/"[^"\n]*\.(?:spec|journey)\.ts",?\s*/g, '').replace(/,(?=\s*\])/g, '');

function edited(changed, before) {
  const change = new Set(changed);
  if (change.has(SHARED) && existsSync(path.join(base, SHARED)) && isFile(SHARED)
    && withoutTestNames(readFileSync(path.join(base, SHARED), 'utf8')) === withoutTestNames(read(SHARED))) change.delete(SHARED);
  const entryText = entry => entry && JSON.stringify({ ...entry, seconds: Array.isArray(entry.seconds) ? entry.seconds.length : 1 });
  const chosen = [];
  for (const entry of configsIn(root)) {
    const config = `${E2E}/${entry.config}`;
    // A missing config is the listing guard's to report.
    if (entry.journeys || !isFile(config)) continue;
    const was = before.get(entry.config);
    const tests = testsOf(entry.config);
    const why = entryText(was) !== entryText(entry) ? 'its entry in the list'
      : tests ? [...reach([config, ...tests], change)].find(file => change.has(file))
        : [...change].find(file => file.startsWith('tests/'));
    if (why) chosen.push({ ...entry, why, rebuilt: change.has(config) });
  }
  return chosen;
}

/** As few machines as keep every part within PART_SECONDS. A flow that alone takes longer needs no more of them. */
function parts(pieces) {
  const longest = Math.max(PART_SECONDS, ...pieces.map(piece => piece.seconds ?? 60));
  let count = 1;
  while (count < Math.min(9, pieces.length) && deal(pieces, count).some(share => share.seconds > longest)) count += 1;
  return deal(pieces, count).map(({ entries }, i) => ({ part: `${i + 1}/${count}`, report: `native-edited-${i + 1}-of-${count}`,
    flows: entries.map(entry => ({ flow: labelOf(entry), mode: entry.mode })) }));
}

const print = process.argv.indexOf('--print');
let chosen, before;
try {
  if (!base || !existsSync(path.join(base, LIST))) throw new Error('no base to compare with');
  before = new Map(configsIn(base).map(entry => [entry.config, entry]));
  const changed = print > 0 ? process.argv.slice(print + 1) : pullRequestChangedFiles();
  if (!changed) throw new Error('no pull request');
  chosen = edited(changed, before);
} catch (error) {
  console.log(`::warning title=Edited flows::The change can't be read, so every flow runs: ${error.message}`);
  chosen = configsIn(root).filter(entry => !entry.journeys).map(entry => ({ ...entry, why: 'the change can\'t be read' }));
}
// Only without a base does a flow's own entry say whether it's a known red.
if (before) chosen = chosen.map(entry => ({ ...entry, mode: before.get(entry.config)?.mode === 'report' && !entry.rebuilt ? entry.mode : 'strict' }));
const pieces = piecesOf(chosen);
console.log(chosen.length ? `${chosen.length} flows with a server of their own are added or edited:` : 'No flow with a server of its own is added or edited.');
for (const { config, mode, why } of chosen) console.log(`  ${config} (${mode}): ${why}`);
if (print < 0) {
  console.log(`ci-count: edited flows ${JSON.stringify({ flows: pieces.map(labelOf), report: pieces.filter(piece => piece.mode === 'report').map(labelOf) })}`);
  if (pieces.length) appendFileSync(process.env.GITHUB_OUTPUT, `edited_flows=${JSON.stringify(parts(pieces))}\n`);
}
