// Fork: the Runner program that the server puts into its sandboxes is compared with the checksums an operator wrote down, before each start.
// PAPERCLIP_RUNNER_REMOTE_BINARY_SUMS_FILE names a file with one SHA-256 checksum a line. A program whose checksum is not in it reaches no sandbox.
import { createHash } from "node:crypto";
import { constants } from "node:fs";
import { mkdtemp, open, readFile, realpath, rm, stat } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { logger } from "../../middleware/logger.js";
import { RUNNER_CHECKSUM_MISMATCH_CODE, RunnerArtifactRefusedError } from "../runner-artifact-wait.fork.js";
import { cachedFileSha256, forgetFileSha256 } from "./off-loop-file-work.js";
import { configuredRunnerBinaries } from "./provider-pack-path.js";

const SETTING = "PAPERCLIP_RUNNER_REMOTE_BINARY_SUMS_FILE";
const SUMS_FILE_LIMIT = 1024 * 1024;

/** The program of one start: the file itself behind every link, and its checksum once that was found in the list. Without one nothing was compared. */
export type CheckedRunnerBinary = { configured: string; path: string; digest: string | null };
type State = "ok" | "mismatch" | "unchecked";

// What this process knows. Health reads it and looks at no file.
let sums: { file: string; key: string; good: ReadonlySet<string> | null; trouble: string | null } | null = null;
const found = new Map<string, State>();
/** The programs whose mismatch stands in the log, each with the settings that led to it. */
const wrong = new Map<string, Set<string>>();
const warned = new Set<string>();

const short = (digest: string) => digest.replace(/^sha256:/, "").slice(0, 12);
const reasonOf = (error: unknown) => (error as NodeJS.ErrnoException | null)?.code ?? "unreadable";

/** The good checksums. The list is read again when its file changes, or when `again` is set. A list that is gone or can't be understood takes none
 * of them back: the last good one goes on counting, and the log says so once. */
async function goodSums(file: string, again = false): Promise<ReadonlySet<string> | null> {
  if (sums?.file !== file) sums = { file, key: "", good: null, trouble: null };
  const known = sums;
  let trouble: string, key = "";
  try {
    const { dev, ino, size, mtimeNs, ctimeNs } = await stat(file, { bigint: true });
    key = [dev, ino, size, mtimeNs, ctimeNs].join(":");
    if (!again && known.key === key) return known.good;
    if (size > SUMS_FILE_LIMIT) throw new Error("it is too large for a list of checksums");
    const lines = (await readFile(file, "utf8")).split("\n").map(line => line.trim());
    const other = lines.findIndex(line => line && !/^[a-f0-9]{64}$/.test(line));
    if (other >= 0) throw new Error(`line ${other + 1} is no SHA-256 checksum`);
    const good = new Set(lines.filter(Boolean));
    if (!good.size) throw new Error("it names no checksum");
    if (known.trouble) logger.info({ file }, `${SETTING} can be read again`);
    Object.assign(known, { key, good, trouble: null });
    return good;
  } catch (error) { trouble = reasonOf(error) === "unreadable" ? (error as Error).message : reasonOf(error); }
  if (known.trouble !== trouble) logger.error({ file, reason: trouble }, `${SETTING} can't be used. ${known.good
    ? "The checksums read before go on counting" : "The Runner programs are not checked"}`);
  Object.assign(known, { key, trouble });
  return known.good;
}

function warnUnchecked(configured: string, path: string, why: string): CheckedRunnerBinary {
  found.set(configured, "unchecked");
  if (!warned.has(path)) logger.warn({ file: path }, `The Runner program for the sandboxes is not compared with a checksum: ${why}`);
  warned.add(path);
  return { configured, path, digest: null };
}

/** Says it once for each program, however many starts meet it, and refuses this one. */
function refuse(configured: string, path: string, reason: string, actual: string | null = null, cause?: unknown): RunnerArtifactRefusedError {
  found.set(configured, "mismatch");
  const settings = wrong.get(path);
  if (!settings) logger.error({ file: path, ...(path === configured ? {} : { configured }), reason, actual: actual && short(actual),
    expected: [...sums?.good ?? []].slice(0, 20).map(short) }, "The Runner program is not the expected one: no sandbox gets it, and the starts that need it wait");
  wrong.set(path, (settings ?? new Set()).add(configured));
  return new RunnerArtifactRefusedError(RUNNER_CHECKSUM_MISMATCH_CODE, reason, cause === undefined ? undefined : { cause });
}

function accept(configured: string, path: string) {
  found.set(configured, "ok");
  for (const [bad, settings] of wrong) {
    if (bad !== path && !settings.delete(configured)) continue;
    if (bad === path || !settings.size) { wrong.delete(bad); logger.info({ file: path, ...(path === configured ? {} : { configured }) }, "The Runner program is the expected one again"); }
  }
}

/** Follows the configured path once and checks the file it leads to. The caller goes on with that file, never with the path: a link can be turned at
 * any moment. Throws RunnerArtifactRefusedError for a program that is not in the list, or that isn't there. */
export async function checkRunnerBinary(configured: string): Promise<CheckedRunnerBinary> {
  const file = process.env[SETTING]?.trim();
  if (!file) return warnUnchecked(configured, configured, `${SETTING} is not set`);
  const good = await goodSums(file);
  let path = configured, digest: string;
  try {
    path = await realpath(configured);
    if (!(await stat(path)).isFile()) throw Object.assign(new Error("not a file"), { code: "not_a_file" });
    if (!good) return warnUnchecked(configured, path, `${SETTING} can't be used`);
    digest = await cachedFileSha256(path);
  } catch (error) { throw refuse(configured, path, reasonOf(error), null, error); }
  const listed = (list: ReadonlySet<string> | null) => list?.has(digest.slice("sha256:".length)) === true;
  // A line can have been added within the same tick of the file's clock. So the list is read once more before it says no.
  if (!listed(good) && !listed(await goodSums(file, true))) throw refuse(configured, path, "checksum_not_listed", digest);
  accept(configured, path);
  return { configured, path, digest };
}

/** Hands on the very bytes that have the checked checksum: a private copy, hashed while it is made. What happens to the program's own file after its
 * check can't reach a sandbox any more. */
export async function sendCheckedRunner(runner: CheckedRunnerBinary, send: (path: string) => Promise<void>): Promise<void> {
  if (!runner.digest) return send(runner.path);
  const folder = await mkdtemp(join(tmpdir(), "paperclip-runner-program-"));
  try {
    const source = await open(runner.path, constants.O_RDONLY | constants.O_NOFOLLOW)
      .catch(error => { throw refuse(runner.configured, runner.path, reasonOf(error), null, error); });
    const copy = join(folder, "paperclip-runnerd"), hash = createHash("sha256");
    try {
      const target = await open(copy, "wx", 0o600);
      try {
        for await (const chunk of source.createReadStream({ autoClose: false })) { hash.update(chunk); await target.writeFile(chunk); }
      } finally { await target.close(); }
    } finally { await source.close(); }
    const digest = `sha256:${hash.digest("hex")}`;
    if (digest !== runner.digest) {
      forgetFileSha256(runner.path);
      throw refuse(runner.configured, runner.path, "changed_after_its_check", digest);
    }
    await send(copy);
  } finally { await rm(folder, { recursive: true, force: true }); }
}

/** For the full answer of /api/health: each configured program as its last check found it. */
export function runnerBinaryHealth(env: Record<string, string | undefined> = process.env) {
  const binaries = configuredRunnerBinaries(env).map(({ environmentId, path }) => ({ environmentId, path, state: found.get(path) ?? "unchecked" as State }));
  const file = env[SETTING]?.trim();
  return binaries.length ? { runnerBinaries: { binaries, ...(file ? { sumsFile: { path: file, problem: sums?.file === file ? sums.trouble : null } } : {}) } } : {};
}
