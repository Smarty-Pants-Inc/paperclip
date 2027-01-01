// Fork-only harness: one real operator-managed agy run on the local target, read back over HTTP.
//
// The Runner launches an operator's agy only as the OS user whose account home the operator assigned: it compares
// the assignment with the account database (os.userInfo). Use only a disposable hosted CI machine or an isolated
// Linux test namespace with a dedicated temporary OS account. Under that home it writes only ~/.gemini (the two
// credits-off settings and the stand-in's records) and refuses if ~/.gemini already exists. The stack's HOME
// and the copy of Node it runs on included, is in its own temporary directory. It removes both when it closes.
// Anywhere else it refuses. The worker (agy-operator-run.fork.test-worker.ts) runs the real server stack and one
// wake of the agent; the caller reads the run back through the board's HTTP routes.
import { spawn, spawnSync, type ChildProcessWithoutNullStreams } from "node:child_process";
import { randomBytes } from "node:crypto";
import { existsSync } from "node:fs";
import { chmod, copyFile, mkdir, mkdtemp, readdir, realpath, rm, stat, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir, userInfo } from "node:os";
import { join, resolve } from "node:path";
import { startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import { ANTIGRAVITY_API_KEY_DEFAULT_MODEL } from "@paperclipai/shared";
import { LOCAL_OPERATOR_HEADER, localOperatorBrowserToken } from "@paperclipai/shared/local-operator-credential";
import { defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";
import type { AgyOperatorRunWorkerInput } from "./agy-operator-run.fork.test-worker.js";

const runnerPackage = resolve(import.meta.dirname, "../../../../packages/paperclip-runner");

/**
 * A disposable hosted CI machine, by the runner's own signals: GitHub Actions on Linux with its per-job temporary
 * directory. No variable of ours can turn this on.
 */
export const onDisposableCiMachine = process.platform === "linux" && process.env.GITHUB_ACTIONS === "true"
  && Boolean(process.env.RUNNER_TEMP?.trim());

// An isolated Linux test namespace may instead give the process a throwaway OS home on tmpfs.
export const disposableAgyAccount = onDisposableCiMachine || (process.platform === "linux"
  && process.env.AGY_TEST_DISPOSABLE_ACCOUNT === "1" && userInfo().homedir === "/tmp/agy-disposable-account"
  && process.env.HOME === userInfo().homedir);

/** agy's token file when no keyring is available, in ~/.gemini/antigravity-cli. */
const AGY_CREDENTIAL_FILE = "antigravity-oauth-token";

/** The stand-in's one reply. It reaches the run's events and log, so a search for absent text can be shown to see. */
export const STAND_IN_AGY_REPLY = "Done. PCCONTROL-agy-stand-in-reply";

/**
 * A stand-in for an installed agy (1.6.0). It answers --version and login --status, then speaks ACP: initialize,
 * session/new, and session/prompt with one reply (STAND_IN_AGY_REPLY) and end_turn. Every launch appends its argv
 * and update switch to <home>/.gemini/launches, and every conversation it opens or resumes a line to
 * <home>/.gemini/conversations: which one, and the agent's files that its instructions name, as it finds them there.
 * With `handsIn` it also hands each message's work in, through the tool server that Paperclip named for the conversation.
 */
export function standInAgy(nodePath = process.execPath, handsIn = false): string {
  const handIn = !handsIn ? "" : `
let paperclip, current, reply, pending;
async function handIn(prompt) {
  const { completionContract, completion } = JSON.parse(prompt[0].text);
  const ids = completionContract?.criteria.map(({ id }) => id) ?? completion.criterionIds;
  const headers = { 'content-type': 'application/json', accept: 'application/json, text/event-stream',
    ...Object.fromEntries((paperclip.headers ?? []).map(({ name, value }) => [name, value])) };
  const call = (id, method, params) => fetch(paperclip.url, { method: 'POST', headers, body: JSON.stringify({ jsonrpc: '2.0', id, method, params }) });
  await call(1, 'initialize', { protocolVersion: '2025-03-26', capabilities: {}, clientInfo: { name: 'stand-in', version: '1' } });
  const hold = current.text.includes('HOLD-FOR-EDIT') && current.text.includes('NOTE-v1');
  let action, direct;
  if (hold) {
    const list = await (await call(4, 'tools/list', {})).text();
    direct = list.match(/"name"\\s*:\\s*"(app_[^"]*fruit[^"]*)"/)?.[1];
    if (!direct) {
      const response = await (await call(6, 'tools/call', { name: 'paperclip_search_assigned_tools', arguments: { query: 'fruit' } })).text();
      const envelope = JSON.parse(response.slice(response.indexOf('{')));
      const data = envelope.result?.structuredContent ?? (envelope.result?.content?.[0]?.text?.startsWith('{') ? JSON.parse(envelope.result.content[0].text) : {});
      action = data.tools?.find(t => t.name.includes('fruit'));
    }
  }
  if (/ENTRY-v[12]/.test(current.text)) {
    const skill = await (await call(3, 'tools/call', { name: 'read_assigned_skill',
      arguments: { skill: 'orchard', path: 'SKILL.md', offset: 0 } })).text();
    const historyPath = store + '/history-' + current.sessionId;
    const history = fs.existsSync(historyPath) ? JSON.parse(fs.readFileSync(historyPath, 'utf8')) : [];
    // The model sees the saved messages, the current append and the read of the pinned skill.
    // Only a new conversation chooses a word. Never recover it from the task or the wake.
    const request = { history, initial: history[0]?.system ?? current.text, system: current.text, prompt: prompt[0].text, skill };
    reply = request.history[0]?.word ?? 'orchid-' + require('node:crypto').randomBytes(6).toString('hex');
    const entry = { prompt: request.prompt, word: reply, system: request.system };
    fs.writeFileSync(historyPath, JSON.stringify([...history, entry]), { mode: 0o600 });
    const evidence = message => ({ word: message.word, first: message.prompt.includes('Choose a flower') });
    fs.appendFileSync(store + '/requests', JSON.stringify({ sessionId: current.sessionId, pid: process.pid,
      prior: request.history.map(evidence), ...evidence(entry), original: request.initial.match(/NOTE-v[12]/)?.[0], skill: request.skill.match(/SKILL-v[12]/)?.[0],
      note: request.system.match(/NOTE-v[12]/)?.[0], entry: request.system.match(/ENTRY-v[12]/)?.[0] }) + '\\n');
  }
  if (hold) {
    await new Promise(resolve => {
      const watch = fs.watch(store, check);
      function check() { if (fs.existsSync(store + '/edited')) { watch.close(); resolve(); } }
      check();
    });
    const tool = direct ? { name: direct, arguments: {} } :
      { name: 'paperclip_call_assigned_tool', arguments: { name: action?.name, ref: action?.ref, arguments: {} } };
    const result = await (await call(5, 'tools/call', tool)).text();
    if (result.includes('NOTE-v2')) throw new Error('New instructions delivered to the old process');
    return false;
  }
  await call(2, 'tools/call', { name: 'paperclip_finish', arguments: { reportedWorkDisposition: 'done', summary: 'Done.',
    completionClaim: { contractRevision: String((completionContract ?? completion).revision), objectiveSatisfied: true, remainingWork: [],
      criteria: ids.map(criterionId => ({ criterionId, status: 'satisfied', evidenceRefs: [] })) },
    evidence: [], verification: [], artifacts: [], attentionRequests: [] } });
}`;
  return `#!${nodePath}
const fs = require('node:fs');
const store = process.env.HOME + '/.gemini';
fs.appendFileSync(store + '/launches', JSON.stringify([process.env.AGY_CLI_DISABLE_AUTO_UPDATE ?? null, ...process.argv.slice(2)]) + '\\n');
if (process.argv[2] === '--version') { console.log('1.6.0'); process.exit(0); }
if (process.argv[2] === 'login' && process.argv[3] === '--status') process.exit(0);
const send = message => process.stdout.write(JSON.stringify({ jsonrpc: '2.0', ...message }) + '\\n');
const model = ${JSON.stringify(ANTIGRAVITY_API_KEY_DEFAULT_MODEL)};${handIn}
require('node:readline').createInterface({ input: process.stdin }).on('line', ${handsIn ? "async " : ""}line => {
  const { id, method, params } = JSON.parse(line);
  ${handsIn ? "if (method === 'session/cancel' && pending !== undefined) return send({ id: pending, result: { stopReason: 'cancelled' } });" : ""}
  if (id === undefined) return;
  if (method === 'initialize') return send({ id, result: { protocolVersion: 1,
    agentInfo: { name: 'Antigravity ACP Server', version: '1.6.0' },
    agentCapabilities: { loadSession: true, _meta: { antigravity: { systemPrompt: { append: true } } } },
    authMethods: [{ id: 'oauth-personal', name: 'Google' }] } });
  if (method === 'session/new' || method === 'session/resume') {
    const sessionId = (params && params.sessionId) || require('node:crypto').randomUUID();
    const text = params?._meta?.antigravity?.systemPrompt?.append ?? '';
    const files = /persistent agent directory \\(AGENT_HOME\\) is (.+?)\\. This is the current/.exec(text)?.[1] ?? null;
    let entry = null;
    try { entry = files && fs.readFileSync(files + '/AGENTS.md', 'utf8'); } catch (error) { entry = error.code; }
    ${handsIn ? "current = { sessionId, text }; paperclip = params.mcpServers.find(server => server.name === 'paperclip');" : ""}
    fs.appendFileSync(store + '/conversations', JSON.stringify({ method, sessionId, files, entry }) + '\\n');
    return send({ id, result: { sessionId, models: { currentModelId: model,
      availableModels: [{ modelId: model, name: 'Stand-in model' }, { modelId: 'gemini-3.8-flash-low', name: 'Other' }] } } });
  }
  if (method === 'session/set_model') return send({ id, result: { models: { currentModelId: params.modelId } } });
  if (method === 'session/prompt') {
    ${handsIn ? "pending = id; if (await handIn(params.prompt) === false) return; pending = undefined;" : ""}
    send({ method: 'session/update', params: { sessionId: params.sessionId,
      update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: ${handsIn ? "reply ?? " : ""}${JSON.stringify(STAND_IN_AGY_REPLY)} } } } });
    return send({ id, result: { stopReason: 'end_turn' } });
  }
  send({ id, result: {} });
});
`;
}

export interface AgyOperatorRun {
  baseUrl: string;
  companyId: string;
  agentId: string;
  runId: string;
  status: string;
  errorCode: string | null;
  /** Every run of the task, in the order of its messages; the one above is the first. */
  runs: Array<{ runId: string; status: string; errorCode: string | null; before: string | null; after: string | null }>;
  /** The account home the operator assigned: this machine's own. */
  home: string;
  /** The harness's own temporary directory (on a hosted machine it is inside the home). */
  root: string;
  /** The stand-in agy's installed path, in the harness's own temporary directory. */
  agyPath: string;
  /** The name of the account's agy credential file, and the secret this harness planted in it. */
  credentialFile: string;
  credentialMarker: string;
  /** Each launch artifact the Runner checks, as `stat -c '%a %n'` prints it: the Node it was given, then the sidecar. */
  launchArtifacts: string[];
  /** Worker stderr. The Runner consumes the sidecar's private stderr pipe; check that directly in its own test. */
  stderr(): string;
  /** Everything the server stack wrote to stdout (its logs). */
  stdout(): string;
  /** Reads a board route over HTTP with the local operator's credential. */
  get(path: string): Promise<{ status: number; body: unknown }>;
  close(): Promise<void>;
}

async function unsealAndRemove(root: string) {
  const pending = [root];
  while (pending.length) {
    const directory = pending.pop()!;
    await chmod(directory, 0o700).catch(() => undefined);
    for (const entry of await readdir(directory, { withFileTypes: true }).catch(() => [])) {
      if (entry.isDirectory()) pending.push(join(directory, entry.name));
    }
  }
  await rm(root, { recursive: true, force: true });
}

/** This process's environment without the XDG base directories, which follow the stack's own HOME instead. */
function stackEnvironment(): NodeJS.ProcessEnv {
  const environment = { ...process.env };
  for (const name of ["XDG_CONFIG_HOME", "XDG_CACHE_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME"]) delete environment[name];
  return environment;
}

/** The Runner's sidecar bundle, built by the Runner's own bundler when this checkout has not built it. */
function ensureRunnerSidecarBundle() {
  if (existsSync(join(runnerPackage, "dist/cli/acpx-runtime-sidecar.cjs"))) return;
  const built = spawnSync(process.execPath, [join(runnerPackage, "scripts/build-verified-provider-entrypoints.mjs")],
    { cwd: runnerPackage, stdio: "inherit", timeout: 300_000 });
  if (built.status !== 0) throw new Error("The Runner's provider entrypoints did not build");
}

/**
 * The Runner refuses a group- or world-writable launch artifact, and a local launch must use the Node that runs the
 * server stack and the checkout's own sidecar bundle. A hosted machine's tool cache or umask can leave either
 * writable by others. So the stack runs on a copy of Node that only the harness owns, mode 0555, as a provider pack
 * install leaves it, and the sidecar bundle loses its group and other write bits where it is.
 */
async function prepareLaunchArtifacts(root: string) {
  const node = join(root, "node");
  await copyFile(process.execPath, node);
  await chmod(node, 0o555);
  const sidecar = join(runnerPackage, "dist/cli/acpx-runtime-sidecar.cjs");
  const mode = (await stat(sidecar)).mode & 0o7777;
  if (mode & 0o022) await chmod(sidecar, mode & ~0o022);
  const modes = await Promise.all([node, sidecar].map(async path => `${((await stat(path)).mode & 0o7777).toString(8)} ${path}`));
  return { node, launchArtifacts: modes };
}

/**
 * Starts one operator-managed agy run with the given stand-in, and resolves once the run has finished. With
 * `instructions` the agent has that AGENTS.md; each of `comments` is a further message, sent when the one before it is done.
 */
export async function startAgyOperatorRun(options: { executableName?: string; timeoutMs?: number; instructions?: string; comments?: string[]; change?: AgyOperatorRunWorkerInput["change"] } = {}): Promise<AgyOperatorRun> {
  if (!disposableAgyAccount) throw new Error("The agy operator run harness uses the machine's own account; it requires a disposable account.");
  const runnerd = defaultCapabilityRunnerdBinary();
  if (!existsSync(runnerd)) throw new Error(`The native Runner is not built: ${runnerd}`);
  ensureRunnerSidecarBundle();
  const { username, homedir } = userInfo();
  const home = await realpath(homedir);
  const store = join(home, ".gemini");
  if (existsSync(store)) throw new Error("This account already has agy settings; the harness leaves them alone.");
  const root = await realpath(await mkdtemp(join(process.env.RUNNER_TEMP ?? tmpdir(), "agy-operator-run-")));
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let child: ChildProcessWithoutNullStreams | undefined;
  let exited: Promise<number | null> = Promise.resolve(null);
  const close = async () => {
    if (child && child.exitCode === null && child.signalCode === null) {
      child.stdin.end();
      const timer = setTimeout(() => child?.kill("SIGKILL"), 30_000);
      await exited;
      clearTimeout(timer);
    }
    await database?.cleanup();
    await unsealAndRemove(store);
    await unsealAndRemove(root);
  };
  try {
    // Google's credits are off, as the operator's Set credits off action leaves them.
    await mkdir(join(store, "antigravity-cli"), { recursive: true, mode: 0o700 });
    await mkdir(join(store, "config"), { recursive: true, mode: 0o700 });
    await writeFile(join(store, "antigravity-cli", "settings.json"), '{"useG1Credits":false}', { mode: 0o600 });
    await writeFile(join(store, "config", "config.json"), '{"userSettings":{"useAiCredits":false}}', { mode: 0o600 });
    // A signed-in account's token file, where agy keeps its token without a keyring, holding a secret only this
    // run knows. Nothing the stack stores or prints may carry its name or its contents.
    const credentialMarker = `PCSECRET${randomBytes(12).toString("hex")}`;
    await writeFile(join(store, "antigravity-cli", AGY_CREDENTIAL_FILE), JSON.stringify({ refresh_token: credentialMarker }), { mode: 0o600 });
    const bin = join(root, "bin");
    await mkdir(bin, { mode: 0o700 });
    // The stack's own HOME, so that git, Node and the server read nothing under the account's home. The Runner
    // still finds the account home by the OS account, and gives it to agy itself.
    const stackHome = join(root, "stack-home");
    await mkdir(stackHome, { mode: 0o700 });
    const agyPath = join(bin, options.executableName ?? "agy");
    await writeFile(agyPath, standInAgy(process.execPath, Boolean(options.comments)), { mode: 0o500 });
    const { node, launchArtifacts } = await prepareLaunchArtifacts(root);

    database = await startEmbeddedPostgresTestDatabase("agy-operator-run-");
    const operatorKey = randomBytes(32);
    const input: AgyOperatorRunWorkerInput = { root, osUser: username, home, agyPath, connectionString: database.connectionString,
      operatorKey: operatorKey.toString("hex"), instructions: options.instructions, comments: options.comments, change: options.change };
    const started = spawn(node, ["--import", createRequire(import.meta.url).resolve("tsx"),
      resolve(import.meta.dirname, "agy-operator-run.fork.test-worker.ts")],
    { cwd: resolve(import.meta.dirname, "../../.."), env: { ...stackEnvironment(), HOME: stackHome, PAPERCLIP_AGY_OPERATOR_RUN: JSON.stringify(input) },
      stdio: ["pipe", "pipe", "pipe"] });
    child = started;
    let stdout = "", stderr = "";
    started.stdout.setEncoding("utf8").on("data", (chunk: string) => { stdout += chunk; });
    started.stderr.setEncoding("utf8").on("data", (chunk: string) => { stderr += chunk; });
    exited = new Promise<number | null>(resolveExit => started.once("exit", code => resolveExit(code)));
    const result = await new Promise<Record<string, unknown>>((resolveStart, rejectStart) => {
      // Raw output is under test for leaks. Even early failures must not print it.
      const outputCounts = () => `stdout_bytes=${Buffer.byteLength(stdout)} stderr_bytes=${Buffer.byteLength(stderr)}`;
      const timer = setTimeout(() => rejectStart(new Error(`The agy operator run did not finish; ${outputCounts()}`)), options.timeoutMs ?? 240_000);
      const check = () => {
        const line = stdout.split("\n").find(entry => entry.startsWith("AGY_OPERATOR_RUN {") && entry.endsWith("}"));
        if (line) { clearTimeout(timer); resolveStart(JSON.parse(line.slice("AGY_OPERATOR_RUN ".length)) as Record<string, unknown>); }
      };
      started.stdout.on("data", check);
      void exited.then(code => { clearTimeout(timer); rejectStart(new Error(`The agy operator run worker exited (${code}); ${outputCounts()}`)); });
    });
    const baseUrl = result.baseUrl as string;
    return {
      baseUrl, companyId: result.companyId as string, agentId: result.agentId as string, runId: result.runId as string,
      status: result.status as string, errorCode: result.errorCode as string | null, runs: result.runs as AgyOperatorRun["runs"], home, root, agyPath, launchArtifacts,
      credentialFile: AGY_CREDENTIAL_FILE, credentialMarker,
      stderr: () => stderr,
      stdout: () => stdout,
      async get(path: string) {
        const response = await fetch(`${baseUrl}${path}`, { headers: { [LOCAL_OPERATOR_HEADER]: localOperatorBrowserToken(operatorKey) } });
        const text = await response.text();
        let body: unknown = null;
        try { body = JSON.parse(text); } catch { body = null; }
        return { status: response.status, body };
      },
      close,
    };
  } catch (error) {
    await close();
    throw error;
  }
}
