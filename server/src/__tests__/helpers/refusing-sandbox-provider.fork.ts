// Fork: a stand-in sandbox provider at the plug-in worker's RPC edge. Everything on this side of that edge is the
// product: queue, leases, workspace, executor, Runner, controller journal and saves. The boxes are real too: each has
// its own network namespace, files and runnerd. The provider can refuse one named file transfer, as it does with 429.
import { execFileSync, fork, spawn, spawnSync, type ChildProcess } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { existsSync, readdirSync, readFileSync, readlinkSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { chmod, cp, mkdir, readFile, readdir, rename, rm, stat, writeFile } from "node:fs/promises";
import type { IncomingMessage, ServerResponse } from "node:http";
import https from "node:https";
import { createConnection, type Socket } from "node:net";
import { dirname, join } from "node:path";
import { createServer, getCACertificates, setDefaultCACertificates } from "node:tls";
import { and, asc, desc, eq } from "drizzle-orm";
import { afterAll, beforeAll, expect, onTestFinished, TestRunner, vi } from "vitest";
import { PAPERCLIP_RUNNER_INGRESS_PORT } from "@paperclipai/adapter-utils";
import { environmentSyncErrorData, JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { agents, authUsers, companies, companyMemberships, completionContracts, createDb, environments, heartbeatRuns,
  issueComments, issueRecoveryActions, issues, plugins, principalPermissionGrants, type Db } from "@paperclipai/db";
import { canonicalProviderPackJson } from "../../services/native-runtime/remote-provider-pack-verification.js";
import { closeWarmNativeSessionsForEnvironment, sha256DirectoryTree } from "../../services/native-runtime/native-session-executor.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { registerAssignedMcpGateway } from "../../services/native-runtime/assigned-mcp-tools.js";
import { createToolGatewayService } from "../../services/tool-gateway.js";
import type { PluginWorkerManager } from "../../services/plugin-worker-manager.js";
import { defaultCapabilityRunnerdBinary, PROVIDER_PACK_COMPATIBILITY } from "../../vendor/paperclip-runner/index.js";
import { resolveManagedInstructionsRoot } from "../../services/agent-instructions.js";
import { instanceSettingsService } from "../../services/instance-settings.js";
import { createMaintenanceS3Boundary } from "./maintenance/s3-boundary.js";
import { boxCommandServer, runBoxCommand } from "./box-commands.fork.js";
import { crossProcessServer } from "./cross-process-server.fork.js";
import { fakeCodexAppServer, type nativeRestartFixture } from "./native-restart.js";

const sha = (value: string) => `sha256:${createHash("sha256").update(value).digest("hex")}`;
const DRIVER = "dist/cli/pi-rpc-command.sh";
export const PROVIDER = "boat";

/** Where every box keeps its files, as seen from inside it: the same path in each box, as a provider's boxes have. */
const HOME = "/box";
/** A service that a box has of its own. It does nothing, and it stays. */
export const SERVICE = "sleep 86400";
const childrenOf = (pid: number) => readFileSync(`/proc/${pid}/task/${pid}/children`, "utf8").trim().split(" ").filter(Boolean).map(Number);
/** The mounts of a box: the host's own files, its own directory at HOME, and a network of its own; if asked, its own processes too. */
function boxArguments(files?: string, ownProcesses = false): string[] {
  const args = ["--unshare-user", "--uid", "0", "--gid", "0", "--unshare-net", ...(ownProcesses ? ["--unshare-pid"] : [])];
  for (const entry of readdirSync("/", { withFileTypes: true })) {
    const source = join("/", entry.name);
    if (entry.isSymbolicLink()) args.push("--symlink", readlinkSync(source), source);
    else if (ownProcesses && entry.name === "proc") args.push("--proc", source);
    else if (entry.isDirectory()) args.push("--dev-bind-try", source, source);
  }
  if (files) args.push("--dir", HOME, "--bind", files, HOME);
  return [...args, "--remount-ro", "/"];
}
export const boxSupported = process.platform === "linux" && existsSync(defaultCapabilityRunnerdBinary())
  && spawnSync("bwrap", [...boxArguments(), "true"]).status === 0;

/** A sealed Pi pack. Only the model behind its driver is a stand-in: it keeps its conversation in the Runner's own
 * state directory, so an old conversation opens in a new box only when its files came along. */
async function sealPack(root: string, shared: string, previous?: string) {
  const artifact = async (path: string, text: string) => {
    await mkdir(dirname(join(root, path)), { recursive: true });
    await writeFile(join(root, path), text, { mode: 0o755 });
    return { path, sha256: sha(text) };
  };
  const nodeCommand = await artifact("node_modules/node/bin/node", `#!/bin/sh\nexec '${process.execPath}' "$@"\n`);
  // The same model behind a Codex program, which the server copies into the box on its own.
  await artifact("codex", `#!/bin/sh\n[ "$1" = --version ] && { echo "codex-cli 0.1.0"; exit 0; }\n`
    + `exec '${process.execPath}' '${join(root, "dist/cli/pi-app-server-proxy.cjs")}'\n`);
  const productionLock = await artifact("pnpm-lock.yaml", "lockfileVersion: '9.0'\n");
  await artifact(DRIVER, `#!/bin/sh\nexec '${process.execPath}' "$(dirname "$0")/pi-app-server-proxy.cjs" "$0"\n`);
  const piProxy = await artifact("dist/cli/pi-app-server-proxy.cjs", `
${previous ? "// Successor driver.\n" : ""}const { spawn } = require("node:child_process");
const { createHash, randomUUID } = require("node:crypto");
const { appendFileSync, existsSync, mkdirSync, readFileSync, renameSync, writeFileSync } = require("node:fs");
const { join } = require("node:path");
const { createInterface } = require("node:readline");
const shared = ${JSON.stringify(shared)};
const log = entry => appendFileSync(shared + "/model.jsonl", JSON.stringify(entry) + "\\n");
const home = process.env.PAPERCLIP_PI_RUNTIME_DIR ? process.env.PAPERCLIP_PI_RUNTIME_DIR + "/pi-sessions/model" : process.env.CODEX_HOME + "/sessions/model", transcript = home + "/session.jsonl";
mkdirSync(home, { recursive: true, mode: 0o700 });
const lines = () => existsSync(transcript) ? readFileSync(transcript, "utf8").trim().split("\\n").map(line => JSON.parse(line)) : [];
const write = entry => appendFileSync(transcript, JSON.stringify(entry) + "\\n");
// Pi's own contract: a new process names the turn its predecessor left open as failed, lost on restore.
let lost = null, unsaid = null, stopped = false, once = false;
if (existsSync(home + "/provider.json")) {
  const saved = JSON.parse(readFileSync(home + "/provider.json", "utf8"));
  lost = saved.activeTurnId;
  if (lost) writeFileSync(home + "/provider.json", JSON.stringify({ ...saved, activeTurnId: null }));
}
// The next provider process holds its turn open until it is interrupted: the file holds the fake's further options. It ends as Pi's does,
// as completed with a short last reply. A turn that was cut off with its process is over: only the transcript lives on.
const holdFile = shared + "/hold-turn-of-next-provider", holds = existsSync(holdFile) ? JSON.parse(readFileSync(holdFile, "utf8")) : null;
if (holds) renameSync(holdFile, shared + "/holds-turn");
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ["--state-file", home + "/provider.json", "--durable-turn-ids",
  ...(holds ? ["--hold-turn", ...holds] : ["--terminal-result-file", shared + "/result.json"])], { stdio: ["pipe", "pipe", "inherit"] });
// The stand-in server knows one name for its conversation. The model's own name is in the transcript.
let thread = lines()[0]?.id, stoppable, cwd = process.cwd(), endless = false, turn, stopping, limited = false, tools = [];
let report;
const steered = [];
/** Frames that wait for as long as their file lies there. */
const waiting = [];
const unless = (name, go) => existsSync(shared + "/" + name) ? void waiting.push({ name, go }) : go();
/** A call the model makes in its running turn, when a file names one. */
let calls = 0, turnId;
setInterval(() => {
  if (!turnId || !existsSync(shared + "/call.json")) return;
  renameSync(shared + "/call.json", shared + "/called.json");
  const call = JSON.parse(readFileSync(shared + "/called.json", "utf8")), id = "model-call-" + ++calls;
  log({ event: "call", thread, text: call.tool });
  process.stdout.write(JSON.stringify({ id, method: "item/tool/call", params: { threadId: thread, turnId, callId: id, ...call } }) + "\\n");
}, 25).unref();
setInterval(() => { for (const entry of waiting.splice(0)) unless(entry.name, entry.go); }, 25).unref();
createInterface({ input: child.stdout }).on("line", line => {
  const frame = JSON.parse(line);
  if (frame.method === "turn/started") turnId = frame.params.turn.id;
  if (frame.method === "item/tool/call" || waiting.some(entry => entry.name === "hold-answer")) return unless("hold-answer", () => told(line));
  told(line);
});
function told(line) {
  const frame = JSON.parse(line);
  if (frame.method === "turn/started") turn = frame.params.turn.id;
  if (frame.method === "turn/started" && existsSync(shared + "/limit-next-turn")) {
    renameSync(shared + "/limit-next-turn", shared + "/limited");
    limited = true;
  }
  if (existsSync(shared + "/never-end") && ["item/tool/call", "turn/completed"].includes(frame.method)) {
    appendFileSync(shared + "/ends-held", frame.method + "\\n");
    return;
  }
  // An endless turn has begun and written its files, and never says that it ended.
  if (stopping && frame.method === "turn/completed") {
    // As our Pi driver: a person's Stop completes the turn, any other interrupt breaks it off.
    const byPerson = stopping === "person_stop", stoppedTurn = frame.params.turn.id;
    frame.params.turn.status = byPerson ? "completed" : "interrupted";
    // With a word of its own.
    if (byPerson) process.stdout.write(JSON.stringify({ method: "item/completed", params: { threadId: thread, turnId: stoppedTurn, item: {
      id: stoppedTurn + ":stopped", type: "agentMessage", status: "completed", phase: "final_answer", text: "Stopped." } } }) + "\\n");
    endless = false; stopping = undefined;
    process.stdout.write(JSON.stringify(frame).replaceAll("codex-thread-1", thread) + "\\n");
    return;
  }
  if (stopping && frame.method && !endless) return;
  if (endless && frame.method && frame.method !== "turn/started") {
    if (frame.method === "turn/completed") unsaid = frame;
    return;
  }
  say(frame);
}
// A person's Stop ends the one endless turn (endlessNextTurn). Pi answers 'Stopped.' and completes it.
const say = frame => {
  if (stopped && frame.method === "turn/completed") frame.params.turn.status = "completed";
  if (lost && frame.result?.thread?.turns) frame.result.thread.turns = [{ id: lost, status: "failed",
    error: { code: "provider_turn_lost_on_restore", recoverable: true, message: "The turn was lost when Pi started again." } }];
  // At the limit the driver refuses every further call, the report too: the turn ends with its words alone.
  if (limited && frame.method === "item/tool/call") {
    child.stdin.write(JSON.stringify({ id: frame.id, result: { success: true, contentItems: [] } }) + "\\n");
    return;
  }
  if (limited && frame.params?.item?.type === "agentMessage") frame.params.item.phase = "final_answer";
  // Pi answers in words and never calls the finish tool.
  if (existsSync(shared + "/words-only")) {
    if (frame.method === "item/tool/call") return void child.stdin.write(JSON.stringify({ id: frame.id, result: { success: true, contentItems: [] } }) + "\\n");
    if (frame.params?.item?.type === "agentMessage") frame.params.item.phase = "final_answer";
  }
  if (limited && frame.method === "turn/completed") limited = false;
  if (frame.method === "item/tool/call") {
    frame.params.arguments = JSON.parse(readFileSync(shared + "/result.json", "utf8"));
    if (frame.params.arguments.reportedWorkDisposition === "blocked") frame.params.tool = "paperclip_block";
    report = frame;
  }
  if (cut && cutShort(frame)) return;
  if (holds && frame.method === "item/completed" && frame.params.item.type === "agentMessage") frame.params.item.phase = "final_answer";
  if (holds && frame.method === "turn/completed") frame.params.turn.status = "completed";
  if (frame.method === "turn/completed" && frame.params?.turn?.status !== "interrupted") {
    if (existsSync(shared + "/closing")) process.stdout.write(JSON.stringify({ method: "item/completed", params: { threadId: thread, turnId: frame.params.turn.id,
      item: { id: "closing-" + randomUUID(), type: "agentMessage", phase: "final_answer", status: "completed", text: readFileSync(shared + "/closing", "utf8") } } }) + "\\n");
    write({ type: "message", message: { role: "assistant", content: stopped ? "Stopped." : "Checked." } });
    stopped = false;
    // With a history store Pi leaves beside the conversation where it is sealed.
    if (existsSync(shared + "/stamps")) {
      const own = process.env.PAPERCLIP_PI_RUNTIME_DIR + "/pi-sessions/" + createHash("sha256").update(process.env.PAPERCLIP_NORMALIZED_SESSION_ID).digest("hex");
      mkdirSync(own, { recursive: true, mode: 0o700 });
      writeFileSync(own + "/pi-history-settle.json", JSON.stringify({ v: 1, runId: process.env.PAPERCLIP_RUN_ID, receiptVersionId: "v-" + process.env.PAPERCLIP_RUN_ID,
        sessionId: thread, end: 1, throughSha256: "0".repeat(64), leafId: "leaf" }));
    }
    appendFileSync(shared + "/answers", "answer\\n");
  }
  process.stdout.write(JSON.stringify(frame).replaceAll("codex-thread-1", thread) + "\\n");
  if (frame.method === "turn/started" && existsSync(shared + "/finals")) {
    const finals = JSON.parse(readFileSync(shared + "/finals", "utf8"));
    renameSync(shared + "/finals", shared + "/finals-said");
    finals.forEach((text, n) => { for (const [method, now] of [["item/started", ""], ["item/completed", text]])
      process.stdout.write(JSON.stringify({ method, params: { threadId: thread, turnId: frame.params.turn.id, item: { id: "final-" + n, type: "agentMessage", phase: "final_answer", text: now } } }) + "\\n"); });
  }
  if (frame.method === "turn/started" && existsSync(shared + "/think")) {
    const thought = readFileSync(shared + "/think", "utf8"), item = { id: "thought", type: "reasoning", summary: [], content: [] };
    renameSync(shared + "/think", shared + "/thought");
    write({ type: "message", message: { role: "assistant", content: thought } });
    for (const [method, now] of [["item/started", item], ["item/completed", { ...item, summary: [thought] }]])
      process.stdout.write(JSON.stringify({ method, params: { threadId: thread, turnId: frame.params.turn.id, item: now } }) + "\\n");
  }
  if (limited && frame.method === "turn/started") process.stdout.write(JSON.stringify({ method: "warning", params: { threadId: thread, turnId: turn, code: "pi_tool_call_limit_reached",
      message: "Paperclip tool-call limit for one run reached (450)." } }) + "\\n");
};
createInterface({ input: process.stdin }).on("line", line => {
  if (!["thread/start", "thread/resume"].includes(JSON.parse(line).method) || !existsSync(shared + "/pause-next-opening")) return receive(line);
  renameSync(shared + "/pause-next-opening", shared + "/opening-paused");
  unless("opening-paused", () => receive(line));
});
function receive(line) {
  const { id, method, params, ...answer } = JSON.parse(line);
  if (String(id).startsWith("model-call-")) return log({ event: "answer", thread, text: JSON.stringify(answer) });
  if (!method && report && id === report.id + "-again") line = line.replace(JSON.stringify(id), JSON.stringify(report.id));
  // The answer to the model's report. A model that is told to mend its folder does so and reports again in the same turn.
  if (!method && id === report?.id && line.includes("the save would refuse it as it is now")) {
    log({ event: "refused", thread, text: line });
    renameSync("not\\\\portable.txt", "portable.txt");
    const again = { ...report, id: id + "-again", params: { ...report.params, callId: report.params.callId + "-again" } };
    process.stdout.write(JSON.stringify(again).replaceAll("codex-thread-1", thread) + "\\n");
    return;
  }
  if (method === "thread/start" || method === "thread/resume") cwd = params.cwd ?? cwd;
  if (method === "turn/start") stopping = undefined;
  if (method === "thread/start" || method === "thread/resume") tools = (params.dynamicTools ?? []).map(tool => tool.name);
  if (method === "thread/start") {
    thread = "talk-" + randomUUID();
    write({ type: "session", version: 3, id: thread });
    log({ event: "start", thread });
    if (existsSync(shared + "/hold-next-start")) {
      renameSync(shared + "/hold-next-start", shared + "/held");
      return;
    }
  }
  // Silent from its first word on: nobody asks this process to open anything.
  if (method === "initialize" && existsSync(shared + "/hold-next-initialize")) {
    renameSync(shared + "/hold-next-initialize", shared + "/held");
    return;
  }
  if (method === "thread/resume") {
    log({ event: "resume", thread: params.threadId });
    if (existsSync(shared + "/crash-next-resume")) {
      renameSync(shared + "/crash-next-resume", shared + "/resume-crashed");
      process.exit(1);
    }
    if (existsSync(shared + "/hold-next-resume")) {
      renameSync(shared + "/hold-next-resume", shared + "/held");
      return;
    }
    const refused = existsSync(shared + "/refuse-next-resume");
    if (refused) renameSync(shared + "/refuse-next-resume", shared + "/resume-refused");
    if (refused || params.threadId !== thread) {
      const message = "pi_startup_refused: Pi requires a settled, complete owned session identity";
      process.stdout.write(JSON.stringify({ id, error: { code: -32000, message, data: { providerFailure: { schema: "paperclip.provider-failure.v1",
        provider: "pi_rpc", phase: "startup", category: "unknown", retryability: "unknown", message } } } }) + "\\n");
      return;
    }
  }
  // The model server behind this stand-in hears the Stop too: when the conversation is opened again, no turn of it runs.
  if (method === "turn/interrupt" && endless && existsSync(shared + "/answers-stop")) stopping = params.reason ?? "cancel";
  if (method === "turn/start") {
    const text = JSON.stringify(params.input), before = lines().filter(entry => entry.message?.role === "user").length;
    write({ type: "message", message: { role: "user", content: text } });
    lost = null;
    // "next-turn-endless" is for one turn, "endless" for all from now on.
    const nextEndless = existsSync(shared + "/next-turn-endless");
    endless = nextEndless || existsSync(shared + "/endless");
    once = nextEndless; unsaid = null;
    if (nextEndless) {
      renameSync(shared + "/next-turn-endless", shared + "/turn-endless");
      write({ type: "message", message: { role: "assistant", content: "Halfway through." } });
    }
    if (existsSync(shared + "/works")) {
      appendFileSync(join(cwd, "ledger.txt"), (endless ? "unchecked " : "turn ") + (before + 1) + "\\n");
      if (endless) appendFileSync(join(cwd, "unchecked.txt"), "written by the turn that was cut\\n");
    }
    log({ event: "turn", thread, text, before, tools, ...(endless ? { endless } : {}) });
    if (existsSync(shared + "/refuse-next-turn")) {
      // The model's provider declines the request: its typed answer ends the turn, at once or after some work.
      const worked = readFileSync(shared + "/refuse-next-turn", "utf8") === "after work", turn = { id: "refused-" + randomUUID() };
      renameSync(shared + "/refuse-next-turn", shared + "/turn-refused");
      const send = frame => process.stdout.write(JSON.stringify(frame) + "\\n"), message = "Provider declined this request.", code = "provider_policy_refusal";
      send({ id, result: { turn } });
      send({ method: "turn/started", params: { threadId: thread, turn } });
      if (worked) {
        const item = { id: "words-" + turn.id, type: "agentMessage", text: "" };
        send({ method: "item/started", params: { threadId: thread, turnId: turn.id, item } });
        send({ method: "item/agentMessage/delta", params: { threadId: thread, turnId: turn.id, itemId: item.id, delta: "I looked at the first page." } });
        send({ method: "item/completed", params: { threadId: thread, turnId: turn.id, item: { ...item, text: "I looked at the first page." } } });
      }
      send({ method: "turn/completed", params: { threadId: thread, turn: { ...turn, status: "failed", error: { code, message, providerFailure: {
        schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "turn", category: "invalid_request", providerCode: code,
        retryability: "requires_action", message } } } } });
      return;
    }
    if (existsSync(shared + "/write-month")) {
      renameSync(shared + "/write-month", shared + "/month-written");
      if (!process.cwd().startsWith("/box/")) throw new Error("not in a disposable box");
      appendFileSync("month.txt", "March");
    }
    if (existsSync(shared + "/unportable")) {
      renameSync(shared + "/unportable", shared + "/unportable-written");
      if (!process.cwd().startsWith("/box/")) throw new Error("not in a disposable box");
      appendFileSync("not\\\\portable.txt", "March");
    }
    if (existsSync(shared + "/cut-next-turn")) {
      renameSync(shared + "/cut-next-turn", shared + "/turn-cut");
      cut = true;
    }
    if (existsSync(shared + "/hold-next-answer")) {
      renameSync(shared + "/hold-next-answer", shared + "/answer-held");
      stoppable = "turn-" + randomUUID();
      const turn = { id: stoppable, status: "inProgress", items: [] };
      for (const frame of [{ id, result: { turn } }, { method: "turn/started", params: { threadId: thread, turn } }]) process.stdout.write(JSON.stringify(frame) + "\\n");
      return;
    }
    if (existsSync(shared + "/hold-next-turn")) {
      renameSync(shared + "/hold-next-turn", shared + "/turn-held");
      const release = () => {
        if (!existsSync(shared + "/release-turn")) return;
        watcher.close();
        renameSync(shared + "/release-turn", shared + "/released");
        child.stdin.write((thread ? line.replaceAll(thread, "codex-thread-1") : line) + "\\n");
      };
      const watcher = require("node:fs").watch(shared, release);
      release();
      return;
    }
  }
  if (method === "turn/interrupt" && stoppable) {
    // Pi says of a stopped turn that it has completed.
    for (const frame of [{ id, result: {} }, { method: "turn/completed", params: { threadId: thread, turn: { id: stoppable, status: "completed", items: [] } } }])
      process.stdout.write(JSON.stringify(frame) + "\\n");
    stoppable = undefined;
    return;
  }
  const wasEndless = endless;
  if (method === "turn/interrupt" && endless && once && !existsSync(shared + "/answers-stop")) {
    endless = false;
    stopped = true;
    if (unsaid) {
      process.stdout.write(JSON.stringify({ id, result: {} }) + "\\n");
      say(unsaid);
      return;
    }
  }
  // Any other turn ends at the Stop too. Pi hands back what it has not read when a person stops the turn.
  if (method === "turn/interrupt" && !wasEndless) stopping = params.reason ?? "cancel";
  if (method === "turn/interrupt" && steered.length && existsSync(shared + "/return-steers")) process.stdout.write(JSON.stringify({ method: "warning",
    params: { threadId: thread, turnId, code: "pi_stop_returned_input", message: "Returned.", returned: steered.splice(0).map(commentId => ({ commentId })) } }) + "\\n");
  if (method === "turn/steer") {
    log({ event: "steer", thread, text: JSON.stringify(params.input) });
    steered.push(params.correlationId);
    // The model has the words. Its answer to them reaches the server when the file is gone.
    return unless("hold-steer", () => process.stdout.write(JSON.stringify({ id, ...(existsSync(shared + "/refuse-steer")
      ? { error: { code: -32000, message: readFileSync(shared + "/refuse-steer", "utf8") } } : { result: { turnId: params.expectedTurnId } }) }) + "\\n"));
  }
  child.stdin.write((thread ? line.replaceAll(thread, "codex-thread-1") : line) + "\\n");
}
// The provider ends a turn by itself, before its answer. Nobody asked it to stop.
let cut = false;
const cutShort = frame => {
  if (frame.method === "item/tool/call") child.stdin.write(JSON.stringify({ id: frame.id, result: { success: false, contentItems: [] } }) + "\\n");
  else if (frame.method === "turn/completed") {
    cut = false;
    frame.params.turn.status = readFileSync(shared + "/turn-cut", "utf8") || "interrupted";
    process.stdout.write(JSON.stringify(frame).replaceAll("codex-thread-1", thread) + "\\n");
  } else return false;
  return true;
};
process.stdin.on("end", () => child.stdin.end());
child.on("exit", code => process.exit(code ?? 0));
`);
  const piExecutable = await artifact("pi-runtime/cli.js", "// Pi\n");
  await artifact("pi-resources/addon.js", "// resources\n");
  const tree = (path: string) => ({ path, sha256: sha256DirectoryTree(join(root, path)) });
  const prior = previous && JSON.parse(await readFile(join(previous, "provider-pack.json"), "utf8"));
  const payload = { compatibility: { pi_rpc: PROVIDER_PACK_COMPATIBILITY.pi_rpc }, pins: { nodeMinimum: "24.11.0" },
    ...(prior ? { predecessors: [{ digest: prior.digest, piRuntimeSha256: prior.payload.pi_rpc.runtime.sha256 }] } : {}),
    runnerSourceRevision: "a".repeat(40), target: { platform: process.platform, architecture: process.arch },
    pi_rpc: { version: "fixture", runtime: tree("pi-runtime"), resources: tree("pi-resources") },
    artifacts: { nodeCommand, productionLock, piProxy, piExecutable }, distDigest: tree("dist").sha256 };
  const digest = sha(canonicalProviderPackJson(payload));
  await writeFile(join(root, "provider-pack.json"), JSON.stringify({ schema: "paperclip-runner/remote-provider-pack/v1", payload, digest }));
  if (previous) {
    await mkdir(`${root}.archives`);
    const path = `${root}.archives/overlay.tar.zst`;
    execFileSync("tar", ["--zstd", "-cf", path, "-C", root, "."]);
    const bytes = await readFile(path);
    await writeFile(`${root}.archive.json`, JSON.stringify({ schema: "paperclip-runner/provider-pack-archive/v2",
      encoding: "tar+zstd", providerPackDigest: digest, files: [],
      overlay: { bytes: bytes.length, sha256: createHash("sha256").update(bytes).digest("hex") } }));
  }
  return root;
}

/** Everything that runs on the network of this box: a stop leaves nothing alive, and keeps the files. With a name, only that. */
function killAll(pid: number, named?: string) {
  const network = (id: string | number) => { try { return readlinkSync(`/proc/${id}/ns/net`); } catch { return null; } };
  const own = network(pid);
  if (!own || own === network(process.pid)) return;
  const first = Number(/PPid:\s*(\d+)/.exec(readFileSync(`/proc/${pid}/status`, "utf8"))![1]);
  for (const id of readdirSync("/proc")) if (/^\d+$/.test(id) && Number(id) !== pid && Number(id) !== first && network(id) === own) {
    if (named && !(() => { try { return readFileSync(`/proc/${id}/cmdline`, "utf8").includes(named); } catch { return false; } })()) continue;
    try { process.kill(Number(id), "SIGKILL"); } catch { /* already gone */ }
  }
}

/** The Runners alive on the network of this box, as the host knows them. The save of a folder starts the same program for a moment, as
 * `reap-lineage`, to end what a Runner left behind. That one is no Runner. Nor is a program that a Runner starts: it carries the Runner's
 * command line for a moment, so a Runner's own child is none. */
function runnersOf(pid: number): number[] {
  const parent = (id: number) => { try { return Number(/PPid:\s*(\d+)/.exec(readFileSync(`/proc/${id}/status`, "utf8"))![1]); } catch { return 0; } };
  const network = (id: string | number) => { try { return readlinkSync(`/proc/${id}/ns/net`); } catch { return null; } };
  const own = network(pid);
  const found = !own || own === network(process.pid) ? [] : readdirSync("/proc").filter(id => /^\d+$/.test(id) && network(id) === own
    && (() => { try { const [program, work] = readFileSync(`/proc/${id}/cmdline`, "utf8").split("\0");
      return program!.endsWith("paperclip-runnerd") && work !== "reap-lineage"; } catch { return false; } })()).map(Number);
  return found.filter(id => !found.includes(parent(id)));
}

async function startBox(root: string, tls: { key: Buffer; cert: Buffer }, answers: () => boolean | number | "gone", cutOff: () => boolean, bootsAnew: () => boolean, ownProcesses = false, ownServices: boolean | "hidden" = false) {
  const files = join(root, "files"), bootId = join(root, "boot-id"), kernelBootId = "/proc/sys/kernel/random/boot_id";
  await mkdir(files, { recursive: true });
  await writeFile(bootId, readFileSync(kernelBootId));
  const socket = join(root, "in.sock"), commands = join(root, "run.sock"), router = join(root, "router.cjs");
  await writeFile(router, `
const { createConnection, createServer } = require("node:net");
${ownServices === "hidden" ? `// A service of the box itself, older than any Runner there. It has the Runner's user and hides its environment (PR_SET_DUMPABLE 0), and it starts again with the box.
const service = () => require("node:child_process").spawn("perl", ["-e", "syscall(157, 4, 0, 0, 0, 0); sleep 86400"], { detached: true, stdio: "ignore" }).on("exit", service);
service();
` : ownServices ? `// Two services of the box itself. They run from its start as children of its first process, under the same user as a Runner.
require("node:child_process").spawnSync("sh", ["-c", "${SERVICE} & ${SERVICE} &"], { detached: true, stdio: "ignore" });
` : ""}createServer(outer => {
  const inner = createConnection({ host: "127.0.0.1", port: ${PAPERCLIP_RUNNER_INGRESS_PORT} });
  for (const end of [outer, inner]) end.on("error", () => { outer.destroy(); inner.destroy(); });
  outer.pipe(inner).pipe(outer);
}).listen(${JSON.stringify(socket)}, () => console.log(process.pid));
${boxCommandServer(commands)}
`);
  const init = spawn("bwrap", [...boxArguments(files, ownProcesses), "--ro-bind", bootId, kernelBootId, "--die-with-parent", "--", process.execPath, router], { stdio: ["ignore", "pipe", "inherit"] });
  const said = await new Promise<number>((resolve, reject) => {
    init.once("error", reject).once("exit", code => reject(new Error(`The box stopped (${code})`)));
    init.stdout.setEncoding("utf8").once("data", line => resolve(Number(line)));
  });
  // With processes of its own the box knows itself under another number than the host does.
  const pid = ownProcesses ? childrenOf(childrenOf(init.pid!)[0]!)[0]! : said;
  const sockets = new Set<Socket>();
  const server = createServer(tls, outer => {
    const answer = answers();
    if (answer === "gone") { outer.destroy(); return; }
    if (typeof answer === "number") {
      // The provider's edge turns the dial away itself and asks for a wait longer than a start has.
      outer.on("error", () => outer.destroy()).once("data", () => outer.end(`HTTP/1.1 ${answer} Refused\r\nRetry-After: 180\r\nContent-Length: 0\r\nConnection: close\r\n\r\n`));
      return;
    }
    if (!answer) {
      // The connection stands and nothing behind it speaks, as while the Runner still waits for its files.
      sockets.add(outer.on("error", () => outer.destroy()).on("close", () => sockets.delete(outer)).resume());
      return;
    }
    const inner = createConnection(socket);
    for (const end of [outer, inner]) {
      sockets.add(end);
      end.on("close", () => sockets.delete(end));
      end.on("error", () => { outer.destroy(); inner.destroy(); });
    }
    outer.pipe(inner).pipe(outer);
    // What the Runner says still arrives. Once cut off, nothing more reaches it.
    inner.on("data", () => { if (cutOff()) outer.unpipe(inner).resume(); });
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("No ingress port");
  /** The host's path of a file named as the box names it. */
  const outside = (path: string) => path === HOME || path.startsWith(`${HOME}/`) ? join(files, path.slice(HOME.length)) : path;
  return { pid, commands, outside, /** Every connection into the box breaks. */
    cut: () => { for (const end of sockets) end.destroy(); }, url: `wss://127.0.0.1:${address.port}`, halt: () => { killAll(pid); if (bootsAnew()) writeFileSync(bootId, `${randomUUID()}\n`); }, runners: () => runnersOf(pid).length,
    /** The Runner crashes: whatever it had started is left to itself. */
    crashRunner: () => { for (const id of runnersOf(pid)) process.kill(id, "SIGKILL"); }, async stop() {
    killAll(pid);
    for (const end of sockets) end.destroy();
    await new Promise<void>(resolve => server.close(() => resolve()));
    const stopped = new Promise(resolve => init.once("close", resolve));
    try { process.kill(pid, "SIGKILL"); } catch { /* already gone */ }
    await stopped;
  }, signalRunners: (signal: "SIGSTOP" | "SIGCONT") => signalRunners(pid, signal) };
}
type Box = Awaited<ReturnType<typeof startBox>>;
type Transfer = { providerLeaseId: string; direction: "in" | "out"; from: string; to: string; at: number; refused: boolean };

/** The Runners of this box stop answering, and live (SIGSTOP), or go on (SIGCONT). */
function signalRunners(pid: number, signal: "SIGSTOP" | "SIGCONT"): number {
  const network = (id: string | number) => { try { return readlinkSync(`/proc/${id}/ns/net`); } catch { return null; } };
  const own = network(pid);
  if (!own || own === network(process.pid)) return 0;
  const ids = readdirSync("/proc").filter(id => /^\d+$/.test(id) && network(id) === own
    && (() => { try { return readFileSync(`/proc/${id}/cmdline`, "utf8").split("\0")[0]!.endsWith("paperclip-runnerd"); } catch { return false; } })());
  for (const id of ids) process.kill(Number(id), signal);
  return ids.length;
}

/** Boat's own words, as its plug-in reports a transfer its storage answered with 429. It keeps no HTTP status. */
export const refusal = (direction: "in" | "out", retryAfterMs?: number) => new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR,
  ...(retryAfterMs !== undefined ? { data: environmentSyncErrorData({ status: 429, retryAfterMs }) } : {}),
  message: `Boat signed ${direction === "in" ? "upload" : "download"} failed: the transfer was refused` });

/** Saved files and conversations live in object storage, so a new box can open what an earlier one saved.
 * One store for the whole file: the product keeps its first run-log writer for the life of the process. */
export function objectStorage(fixture: ReturnType<typeof nativeRestartFixture>) {
  const storage = createMaintenanceS3Boundary();
  /** True: this request to the storage gets no answer of use. A number is the answer: 404 for a file that is gone. */
  // Called, it says what the storage was asked for.
  const control = Object.assign(() => storage.snapshot(), {} as { refuse?: (method: string, path: string) => boolean | number });
  const [answer] = storage.server.listeners("request") as ((req: IncomingMessage, res: ServerResponse) => void)[];
  storage.server.removeAllListeners("request").on("request", (req: IncomingMessage, res: ServerResponse) => {
    const refused = control.refuse?.(req.method!, req.url!);
    if (!refused) return answer!(req, res);
    res.statusCode = refused === true ? 503 : refused;
    res.end();
  });
  beforeAll(async () => {
    await new Promise<void>(resolve => storage.server.listen(0, "127.0.0.1", resolve));
    const address = storage.server.address();
    if (!address || typeof address === "string") throw new Error("No object storage port");
    for (const [name, value] of Object.entries({ DATABASE_URL: fixture.current.temporary.connectionString, PAPERCLIP_STORAGE_PROVIDER: "s3",
      PAPERCLIP_SECRETS_MASTER_KEY: randomBytes(32).toString("hex"), PAPERCLIP_STORAGE_S3_ENDPOINT: `http://127.0.0.1:${address.port}`,
      PAPERCLIP_STORAGE_S3_BUCKET: "maintenance-test", PAPERCLIP_STORAGE_S3_REGION: "us-east-1", PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE: "true",
      AWS_ACCESS_KEY_ID: "fixture", AWS_SECRET_ACCESS_KEY: "fixture" })) vi.stubEnv(name, value);
  });
  afterAll(async () => {
    vi.unstubAllEnvs();
    await new Promise<void>(resolve => { storage.server.close(() => resolve()); storage.server.closeAllConnections(); });
    expect(storage.snapshot().errors).toEqual([]);
  });
  return control;
}

export async function refusingSandboxTask(fixture: ReturnType<typeof nativeRestartFixture>, options: { agentFiles?: boolean; ownCompany?: boolean; codex?: boolean; awaitReview?: boolean;
  /** Install the case's own workers instead of starting a second coordinator on the same database. */
  startServer?: typeof crossProcessServer;
  /** Called when this server has prepared a start and is about to choose its runtime. */
  beforeNativeRuntimeSelection?: (runId: string) => Promise<void>;
  /** A box sees only its own processes, as a provider's boxes do. Without it, it sees the host's. */
  ownProcesses?: boolean;
  /** Such a box is a whole system: two services that belong to nobody's Runner are children of its first process. */
  ownServices?: boolean | /** One that hides its environment. */ "hidden" } = {}) {
  const { runtimeRoot, temporary } = fixture.current;
  const db = createDb(temporary.connectionString) as unknown as Db;
  // STOP verifies every lease in the company, but this provider only knows this case's boxes.
  const companyId = options.ownCompany ? randomUUID() : fixture.current.companyId;
  if (options.ownCompany) await db.insert(companies).values({ id: companyId, name: "Sandbox task",
    issuePrefix: `BOX${companyId.slice(0, 8).toUpperCase()}`, requireBoardApprovalForNewAgents: false });
  const agentId = randomUUID(), issueId = randomUUID(), owner = randomUUID(), pluginId = randomUUID(), environmentId = randomUUID();
  const root = join(runtimeRoot, issueId.slice(0, 8)), shared = join(root, "model");
  await mkdir(shared, { recursive: true });
  execFileSync("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", join(root, "k"), "-out", join(root, "c"),
    "-days", "1", "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1,DNS:localhost"], { stdio: "ignore" });
  const tls = { key: await readFile(join(root, "k")), cert: await readFile(join(root, "c")) };
  const authorities = getCACertificates("default"), agent = https.globalAgent;
  setDefaultCACertificates([...authorities, tls.cert.toString("utf8")]);
  const boxAgent = new https.Agent({ ca: [...authorities, tls.cert.toString("utf8")] });
  https.globalAgent = boxAgent;
  // A failed case can outlive its afterEach timeout. Restore process-wide
  // trust at the case boundary, not in a late close of an earlier sandbox.
  // Multiple tasks in one case unwind in reverse registration order.
  const restoreTls = () => {
    boxAgent.destroy();
    https.globalAgent = agent;
    setDefaultCACertificates(authorities);
  };
  // A beforeAll preparing a database template has no current test. Its
  // sandbox is closed explicitly before any of the cases begin.
  const suiteSetup = !TestRunner.getCurrentTest();
  if (!suiteSetup) onTestFinished(restoreTls);
  await instanceSettingsService(db).updateExperimental({ enableNativeRunner: true, enableIsolatedWorkspaces: true, remoteWorkspaceStorageEnabled: true });
  const pack = await sealPack(join(root, "pack"), shared);
  // A finished warm turn is saved while its box stays up, so the run before always has a current save.
  vi.stubEnv("PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT", "true");
  vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(root, "controller"));
  vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH", pack);
  vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_BINARY_PATH", defaultCapabilityRunnerdBinary());
  vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_CODEX_PATH", options.codex ? join(pack, "codex") : "");

  const boxes = new Map<string, Box>(), transfers: Transfer[] = [], launches: string[] = [];
  /** The boxes that run, and so cost money. A wake starts a box also when its answer is "expired". */
  const running = new Set<string>();
  const cleanup: Array<{ method: "environmentStopLease" | "environmentDestroyLease"; providerLeaseId: string }> = [];
  let made = 0;
  /** Decides each transfer. True refuses it. */
  const provider: { refuse: (transfer: Omit<Transfer, "at" | "refused">) => boolean | Promise<boolean>;
    /** After a transfer into the box that the provider will call done. */
    uploaded?: (transfer: Omit<Transfer, "at" | "refused">) => Promise<void>;
    /** After a file has come out of the box: its copy on the server. */
    handedOut?: (target: string) => Promise<void>;
    /** While true the provider answers no call and no box can be reached. */
    outage?: boolean;
    /** Whether a Runner in a box answers a new connection. A number: the provider's edge refuses it with that HTTP status. */
    answers: (providerLeaseId: string) => boolean | number;
    /** Asked at each word of a Runner. True: from then on nothing of the server reaches it. */
    cutOff?: () => boolean;
    /** A stopped box comes back with a new boot, as a real one does. */
    bootsAnew?: boolean;
    /** A destroy only stops the box and says so, as Boat's plug-in does. */
    destroyOnlyStops?: boolean;
    beforeArchive?: (live: string, archived: string, root: string) => Promise<void>;
    /** Stands around a command of the server: the sandbox runs it when `run` is called, once, late or never. */
    around?: (args: string[], run: () => ReturnType<typeof execute>) => ReturnType<typeof execute>;
    /** The sandbox's answer to a command, in place of the command's own. */
    answersCommand?: (args: string[]) => { exitCode: number; stdout?: string; stderr?: string; timedOut?: boolean } | undefined;
    /** Awaited before a box is stopped. Throws: the box can't be stopped. */
    beforeStop?: () => Promise<void>;
    /** What the model reports instead of plain done. */
    result?: Record<string, unknown>;
    /** True or an exit code: that is how the command ends. The server unpacks again only after tar's own code for a fault, 2. */
    refusePack?: (phase: "extract" | "reuse") => boolean | number;
    /** True: the provider gives no answer to this command, and it never ran. */
    loseCommand?: (args: string[]) => boolean;
    refuseAcquire?: boolean;
    /** True: the provider answers a destroy with an error, and the box runs on. */
    destroyRefused?: () => boolean;
    /** A release stops the box and says so, as the real provider does. */
    stopsAtRelease?: boolean;
    /** How long the box needs for a command, in milliseconds. A command whose limit is shorter is cut, as the provider cuts it. */
    needs?: (command: string, timeoutMs: number) => number | Promise<number>;
    retryAfterMs?: number;
    /** Holds an order before it reaches the box. */
    beforeOrder?: (order: { command: string; args?: string[] }) => Promise<void>;
    /** At dispatch, after any hold or refusal, including commands after an upload. */
    onBoxCommand?: (command: string, args: string[]) => void;
    reopenRecordedFolder?: boolean;
    /** Uploads replace the folder, as the add-on's do: what was in the target is gone. Without it they are laid over it. */
    uploadsReplaceFolder?: boolean;
    /** What a look at a box says. "unproven": it throws, as when the organization is another one. */
    inspect?: () => "active" | "stopped" | "destroyed" | "unknown" | "unproven" | undefined;
    /** When a box last started again by itself, by the provider's clock. Every process in it was gone then; its disk stayed. */
    lastReboot?: () => Date | undefined;
    /** Since when a box is up by its own account. Without this it is the machine of the test, up for longer than any turn. */
    upSince?: () => Date;
    /** What the provider says about its disk since then. */
    files?: () => "whole" | "loading" | "missing" | undefined;
    /** Any call, before it is answered. */
    before?: (method: string, providerLeaseId: string | undefined) => Promise<void>;
    /** Between a release and the word that the box has stopped: a real one takes up to a minute, or throws when it can't confirm it. */
    beforeStopped?: (providerLeaseId: string) => void | Promise<void>;
    /** The box it already has that the provider hands out when it is asked for a new one. */
    handsOut?: string;
    /** What the provider says of the sandbox's own disk when it hands the sandbox over again. */
    hydrated?: boolean;
    /** The provider fails to stop a sandbox. */
    refuseStop?: boolean;
    resume?: (providerLeaseId: string) => "expired" | "refused" | "unknown" | "mismatch" | "broken" | "timeout" | undefined;
    /** Asked before a box is made. True refuses it. */
    create?: () => boolean | Promise<boolean>;
    /** A provider without the stop call: it can only put a box away for its next use, or destroy it. */
    cannotStop?: boolean;
    /** A provider that can't be asked about a box. */
    cannotInspect?: boolean;
    /** A wake hands back all it was given with the lease, as one of the providers does. */
    handsBack?: boolean;
    /** Commands run as an ordinary user: a file that its owner closed can't be read. */
    ordinaryUser?: boolean;
    /** The model reports that its turn is over and what the task waits for: a message, or the check that is booked on it. */
    waits?: "a message" | "a check";
    /** The report also asks a person for a review. */
    asksReview?: boolean;
    /** A stop is over when this is. */
    stop?: () => Promise<void> } = { refuse: () => false, answers: () => true };
  const boxOf = (id: string) => {
    const box = boxes.get(id);
    if (!box) throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "boat_sandbox_not_found" });
    return box;
  };
  async function sync(providerLeaseId: string, direction: "in" | "out", operations: { operationId: string; files: { sourcePath: string; targetPath: string;
    kind: string; mode?: number; exclude?: string[] }[]; postUploadCommands?: { command: string; cwd?: string; timeoutMs?: number }[] }[]) {
    const box = boxOf(providerLeaseId);
    const done = [];
    for (const { operationId, files, postUploadCommands } of operations) {
      let bytesTransferred = 0;
      for (const file of files) {
        const transfer = { providerLeaseId, direction, from: file.sourcePath, to: file.targetPath };
        const refused = await provider.refuse(transfer);
        transfers.push({ ...transfer, at: Date.now(), refused });
        if (refused) throw refusal(direction, provider.retryAfterMs);
        const source = direction === "in" ? file.sourcePath : box.outside(file.sourcePath);
        const target = direction === "in" ? box.outside(file.targetPath) : file.targetPath;
        await mkdir(dirname(target), { recursive: true });
        if (direction === "in" && file.kind === "directory" && provider.uploadsReplaceFolder) await rm(target, { recursive: true, force: true });
        await cp(source, target, { recursive: file.kind === "directory", verbatimSymlinks: true,
          filter: path => !(file.exclude ?? []).some(name => path === join(source, name)) });
        if (file.mode) await chmod(target, file.mode);
        if (direction === "out") await provider.handedOut?.(target);
        if (file.kind === "file") bytesTransferred += (await stat(target)).size;
        if (direction === "in") await provider.uploaded?.(transfer);
      }
      for (const { command, cwd, timeoutMs } of postUploadCommands ?? []) {
        const { exitCode, stderr } = await execute(box, { command: "sh", args: ["-c", command], cwd, timeoutMs });
        if (exitCode !== 0) throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: `Boat command failed: ${stderr}` });
      }
      done.push({ operationId, filesTransferred: files.length, bytesTransferred });
    }
    return { operations: done };
  }
  async function execute(box: Box, { command, args = [], cwd, env, stdin, timeoutMs }: { command: string; args?: string[]; cwd?: string;
    env?: Record<string, string>; stdin?: string; timeoutMs?: number }): Promise<{ exitCode: number | null; signal: string | null;
    stdout: string; stderr: string; timedOut: boolean }> {
    if (provider.loseCommand?.(args)) throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Boat command got no answer" });
    const phase = args[1]?.includes("tar --zstd --ignore-zeros") && args[1].includes("/selected.tar.zst") ? "extract"
      : args[1]?.includes("const missing=[],anchors=") ? "reuse" : null;
    const refused = phase ? provider.refusePack?.(phase) : false;
    const needed = await provider.needs?.([command, ...args].join(" "), timeoutMs ?? 30_000) ?? 0;
    if (needed > (timeoutMs ?? 30_000)) return { exitCode: null, stderr: "", stdout: "", signal: null, timedOut: true };
    if (refused) return { exitCode: refused === true ? 2 : refused, stderr: "pack unavailable", stdout: "", signal: null, timedOut: false };
    if (args[0] === "/proc/uptime" && provider.upSince) {
      return { exitCode: 0, stdout: `${((Date.now() - provider.upSince().getTime()) / 1000).toFixed(2)} 0.00\n`, stderr: "", signal: null, timedOut: false };
    }
    const answer = provider.answersCommand?.(args);
    if (answer) return { signal: null, stdout: "", stderr: "", timedOut: false, ...answer };
    // Every command that starts a Runner carries the Runner's id.
    if (args[2] === "paperclip-runner-launch") launches.push(args[5]!);
    if (args[2] === "paperclip-runner-authority-archive") {
      await provider.beforeArchive?.(box.outside(args[3]!), box.outside(args[5]!), root);
    }
    provider.onBoxCommand?.(command, args);
    // Use the router already inside this box. Forking nsenter from the
    // whole Vitest worker for every command dwarfs many commands themselves.
    return runBoxCommand(box.commands, {
      command: provider.ordinaryUser ? "setpriv" : command,
      args: provider.ordinaryUser ? ["--bounding-set=-dac_override,-dac_read_search", "--", command, ...args] : args,
      cwd: cwd ?? HOME, stdin, timeoutMs: timeoutMs ?? 30_000,
      env: { PATH: process.env.PATH, HOME, TAR_OPTIONS: "--no-same-owner", ...env },
    });
  }
  /** By default the model completes the task. It can also leave the decision to the board. */
  async function writeResult() {
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, task))
      .orderBy(desc(completionContracts.revision)).limit(1);
    if (!contract) return;
    const { criteria } = contract.contractJson as { criteria: { id: string }[] };
    // In one step: the model reads this file while the server goes on calling the box, and must never find it half written.
    const next = join(shared, `result-${randomUUID()}.json`), blocked = provider.result?.reportedWorkDisposition === "blocked";
    const { waits } = provider;
    await writeFile(next, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: waits ? "yielded" : options.awaitReview ? "needs_review" : "done",
      summary: "Checked.", completionClaim: { contractRevision: String(contract.revision), objectiveSatisfied: !blocked,
        criteria: criteria.map(c => ({ criterionId: c.id, status: blocked ? "not_satisfied" : "satisfied", evidenceRefs: [] })),
        remainingWork: blocked ? [{ description: "What comes after the wait.", blocksCompletion: true }] : [] },
      evidence: [], verification: [], artifacts: [], attentionRequests: provider.asksReview ? [{ kind: "review", summary: "Please look at May.", ownerClass: "human" }] : options.awaitReview
        ? [{ kind: "review", ownerClass: "human", summary: "Please review the monthly totals." }] : [],
      ...(waits ? { continuation: { kind: waits === "a check" ? "monitor" : "response_wake", idempotencyKey: `waits-${contract.id}`, summary: "Goes on later." } } : {}), ...provider.result }));
    await rename(next, join(shared, "result.json"));
  }
  const supportedMethods = ["environmentAcquireLease", "environmentResumeLease", "environmentReleaseLease", "environmentDestroyLease",
    "environmentStopLease", "environmentInspectLease", "environmentRealizeWorkspace", "environmentExecute", "environmentSyncIn",
    "environmentSyncOut", "environmentRunnerIngressEndpoint"];
  // A stopped box answers nothing until it is resumed. Some providers start it for any command; a caller must not count on that.
  const asleep = new Set<string>();
  const NEEDS_A_BOX_AWAKE = ["environmentExecute", "environmentSyncIn", "environmentSyncOut", "environmentRunnerIngressEndpoint"];
  const call = async (_plugin: string, method: string, params: any): Promise<unknown> => {
    const id = params.providerLeaseId ?? params.lease?.providerLeaseId;
    await provider.before?.(method, id);
    if (provider.outage) throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Boat could not be reached" });
    if (asleep.has(id) && NEEDS_A_BOX_AWAKE.includes(method))
      throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Boat request failed: the box is stopped" });
    await writeResult();
    if (method === "environmentAcquireLease") {
      if (provider.refuseAcquire) throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "No replacement box available" });
      if (provider.handsOut) {
        running.add(provider.handsOut);
        // Handed out again, a box is awake.
        asleep.delete(provider.handsOut);
        return { providerLeaseId: provider.handsOut, metadata: { remoteCwd: HOME } };
      }
      if (await provider.create?.()) throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "create refused" });
      const providerLeaseId = randomUUID();
      running.add(providerLeaseId);
      boxes.set(providerLeaseId, await startBox(join(root, `b${made++}`), tls, () => provider.outage ? "gone" as const : provider.answers(providerLeaseId), () => provider.cutOff?.() === true, () => provider.bootsAnew === true, options.ownProcesses, options.ownServices));
      return { providerLeaseId, metadata: { remoteCwd: HOME } };
    }
    if (method === "environmentResumeLease") {
      // As the add-on answers for a box that no longer exists: it doesn't throw.
      if (!boxes.has(id)) return { providerLeaseId: null, metadata: { expired: true } };
      const unavailable = provider.resume?.(id);
      if (unavailable !== "refused") running.add(id);
      if (unavailable === "expired") return { providerLeaseId: null, metadata: { expired: true } };
      if (unavailable === "unknown") return { providerLeaseId: null, metadata: {} };
      if (unavailable === "mismatch") return { providerLeaseId: null, metadata: { workspaceSentinel: { result: "mismatch" } } };
      // It started the box, and then its look at the folder failed.
      if (unavailable === "broken") throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "the folder can't be read" });
      if (unavailable === "timeout") throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.TIMEOUT, message: `RPC call "${method}" timed out after 90000ms` });
      if (unavailable === "refused") throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "resume refused" });
      asleep.delete(id);
      // File recovery exercises the provider's recorded folder. The other cases follow in build 18.
      const remoteCwd = provider.reopenRecordedFolder ? params.requestedCwd ?? params.leaseMetadata?.remoteCwd ?? HOME : HOME;
      return { providerLeaseId: id, metadata: { ...(provider.handsBack ? params.leaseMetadata : {}), remoteCwd,
        ...(provider.hydrated === undefined ? {} : { boatHydration: { hydrated: provider.hydrated } }) } };
    }
    if (method === "environmentStopLease" || method === "environmentDestroyLease") cleanup.push({ method, providerLeaseId: id });
    if (method === "environmentReleaseLease") {
      if (provider.stopsAtRelease) {
        boxes.get(id)?.halt();
        return { state: "stopped", providerLeaseId: id };
      }
      if (provider.cannotStop) {
        expect(params.config.reuseLease, "put away for its next use, not destroyed").toBe(true);
        boxes.get(id)?.halt();
        running.delete(id);
        asleep.add(id);
        return undefined;
      }
      // As the real plug-ins: a box in which no Runner lives is stopped when it is released, and the answer says so. Without
      // that word the server holds the task's folder for the ended run, and no later start gets it.
      const box = boxes.get(id);
      if (!box || box.runners()) return undefined;
      await provider.beforeStopped?.(id);
      box.halt();
      running.delete(id);
      asleep.add(id);
      return { state: "stopped", providerLeaseId: id };
    }
    if (method === "environmentStopLease") {
      if (!boxes.has(id)) return { state: "destroyed", providerLeaseId: id };
      if (provider.cannotStop) throw new Error("This provider has no stop");
      if (provider.refuseStop) throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "stop refused" });
      await provider.beforeStop?.();
      await provider.stop?.();
      await boxOf(id).halt();
      running.delete(id);
      asleep.add(id);
      return { state: "stopped", providerLeaseId: id };
    }
    if (method === "environmentInspectLease") {
      const seen = provider.inspect?.() ?? (boxes.has(id) ? "active" : "destroyed");
      if (seen === "unproven") throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Boat lease absence is not proven in the recorded organization" });
      const at = provider.lastReboot?.()?.toISOString();
      return { state: seen, providerLeaseId: id, ...(at ? { lastReboot: { at, reason: "crash", observedAt: new Date().toISOString() } } : {}),
        ...(provider.files?.() ? { files: provider.files() } : {}) };
    }
    if (method === "environmentDestroyLease") {
      if (provider.destroyRefused?.()) throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "destroy refused" });
      if (provider.destroyOnlyStops) { boxOf(id).halt(); asleep.add(id); return { state: "stopped", providerLeaseId: id }; }
      await boxes.get(id)?.stop();
      boxes.delete(id);
      running.delete(id);
      return { state: "destroyed", providerLeaseId: id };
    }
    if (method === "environmentRealizeWorkspace") return { cwd: HOME };
    if (method === "environmentExecute") {
      await provider.beforeOrder?.(params);
      return provider.around ? provider.around(params.args ?? [], () => execute(boxOf(id), params)) : execute(boxOf(id), params);
    }
    if (method === "environmentSyncIn") return sync(id, "in", params.operations);
    if (method === "environmentSyncOut") return sync(id, "out", params.operations);
    if (method === "environmentRunnerIngressEndpoint") return { kind: "authenticated_websocket", websocketUrl: `${boxOf(id).url}${params.path}`,
      secretHeaders: [], generation: id };
    throw new Error(`Unexpected provider call: ${method}`);
  };
  const pluginKey = `test.boat.${pluginId}`;
  await db.insert(plugins).values({ id: pluginId, pluginKey, packageName: "@test/boat", version: "1.0.0", apiVersion: 1,
    categories: ["automation"], status: "ready", manifestJson: { id: pluginKey, apiVersion: 1, version: "1.0.0", displayName: "Boat",
      description: "Boxes", author: "Test", categories: ["automation"], capabilities: ["environment.drivers.register"],
      entrypoints: { worker: "worker.js" }, environmentDrivers: [{ driverKey: PROVIDER, kind: "sandbox_provider", displayName: "Boat",
        supportsReusableLeases: true, sandboxCapabilities: { reusableLeases: true, nativeSyncIn: true, nativeSyncOut: true,
          independentControlCommands: true, runnerWebSocketIngress: true }, configSchema: { type: "object" } }] } as never });
  const pluginWorkerManager = { isRunning: () => true, getWorker: () => ({ status: "running",
    supportedMethods: supportedMethods.filter(method => !(provider.cannotStop && method === "environmentStopLease"
      || provider.cannotInspect && method === "environmentInspectLease")) }), call } as unknown as PluginWorkerManager;

  await db.insert(authUsers).values({ id: owner, name: "Owner", email: `${owner}@example.test`, emailVerified: true,
    createdAt: new Date(), updatedAt: new Date() });
  await db.update(companies).set({ defaultResponsibleUserId: owner }).where(eq(companies.id, companyId));
  await db.insert(companyMemberships).values({ companyId, principalId: owner, principalType: "user", status: "active", membershipRole: "owner" });
  await db.insert(environments).values({ id: environmentId, name: `Box ${issueId}`, driver: "sandbox", status: "active",
    config: { provider: PROVIDER, reuseLease: true } });
  // The agent's own files, kept by the product and copied into each box, as the owner's agents have them.
  const agentFiles = resolveManagedInstructionsRoot({ companyId, id: agentId, name: "Worker", adapterConfig: {} });
  if (options.agentFiles) {
    await mkdir(agentFiles, { recursive: true });
    await writeFile(join(agentFiles, "AGENTS.md"), "Check the ledger.\n");
  }
  await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "active", adapterType: "paperclip_runner",
    adapterConfig: { ...(options.codex ? { provider: "codex", model: "test-model" } : { provider: "pi_rpc", model: "example/first" }), lifecycleMode: "warm", idleTimeoutMs: 600_000,
      ...(options.agentFiles ? { instructionsBundleMode: "managed", instructionsRootPath: agentFiles, instructionsEntryFile: "AGENTS.md" } : {}) },
    runtimeConfig: {}, permissions: {}, defaultEnvironmentId: environmentId });
  if (options.agentFiles) {
    await db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: agentId, membershipRole: "member", status: "active" });
    await db.insert(principalPermissionGrants).values({ companyId, principalType: "user", principalId: owner,
      permissionKey: "agents:configure", scope: { agentIds: [agentId] } });
  }
  await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: "in_progress", priority: "medium",
    assigneeAgentId: agentId, responsibleUserId: owner, createdByUserId: owner });
  registerAssignedMcpGateway(db, createToolGatewayService(db));
  const heartbeat = heartbeatService(db, { pluginWorkerManager, beforeNativeRuntimeSelection: options.beforeNativeRuntimeSelection });
  const endServer = await (options.startServer ?? crossProcessServer)(db, temporary.connectionString, heartbeat);

  const others: ChildProcess[] = [];
  /** Another server on the same database, storage and provider: a process of its own, with its own disk. `sameDisk`: with this one's, as after a restart.
   * `sameHome`: only the home with the agents' files is this one's; what it knows of its Runners is its own. */
  async function otherServer(options: { sharesWork?: boolean | "later"; sameDisk?: boolean; sameHome?: boolean } = {}) {
    const own = join(root, `server${others.length}`);
    await mkdir(join(own, "home"), { recursive: true });
    const child = fork(join(import.meta.dirname, "../fixtures/server-process.fork.ts"), { stdio: ["ignore", "inherit", "inherit", "ipc"],
      serialization: "advanced", execArgv: ["--import", createRequire(import.meta.url).resolve("tsx")],
      env: { ...process.env, ...(options.sameDisk || options.sameHome ? {} : { PAPERCLIP_HOME: join(own, "home") }), ...(options.sameDisk ? {} : { PAPERCLIP_RUNNER_STATE_DIR: join(own, "controller") }),
        NODE_EXTRA_CA_CERTS: join(root, "c"),
        ...(options.sharesWork ? { SERVER_PROCESS_SHARES_WORK: String(options.sharesWork) } : {}), SERVER_PROCESS_METHODS: JSON.stringify(supportedMethods) } });
    others.push(child);
    const asked = new Map<number, (error?: string) => void>();
    let ask = 0;
    await new Promise<void>((resolve, reject) => {
      child.once("exit", code => reject(new Error(`The other server stopped (${code})`)));
      child.on("message", (message: any) => {
        if (message.ready) return resolve();
        if (message.sharing) return;
        if (message.asked) return asked.get(message.asked)?.(message.error);
        void pluginWorkerManager.call(message.plugin, message.method, message.params).then(value => ({ value }),
          error => ({ error: { code: error?.code ?? PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: String(error?.message ?? error), data: error?.data } }))
          .then(answer => { if (child.connected) child.send({ reply: message.call, ...answer }); });
      });
    });
    const asks = (what: Record<string, unknown>) => new Promise<void>((resolve, reject) => {
      asked.set(++ask, error => error ? reject(new Error(error)) : resolve());
      child.send({ ask, ...what });
    });
    const share = (word: "begun" | "ended") => new Promise<void>(resolve => {
      const answered = (message: any) => { if (message.sharing === word) { child.off("message", answered); resolve(); } };
      child.on("message", answered).send(word === "begun" ? { beginSharing: true } : { endSharing: true });
    });
    return {
      child,
      /** With `sharesWork: "later"`: it is up, and from now on it takes its share of the work. */
      beginSharing: () => share("begun"),
      /** This server finishes what it does of the shared work, and takes no more of it. It stays up. */
      endSharing: () => share("ended"),
      /** This server's own clean-up pass over the boxes. */
      sweep: () => new Promise<void>((resolve, reject) => {
        asked.set(++ask, error => error ? reject(new Error(error)) : resolve());
        child.send({ ask });
      }),
      /** This server takes the wake and runs its turn to the end; it keeps the session warm afterwards. */
      wakeup: (...wake: Parameters<typeof heartbeat.wakeup>) => asks({ wake }),
      /** This server releases the messages that wait, and runs what that starts to its end. */
      releaseWaiting: () => asks({ releasesWaiting: companyId }),
      /** A person presses Steer on a page of this server. */
      press: (...press: unknown[]) => asks({ press }),
      /** This server takes over what a dead server has left, and brings it to its end. */
      takesOver: () => asks({ takesOver: true }),
      /** A board message returns when accepted, before the answer. Drain once the run has finished. */
      comment: (body: string) => asks({ comment: { owner, companyId, issueId, body } }),
      drain: () => asks({ drain: true }),
      /** This server recovers the files of ended runs. */
      recover: () => asks({ recover: true }),
      /** From now on this server does all its background work by itself. */
      works: () => asks({ works: true }),
    };
  }

  const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId)))
    .orderBy(asc(heartbeatRuns.createdAt));
  const drain = async () => {
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    return runs();
  };
  const wake = async () => {
    await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId },
      contextSnapshot: { issueId, taskId: issueId } });
    return drain();
  };
  let task: string = issueId;
  const say = async (body: string, context: Record<string, unknown> = {}, wakeup: (...wake: Parameters<typeof heartbeat.wakeup>) => Promise<unknown> = heartbeat.wakeup) => {
    // The person's words reopen the finished task, as the board's own route does.
    await db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, task));
    const [comment] = await db.insert(issueComments).values({ companyId, issueId: task, authorType: "user", authorUserId: owner, body }).returning();
    await wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: owner, payload: { issueId: task, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: task, taskId: task, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented", ...context } });
    return comment!;
  };
  /** What reached the model: the conversations it opened, and each turn with the turns it already knew. */
  const model = async () => existsSync(join(shared, "model.jsonl")) ? (await readFile(join(shared, "model.jsonl"), "utf8")).trim().split("\n")
    .map(line => JSON.parse(line) as { event: "start" | "resume" | "turn" | "refused" | "steer" | "call" | "answer"; thread: string; text?: string; before?: number; endless?: boolean; tools?: string[] }) : [];
  return { db, heartbeat, controller: join(root, "controller"), pluginWorkerManager, agentFiles, companyId, agentId, issueId, owner, environmentId, provider, transfers, cleanup, launches, boxes, running, otherServer, runs, drain, wake, say, model,
    async upgradePack() {
      await closeWarmNativeSessionsForEnvironment({ db, environmentId, reason: "idle expiry" });
      const successor = await sealPack(join(root, "successor"), shared, pack);
      vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT", JSON.stringify({ [environmentId]: successor }));
      vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH", successor);
    },
    /** Every turn from now on ends with this message; null: with its report alone, as before. */
    closeWith: (text: string | null) => text === null ? rm(join(shared, "closing"), { force: true }) : writeFile(join(shared, "closing"), text),
    /** Another task of the same agent: from now on a person writes there. */
    workOn: (other: string) => { task = other; },
    /** The next turn runs into the tool-call limit. */
    limitNextTurn: () => writeFile(join(shared, "limit-next-turn"), ""),
    /** Turns end with the model's words, without the finish tool. */
    wordsOnly: () => writeFile(join(shared, "words-only"), ""),
    writeMonthOnNextTurn: () => writeFile(join(shared, "write-month"), ""),
    /** From now on each turn writes a line into the task's folder. */
    worksInFolder: () => writeFile(join(shared, "works"), ""),
    /** While on, a turn begins, writes its files and then goes on without an end. */
    endlessTurns: (on: boolean) => on ? writeFile(join(shared, "endless"), "") : rm(join(shared, "endless"), { force: true }),
    /** An endless turn then ends when it is told to stop. Otherwise it does not answer that either. */
    answersStop: () => writeFile(join(shared, "answers-stop"), ""),
    /** The next turn leaves a file whose name no save can carry, until it is told so. */
    writeUnportableNameOnNextTurn: () => writeFile(join(shared, "unportable"), ""),
    /** What the model was told when its report was handed back. */
    refusals: async () => (await model()).filter(e => e.event === "refused"),
    holdNextInitialize: () => writeFile(join(shared, "hold-next-initialize"), ""),
    holdNextResume: () => writeFile(join(shared, "hold-next-resume"), ""),
    /** The provider refuses to go on with the saved conversation, once. */
    refuseNextResume: () => writeFile(join(shared, "refuse-next-resume"), ""),
    holdNextStart: () => writeFile(join(shared, "hold-next-start"), ""),
    /** The next opening waits, its Runner already up, until it is let go. */
    async pauseNextOpening() {
      await writeFile(join(shared, "pause-next-opening"), "");
      return { reached: () => existsSync(join(shared, "opening-paused")), letGo: () => rm(join(shared, "opening-paused"), { force: true }) };
    },
    /** The model's next turn gives these final answers, one after the other. The server posts the last one on the task, the others nowhere. */
    answerOnNextTurn: (...finals: string[]) => writeFile(join(shared, "finals"), JSON.stringify(finals)),
    /** The model's next turn has this thought. It is in the model's own conversation and in the run's events, never on the task. */
    thinkOnNextTurn: (thought: string) => writeFile(join(shared, "think"), thought),
    /** Pi's own process ends in the middle of its turn. The Runner stays. */
    crashPi: () => { for (const box of boxes.values()) killAll(box.pid, "pi-app-server-proxy.cjs"); },
    /** Pi's own process ends while it opens the saved conversation, once. */
    crashNextResume: () => writeFile(join(shared, "crash-next-resume"), ""),
    /** The provider ends the next turn by itself, before its answer. Nobody asked it to stop. */
    cutNextTurn: (as: "interrupted" | "cancelled" = "interrupted") => writeFile(join(shared, "cut-next-turn"), as),
    /** The next turn begins and goes on without an end, until its Runner is gone or a person stops it. */
    endlessNextTurn: () => writeFile(join(shared, "next-turn-endless"), ""),
    /** Pi stamps each turn as sealed in a history store. */
    stampsHistory: () => writeFile(join(shared, "stamps"), ""),
    /** The next provider process holds its turn open until the turn is interrupted. */
    holdTurnOfNextProvider: (options: string[] = []) => writeFile(join(shared, "hold-turn-of-next-provider"), JSON.stringify(options)),
    holdNextTurn: () => writeFile(join(shared, "hold-next-turn"), ""),
    releaseTurn: () => writeFile(join(shared, "release-turn"), ""),
    /** The running turn's report waits until the test lets it go on. */
    waitForInput: () => writeFile(join(shared, "hold-answer"), ""),
    releaseAnswer: () => rm(join(shared, "hold-answer"), { force: true }),
    steeredText: async () => (await model()).filter(e => e.event === "steer").map(e => e.text!).join("\n"),
    /** The turn begins and gives no answer until it is stopped. */
    holdNextAnswer: () => writeFile(join(shared, "hold-next-answer"), ""),
    /** Every turn is answered and at work, and none ends, until told otherwise. */
    neverEnd: async (never: boolean) => { await (never ? writeFile(join(shared, "never-end"), "") : rm(join(shared, "never-end"))); },
    turnIsAtWork: () => existsSync(join(shared, "ends-held")),
    /** The Runner's saved state of the conversation in every box. */
    providerStates: async () => (await Promise.all([...boxes.keys()].map(async (_, n) => {
      const files = join(root, `b${n}`, "files");
      return (await readdir(files, { recursive: true })).filter(name => name.endsWith("codex-provider-state.json")).map(name => join(files, name));
    }))).flat(),
    refuseNextTurn: (when: "at once" | "after work") => writeFile(join(shared, "refuse-next-turn"), when),
    answerCount: async () => (await readFile(join(shared, "answers"), "utf8")).trim().split("\n").length,
    /** The turn goes on, and its answer waits; the model takes a steered message, and its acceptance waits. */
    hold: (what: "answer" | "steer") => writeFile(join(shared, `hold-${what}`), ""),
    release: (what: "answer" | "steer") => rm(join(shared, `hold-${what}`), { force: true }),
    /** On a Stop the model hands back the steered messages, unread. */
    returnSteers: () => writeFile(join(shared, "return-steers"), ""),
    refuseSteer: (error = "pi_steer_not_delivered: no turn takes it") => writeFile(join(shared, "refuse-steer"), error),
    /** The model calls a tool in its running turn. Its answers: the tool's own, in order. */
    calls: async (tool: string, args: Record<string, unknown>) => { await writeFile(join(shared, "call.next"), JSON.stringify({ tool, arguments: args }));
      await rename(join(shared, "call.next"), join(shared, "call.json")); },
    toolAnswers: async () => (await model()).filter(e => e.event === "answer").map(e => e.text!),
    steers: async () => (await model()).filter(e => e.event === "steer"),
    opens: async () => (await model()).filter(e => e.event === "start" || e.event === "resume").map(({ event, thread }) => ({ event, thread })),
    turns: async () => (await model()).filter(e => e.event === "turn"),
    /** The conversation's own file in each box, in the order the boxes were made; also of a box that is gone. */
    histories: () => Promise.all(Array.from({ length: made }, async (_, n) => {
      const files = join(root, `b${n}`, "files");
      const path = (await readdir(files, { recursive: true })).find(name => name.endsWith("pi-sessions/model/session.jsonl"));
      return path ? readFile(join(files, path), "utf8") : null;
    })),
    /** How often these words reached the model. */
    heard: async (words: string) => (await model()).filter(e => e.event === "turn" && e.text!.includes(words)).length,
    holds: () => db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId)),
    async close() {
      provider.refuse = () => false;
      for (const child of others) if (child.exitCode === null && child.signalCode === null) {
        const ended = new Promise(resolve => child.once("exit", resolve));
        child.kill("SIGKILL");
        await ended;
      }
      await heartbeat.drainActiveRunExecutions();
      await closeWarmNativeSessionsForEnvironment({ environmentId, reason: "fixture cleanup", forceStopUnsettled: true } as never).catch(() => undefined);
      await endServer();
      for (const box of boxes.values()) await box.stop();
      if (suiteSetup) restoreTls();
      for (const item of await readdir(root, { recursive: true, withFileTypes: true }).catch(() => [])) {
        if (item.isDirectory()) await chmod(join(item.parentPath, item.name), 0o700).catch(() => undefined);
      }
      await rm(root, { recursive: true, force: true });
    } };
}
