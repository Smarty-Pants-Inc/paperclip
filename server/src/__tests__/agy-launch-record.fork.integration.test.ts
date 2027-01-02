// Fork-only, native Runner lane. An operator-managed agy launch is recorded once, as a harness.diagnostic run
// event with code acpx_agy_launch, on the run a board reads over HTTP. The record names the executable by the
// fixed label `agy`, never by the operator's file name, and neither the stored events, the run log nor anything
// the stack wrote holds a secret-shaped executable name or the account's agy paths. The real server stack,
// native Runner and ACPX sidecar run one wake of the assigned agent against a stand-in agy
// (helpers/agy-operator-run.fork.ts). The harness uses the machine's own account, so this runs only on a
// disposable hosted CI machine.
//
// The same harness shows that an agy agent with instruction files stays in one conversation from message to message.
// That case is in this file, not in one of its own: each run needs the account's ~/.gemini for itself, and test files
// run side by side.
//
// On the base, report the launch count and leak checks before asserting the missing record.
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import {
  onDisposableCiMachine, STAND_IN_AGY_REPLY, standInAgy, startAgyOperatorRun, type AgyOperatorRun,
} from "./helpers/agy-operator-run.fork.js";

interface StoredRunEvent { seq: number; eventType: string; payload?: { prpEvent?: { eventType?: string; payload?: Record<string, unknown> } } | null }

/**
 * The launch records among a run's events as GET /api/heartbeat-runs/{runId}/events returns them. The control
 * plane stores each Runner event whole under payload.prpEvent, so the diagnostic's code and message are in
 * payload.prpEvent.payload.
 */
function launchRecords(events: StoredRunEvent[]): Array<{ code: string; message: string }> {
  return events
    .filter(event => event.eventType === "harness.diagnostic" && event.payload?.prpEvent?.eventType === "harness.diagnostic")
    .map(event => event.payload!.prpEvent!.payload ?? {})
    .filter((payload): payload is { code: string; message: string } => payload.code === "acpx_agy_launch" && typeof payload.message === "string");
}

/** Every start the stand-in logged (one line each: `--version`, `login --status` and ACP), none if it never ran. */
async function standInStarts(run: Pick<AgyOperatorRun, "home">) {
  const text = await readFile(join(run.home, ".gemini", "launches"), "utf8").catch((error: NodeJS.ErrnoException) => {
    if (error.code === "ENOENT") return "";
    // The original error includes the account home.
    throw new Error(`Cannot read the agy launch list: ${error.code}`);
  });
  return text.trim().split("\n").filter(Boolean).map(line => JSON.parse(line) as Array<string | null>);
}

/** The ACP launches among the stand-in's starts. */
async function acpLaunches(run: AgyOperatorRun) {
  return (await standInStarts(run)).filter(entry => entry[1] === "--settings");
}

/**
 * One line of the run's own state, for a failure message: the run's outcome, the stored event types and
 * diagnostic codes, which kinds of start the stand-in saw (argument words only, no paths), the agy refusal codes
 * the stack printed and the modes of the launch artifacts the Runner checks. It holds no secret, and the account
 * home is shown as ~.
 */
async function runState(run: AgyOperatorRun, stored: StoredRunEvent[]) {
  const eventTypes: Record<string, number> = {};
  for (const event of stored) eventTypes[event.eventType] = (eventTypes[event.eventType] ?? 0) + 1;
  const diagnostics = stored.filter(event => event.eventType === "harness.diagnostic")
    .map(event => String(event.payload?.prpEvent?.payload?.code ?? "?"));
  const read = await run.get(`/api/heartbeat-runs/${run.runId}`);
  const error = (read.body as { error?: unknown } | null)?.error;
  const starts = (await standInStarts(run)).map(entry => entry[1] === "--settings" ? "acp" : entry.slice(1, 3).join(" "));
  const refusals = [...new Set(`${run.stderr()}\n${run.stdout()}`.match(/\bAGY_[A-Z_]+\b/g) ?? [])]
    .filter(code => code !== "AGY_OPERATOR_RUN" && code !== "AGY_CLI_DISABLE_AUTO_UPDATE");
  return `run state: ${JSON.stringify({ status: run.status, errorCode: run.errorCode,
    error: typeof error === "string" ? error.split(run.home).join("~").slice(0, 300) : null,
    eventTypes, diagnostics, standInStarts: starts, refusals,
    launchArtifacts: run.launchArtifacts.map(line => line.split(run.home).join("~")) })}`;
}

/**
 * Where any of these appears, by name only, never the text itself: the account home (outside the harness's own
 * temporary directory, which a hosted machine keeps inside the home), the name of the account's credential file and
 * the secret planted in it.
 */
function accountSecretsIn(
  run: Pick<AgyOperatorRun, "home" | "root" | "credentialFile" | "credentialMarker">,
  texts: Record<string, string>,
) {
  return Object.entries(texts).flatMap(([where, text]) => [
    text.split(run.root).join("").includes(run.home) ? `${where}: account home` : null,
    text.includes(run.credentialFile) ? `${where}: credential file name` : null,
    text.includes(run.credentialMarker) ? `${where}: credential secret` : null,
  ].filter((found): found is string => found !== null));
}

/** Join content before scanning: page boundaries can split a secret or the allowed root. Scan every other field separately. */
function logTexts(pages: { content: string }[]) {
  return {
    log: pages.map(page => page.content).join(""),
    logMetadata: pages.map(({ content, ...metadata }) => JSON.stringify(metadata)).join("\n"),
  };
}

it("allows only the harness root across log pages and still detects account data", () => {
  const run = { home: "/home/runner", root: "/home/runner/work/_temp/agy-operator-run-example",
    credentialFile: "antigravity-oauth-token", credentialMarker: "PCSECRETtest" };
  for (const [value, expected] of [
    [run.root, []],
    [`${run.home}/.gemini`, ["log: account home"]],
    [run.credentialFile, ["log: credential file name"]],
    [run.credentialMarker, ["log: credential secret"]],
  ] as const) {
    for (let cut = 0; cut <= value.length; cut++) {
      const pages = [{ content: value.slice(0, cut) }, { content: value.slice(cut) }];
      expect(accountSecretsIn(run, logTexts(pages))).toEqual(expected);
    }
  }
  const pages = [{ content: run.root, extra: `${run.home} ${run.credentialFile} ${run.credentialMarker}` }];
  expect(accountSecretsIn(run, logTexts(pages))).toEqual([
    "logMetadata: account home", "logMetadata: credential file name", "logMetadata: credential secret",
  ]);
});

/** Small pages exercise the cursors even on a short wake. Reject a stuck cursor instead of reading forever. */
async function readBack(run: AgyOperatorRun, scenario: "ordinary" | "sensitive-name") {
  const base = `/api/heartbeat-runs/${run.runId}`;
  const events: StoredRunEvent[] = [];
  let afterSeq = 0;
  for (;;) {
    const page = await run.get(`${base}/events?afterSeq=${afterSeq}&limit=32`);
    expect(page.status).toBe(200);
    if (!Array.isArray(page.body)) throw new Error("Missing run events");
    if (!page.body.length) break;
    for (const event of page.body as StoredRunEvent[]) {
      expect(Number.isSafeInteger(event.seq) && event.seq > afterSeq).toBe(true);
      afterSeq = event.seq;
      events.push(event);
    }
  }
  expect(events.length).toBeGreaterThan(0);

  const pages: { content: string }[] = [];
  let offset = 0;
  for (;;) {
    const page = await run.get(`${base}/log?offset=${offset}&limitBytes=16384`);
    expect(page.status).toBe(200);
    const log = page.body as { content: string; nextOffset?: number } | null;
    if (typeof log?.content !== "string") throw new Error("Missing run log");
    pages.push(log);
    if (log.nextOffset == null) break;
    expect(Number.isSafeInteger(log.nextOffset) && log.nextOffset > offset).toBe(true);
    offset = log.nextOffset;
  }
  const records = launchRecords(events);
  const texts = { events: JSON.stringify(events), ...logTexts(pages),
    record: records.map(record => record.message).join("\n"), stderr: run.stderr(), stdout: run.stdout() };
  expect(texts.log.length).toBeGreaterThan(0);
  const leaks = accountSecretsIn(run, texts);
  const launches = await acpLaunches(run);
  // Emit counts only, including on the base where the record assertion below fails. The direct sidecar test
  // checks its own stderr; these streams are the server worker's, not the sidecar's private pipe to runnerd.
  console.log(`AGY_HTTP ${scenario} acp=${launches.length} stored_acpx_agy_launch=${records.length} ` +
    `events=${events.length} log_pages=${pages.length} scanned=record,events,log,worker_stdout,worker_stderr ` +
    `account_home=${leaks.filter(hit => hit.endsWith(": account home")).length} ` +
    `token_filename=${leaks.filter(hit => hit.endsWith(": credential file name")).length} ` +
    `planted_secret=${leaks.filter(hit => hit.endsWith(": credential secret")).length}`);
  expect(leaks).toEqual([]);
  const state = await runState(run, events);
  expect(launches.length, state).toBe(1);
  expect(records.length, state).toBe(1);
  return { launches, records, texts };
}

describe.skipIf(!onDisposableCiMachine)("operator-managed agy launch record, read back over HTTP", () => {
  it("stores exactly one record for the one launch, with the fixed label, the update switch and the binary digest", async () => {
    const run = await startAgyOperatorRun();
    try {
      const { launches, records } = await readBack(run, "ordinary");
      expect(launches[0]![0]).toBe("true");
      const facts = JSON.parse(records[0]!.message) as { argv: string[]; updateSwitch: unknown; binarySha256: string };
      expect(Object.keys(facts).sort()).toEqual(["argv", "binarySha256", "updateSwitch"]);
      expect(facts.argv[0]).toBe("agy");
      expect(facts.argv.slice(1, 4)).toEqual(["--settings", '{"useG1Credits":false}', "acp"]);
      expect(facts.argv.slice(facts.argv.indexOf("--gemini-dir"), facts.argv.indexOf("--gemini-dir") + 2)).toEqual(["--gemini-dir", ".gemini"]);
      expect(facts.updateSwitch).toEqual({ AGY_CLI_DISABLE_AUTO_UPDATE: "true" });
      expect(facts.binarySha256).toBe(createHash("sha256").update(standInAgy()).digest("hex"));
      expect(records[0]!.message.includes(`${run.home}/`)).toBe(false);
    } finally { await run.close(); }
  }, 300_000);

  it("never stores or prints the operator's executable name or the account's agy paths", async () => {
    const marker = "PCMARKER5b8e21f04c7d";
    const run = await startAgyOperatorRun({ executableName: `agy token=${marker}` });
    try {
      const { records, texts } = await readBack(run, "sensitive-name");
      expect((JSON.parse(records[0]!.message) as { argv: string[] }).argv[0]).toBe("agy");
      // Positive controls: the same searches find the stand-in's reply in the events and the log, and the record
      // in the log.
      expect(texts.events.includes(STAND_IN_AGY_REPLY)).toBe(true);
      expect(texts.log.includes(STAND_IN_AGY_REPLY)).toBe(true);
      expect(texts.log.includes("acpx_agy_launch")).toBe(true);
      // Booleans only. The marker (in the executable's file name) and the account's agy directory reach neither
      // the stored events, the run log nor the stack's own output (the Runner keeps a sidecar's stderr lines for
      // its failure reports, which reach these).
      const agyDirectory = join(run.home, ".gemini");
      for (const text of Object.values(texts)) {
        expect(text.includes(marker)).toBe(false);
        expect(text.includes(agyDirectory)).toBe(false);
      }
    } finally { await run.close(); }
  }, 300_000);
});

// Each run has its own copy of the agent's instruction files, and the agent's instructions name that copy, so the text
// differs with every run. The Runner must still go on in the conversation that the first message began.
describe.skipIf(!onDisposableCiMachine)("the conversation of an operator-managed agy agent with instruction files", () => {
  it("goes on at the second message, with the second run's own copy of the files", async () => {
    const instructions = "# Writer\nReply with one word.\n";
    const run = await startAgyOperatorRun({ instructions, comments: ["Once more, please."], timeoutMs: 400_000 });
    try {
      expect(run.runs.map(({ status, errorCode }) => ({ status, errorCode }))).toEqual(Array(2).fill({ status: "succeeded", errorCode: null }));
      const opened = (await readFile(join(run.home, ".gemini", "conversations"), "utf8")).trim().split("\n")
        .map(line => JSON.parse(line) as { method: string; sessionId: string; files: string | null; entry: string | null });
      expect(opened.map(({ method }) => method)).toEqual(["session/new", "session/resume"]);
      expect(opened[1]!.sessionId).toBe(opened[0]!.sessionId);
      for (const [index, { runId }] of run.runs.entries()) {
        expect(opened[index]!.files).toContain(runId);
        expect(opened[index]!.entry).toBe(instructions);
      }
    } finally { await run.close(); }
  }, 500_000);
});
