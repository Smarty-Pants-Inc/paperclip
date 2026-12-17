import { readFileSync } from "node:fs";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { execFileSync } from "node:child_process";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import { createCapabilityRunnerdCodexTransport } from "./runnerd-codex-transport.js";
import { buildTranscript } from "../browser/transcript-model.js";
import type { PrpEvent } from "../protocol/replay-contract.js";
import { createSessionSnapshotFromMetadata, reduceSessionEvents } from "../reducer/session-reducer.js";
import { assignedRuntimeContext, defaultCapabilityRunnerdBinary, fakeCodex, fakeCodexArgs } from "../../test/support/runnerd-transport.js";

/**
 * Fork (pi_rpc): the Pi proxy sends the rule-check extension's counts as `paperclip/smartyRulesCounts`, bound to the
 * running turn. runnerd records them as one content-free `harness.diagnostic` (`smarty_rules_counts`, rebuilt from
 * the extension's version 1 fields only, or `smarty_rules_counts_dropped` with a fixed reason) and never as a notice;
 * the Runner console's transcript does not draw them. Real runnerd; the Pi proxy is the fake app server behind a relay
 * that adds the proxy's frames before a turn's terminal, and counts for a turn that has closed: between turns, and in
 * the next turn. The valid counts are the extension's own output (test/fixtures/pi-rules-counts.json). Synthetic
 * ids only.
 */

const RELAY = `import { spawn } from "node:child_process";
import { readFileSync } from "node:fs";
import { createInterface } from "node:readline";
const [framesPath, command, ...args] = process.argv.slice(2);
const turns = JSON.parse(readFileSync(framesPath, "utf8"));
const child = spawn(command, args, { stdio: ["pipe", "pipe", "inherit"] });
process.stdin.pipe(child.stdin);
child.stdin.on("error", () => {});
let threadId, previous, completed = 0;
const send = (turnId, list) => {
  for (const { previousTurn, ...params } of list ?? [])
    process.stdout.write(JSON.stringify({ method: "paperclip/smartyRulesCounts", params: { threadId, turnId: previousTurn ? previous : turnId, ...params } }) + "\\n");
};
createInterface({ input: child.stdout, crlfDelay: Infinity }).on("line", line => {
  let message; try { message = JSON.parse(line); } catch {}
  if (typeof message?.params?.threadId === "string") threadId = message.params.threadId;
  const terminal = message?.method === "turn/completed" ? message.params.turn.id : undefined;
  if (terminal) send(terminal, turns[completed]?.inTurn);
  process.stdout.write(line + "\\n");
  if (terminal) { send(terminal, turns[completed++]?.afterTurn); previous = terminal; }
});
child.on("exit", code => process.exit(code ?? 1));
`;

type Committed = { eventType: string; envelope: { payload: PrpEvent & { payload: Record<string, unknown> } } };

type Counts = Record<string, unknown> & { verdicts?: Record<string, unknown>[] };
const fixture = JSON.parse(readFileSync(new URL("../../test/fixtures/pi-rules-counts.json", import.meta.url), "utf8")) as { counts: Counts[] };
const [real, manyTools, folded] = fixture.counts;
// The extension's own form for counts it cannot fit in 8 KB.
const oversizeForm = { v: 1, seq: 4, level: "shadow", oversize: true };
// Each key and value passes a name check; together they are over the relay's 8 KB.
const oversized = { v: 1, seq: 12, ...Object.fromEntries(Array.from({ length: 100 }, (_, index) => [`tool_${String(index).padStart(3, "0")}_${"x".repeat(100)}`, index])) };
// A person's one-word reply, and words in a list: each would pass a name check.
const WORD = "Approved";
const WORDS = ["Approved", "ship", "it"];
const SENTENCE = "Private words the agent wrote to a person";

it("records the Pi proxy's rule-check counts as content-free run diagnostics, drops all but the extension's version 1 fields, and shows neither", async () => {
  const root = await mkdtemp(join(tmpdir(), "runnerd-pi-rule-counts-"));
  const frames = join(root, "frames.json"), relay = join(root, "relay.mjs"), proxy = join(root, "pi-proxy");
  const skills = join(root, "skills"), bundle = join(root, "bundle");
  await mkdir(skills, { recursive: true });
  await mkdir(bundle, { recursive: true });
  await writeFile(join(bundle, "AGENTS.md"), "Work on the assigned task.\n");
  await writeFile(relay, RELAY);
  await writeFile(frames, JSON.stringify([
    { inTurn: [
      // What the driver relays, plus a field it never sends.
      { code: "smarty_rules_counts", counts: real, missed: 2, note: SENTENCE },
      { code: "smarty_rules_counts", counts: manyTools },
      { code: "smarty_rules_counts", counts: folded },
      { code: "smarty_rules_counts", counts: oversizeForm },
      // A word or words where the extension writes none, or in place of a count, a fixed value, a hash or a verdict.
      { code: "smarty_rules_counts", counts: { v: 1, seq: 5, summary: WORD } },
      { code: "smarty_rules_counts", counts: { v: 1, seq: 6, level: "shadow", notes: WORDS } },
      { code: "smarty_rules_counts", counts: { v: 1, seq: 7, rules: { "R-01": { checked: 1, flagged: 0, [WORD]: 1 } } } },
      { code: "smarty_rules_counts", counts: { v: 1, seq: 8, records: { "R-01": WORD } } },
      { code: "smarty_rules_counts", counts: { v: 1, seq: 9, triggers: { person: WORD } } },
      { code: "smarty_rules_counts", counts: { v: 1, seq: 10, verdicts: WORDS } },
      { code: "smarty_rules_counts", counts: { v: 1, seq: 11, verdicts: [{ ...real.verdicts?.[0], hash: `${WORD}1234` }] } },
      // Counts carrying a sentence, over the size limit, or not counts at all.
      { code: "smarty_rules_counts", counts: { v: 1, seq: 13, level: "shadow", summary: SENTENCE } },
      { code: "smarty_rules_counts", counts: oversized },
      { code: "smarty_rules_counts", counts: SENTENCE },
      { code: "smarty_rules_counts", counts: { v: 1, seq: 14 }, missed: SENTENCE },
      { code: "pi_notice", message: SENTENCE },
      // The driver's own drop passes with its reason and seq; a reason in words does not.
      { code: "smarty_rules_counts_dropped", reason: "oversize", seq: 15 },
      { code: "smarty_rules_counts_dropped", reason: WORD, seq: 16 },
    ], afterTurn: [
      // A count for the turn that has just closed, between turns.
      { code: "smarty_rules_counts", counts: { ...real, seq: 17 } },
    ] },
    // The same while the next turn runs: runnerd's settled-turn path would make it a notice people see.
    { inTurn: [{ previousTurn: true, code: "smarty_rules_counts", counts: { ...real, seq: 18 } }] },
  ]));
  const command = [process.execPath, relay, frames, fakeCodex, ...fakeCodexArgs(root)];
  await writeFile(proxy, `#!/bin/sh\nexec ${command.map(arg => `'${arg.replaceAll("'", "'\\''")}'`).join(" ")}\n`, { mode: 0o700 });
  const journal = async () => JSON.parse(await readFile(join(root, "control-plane", "control-plane-state.json"), "utf8")) as { committedEvents?: Committed[] };
  const committed = async () => (await journal()).committedEvents ?? [];
  const opened = createCapabilityRunnerdCodexTransport({
    provider: "pi_rpc", stateDirectory: root, runnerBinary: defaultCapabilityRunnerdBinary(),
    codexCommand: fakeCodex, codexArgs: fakeCodexArgs(root), piProxyPath: proxy, piRpcModel: "example/model",
    lifecyclePolicy: { mode: "warm" as const, idleTimeoutMs: 60_000 },
    prpIdentity: { runnerInstanceId: "rules-runner", environmentLeaseId: "rules-lease", runId: "rules-run",
      normalizedSessionId: "rules-session", turnId: "rules-turn", itemId: "rules-item" },
    runtimeContext: assignedRuntimeContext(skills, bundle), baseInstructions: "Work on the assigned task.",
  });
  try {
    await opened.transport.request("thread/start", { cwd: root, model: "example/model", baseInstructions: "Work on the assigned task." });
    // Each late frame comes before the second turn's terminal on the same pipe: once that is committed, runnerd has
    // read them.
    for (const turns of [1, 2]) {
      await opened.transport.request("turn/start", { input: [{ type: "text", text: `Turn ${turns}.` }] });
      await vi.waitFor(async () => expect((await committed()).filter(event => event.eventType === "turn.completed")).toHaveLength(turns),
        { timeout: 20_000 });
    }
    const events = await committed();
    const rules = events.filter(event => event.eventType === "harness.diagnostic"
      && String(event.envelope.payload.payload.code).startsWith("smarty_rules_counts")).map(event => event.envelope.payload.payload);
    const runner = (reason: string, seq?: number) =>
      ({ code: "smarty_rules_counts_dropped", reason, ...(seq === undefined ? {} : { seq }), droppedBy: "runner" });
    expect(rules).toEqual([
      { code: "smarty_rules_counts", counts: real, missed: 2 },
      { code: "smarty_rules_counts", counts: manyTools },
      { code: "smarty_rules_counts", counts: folded },
      { code: "smarty_rules_counts", counts: oversizeForm },
      runner("unknown_field", 5),
      runner("unknown_field", 6),
      runner("unknown_field", 7),
      runner("bad_value", 8),
      runner("bad_value", 9),
      runner("bad_value", 10),
      runner("bad_value", 11),
      runner("unknown_field", 13),
      runner("oversize", 12),
      runner("not_object"),
      runner("bad_value", 14),
      runner("bad_value"),
      { code: "smarty_rules_counts_dropped", reason: "oversize", seq: 15 },
      runner("bad_value"),
    ]);
    // Bound to the turn that made the calls, ahead of its terminal.
    const first = events.findIndex(event => event.eventType === "turn.completed");
    expect(events.findIndex(event => event.envelope.payload.payload.code === "smarty_rules_counts")).toBeLessThan(first);
    // Nothing people see, no words, and nothing for a closed turn.
    expect(events.filter(event => event.eventType === "provider.notice.recorded")).toEqual([]);
    for (const words of [SENTENCE, WORD, "\"ship\"", "tool_000_"]) expect(JSON.stringify(events)).not.toContain(words);
    // The Runner console's transcript draws none of them.
    const prp = events.map(event => event.envelope.payload);
    const seed = createSessionSnapshotFromMetadata({
      fixtureName: "rules",
      identity: { schema: "paperclip.prp.identity.v1", companyId: "rules-company", issueId: "rules-issue", runId: "rules-run",
        environmentLeaseId: "rules-lease", runnerInstanceId: "rules-runner", normalizedSessionId: "rules-session", driverSessionId: "rules-driver" },
      capabilities: { schema: "paperclip.prp.capabilities.v1", sessionReusePolicy: "reuse_per_issue", driver: { kind: "pi_rpc", version: "1" },
        steer: true, interrupt: true, resume: true, runtimeRequests: true, structuredResult: true, typedEvents: true },
    });
    const transcript = buildTranscript(reduceSessionEvents(seed, prp), prp);
    expect(transcript.filter(entry => entry.kind === "turn")).toHaveLength(2);
    expect(transcript.filter(entry => entry.kind === "diagnostic" && entry.code?.startsWith("smarty_rules_counts"))).toEqual([]);
  } finally {
    await opened.transport.close().catch(() => undefined);
    try { execFileSync("pkill", ["-9", "-f", root]); } catch { /* none left */ }
    await rm(root, { recursive: true, force: true });
  }
}, 120_000);
