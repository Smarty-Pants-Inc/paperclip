import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { execFileSync } from "node:child_process";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import { createCapabilityRunnerdCodexTransport } from "./runnerd-codex-transport.js";
import { assignedRuntimeContext, defaultCapabilityRunnerdBinary, fakeCodex, fakeCodexArgs } from "../../test/support/runnerd-transport.js";

/**
 * Fork (pi_rpc): the Pi proxy sends the rule-check extension's counts as `paperclip/smartyRulesCounts`, bound to the
 * running turn. runnerd records them as one content-free `harness.diagnostic` (`smarty_rules_counts`, or
 * `smarty_rules_counts_dropped` with a fixed reason) and never as a notice. Real runnerd; the Pi proxy is the fake app
 * server behind a relay that adds the proxy's frames before a turn's terminal, and counts for a turn that has closed:
 * between turns, and in the next turn. Synthetic ids only.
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

type Committed = { eventType: string; envelope: { payload: { payload: Record<string, unknown> } } };

const valid = {
  v: 1, seq: 1, level: "shadow",
  calls: { top: { bash: 2, codemode: 1 }, nested: { mcp__paperclip__report_progress: 1 } },
  rules: { "R-01": { checked: 1, flagged: 0 }, "R-02": { checked: 1, flagged: 1, units: 3, resultUnits: 1, flaggedUnits: 1 } },
  verdicts: [{ rule: "R-02", tool: "report_progress", call: "toolu_01/1", nested: true, hash: "a1b2c3d4e5f6", len: 412, flag: true }],
  checkMs: { sum: 0.42, max: 0.31, n: 2 },
  records: { "R-01": "unread", "R-02": "unread", "R-03": "unread" },
};
// Each key and value passes the shape check; together they are over the relay's 8 KB.
const oversized = { v: 1, seq: 3, ...Object.fromEntries(Array.from({ length: 100 }, (_, index) => [`tool_${String(index).padStart(3, "0")}_${"x".repeat(100)}`, index])) };
const SENTENCE = "Private words the agent wrote to a person";

it("records the Pi proxy's rule-check counts as content-free run diagnostics, drops what fails the relay's check, and never makes a notice", async () => {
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
      { code: "smarty_rules_counts", counts: valid, missed: 2, note: SENTENCE },
      // Counts carrying text, over the size limit, or not counts at all.
      { code: "smarty_rules_counts", counts: { v: 1, seq: 2, level: "shadow", summary: SENTENCE } },
      { code: "smarty_rules_counts", counts: oversized },
      { code: "smarty_rules_counts", counts: SENTENCE },
      { code: "smarty_rules_counts", counts: { v: 1, seq: 4 }, missed: SENTENCE },
      { code: "pi_notice", message: SENTENCE },
      // The driver's own drop passes with its reason and seq; a reason in words does not.
      { code: "smarty_rules_counts_dropped", reason: "oversize", seq: 5 },
      { code: "smarty_rules_counts_dropped", reason: SENTENCE, seq: 6 },
    ], afterTurn: [
      // A count for the turn that has just closed, between turns.
      { code: "smarty_rules_counts", counts: { ...valid, seq: 7 } },
    ] },
    // The same while the next turn runs: runnerd's settled-turn path would make it a notice people see.
    { inTurn: [{ previousTurn: true, code: "smarty_rules_counts", counts: { ...valid, seq: 8 } }] },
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
    expect(rules).toEqual([
      { code: "smarty_rules_counts", counts: valid, missed: 2 },
      { code: "smarty_rules_counts_dropped", reason: "bad_string", seq: 2, droppedBy: "runner" },
      { code: "smarty_rules_counts_dropped", reason: "oversize", seq: 3, droppedBy: "runner" },
      { code: "smarty_rules_counts_dropped", reason: "not_object", droppedBy: "runner" },
      { code: "smarty_rules_counts_dropped", reason: "bad_number", seq: 4, droppedBy: "runner" },
      { code: "smarty_rules_counts_dropped", reason: "bad_value", droppedBy: "runner" },
      { code: "smarty_rules_counts_dropped", reason: "oversize", seq: 5 },
      { code: "smarty_rules_counts_dropped", reason: "bad_string", droppedBy: "runner" },
    ]);
    // Bound to the turn that made the calls, ahead of its terminal.
    const first = events.findIndex(event => event.eventType === "turn.completed");
    expect(events.findIndex(event => event.envelope.payload.payload.code === "smarty_rules_counts")).toBeLessThan(first);
    // Nothing people see, no words, and nothing for a closed turn.
    expect(events.filter(event => event.eventType === "provider.notice.recorded")).toEqual([]);
    expect(JSON.stringify(events)).not.toContain(SENTENCE);
    expect(JSON.stringify(events)).not.toContain("tool_000_");
  } finally {
    await opened.transport.close().catch(() => undefined);
    try { execFileSync("pkill", ["-9", "-f", root]); } catch { /* none left */ }
    await rm(root, { recursive: true, force: true });
  }
}, 120_000);
