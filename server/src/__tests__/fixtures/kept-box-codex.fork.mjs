// The provider a kept box has installed: the repository's `fake-codex-app-server`, with a script for its one tool call.
//
// The fake runs with --emit-tool-call: in each turn it calls one tool, and it completes the turn when that call
// succeeds. This wrapper puts the script's call in place of the fake's `get_task_context`, and appends every turn's
// input to provider-entry.jsonl in the log directory. That record is the provider's entry: what a started run received.
//
// The script is in the task's description, as `script:<name>:<key>`:
// - ask-hold: asks the person a question, and the turn then stays open (it takes an interrupt and does not end);
// - confirm-hold: the same with a confirmation;
// - ask-end: asks the question, and the turn ends;
// - ask-end-then-ask-hold: the first turn is ask-end, the next one ask-hold;
// - hold: calls the fake's own tool once, and the turn stays open.
// Each is done once for its key. Every later turn of the task finishes it (`paperclip_finish`).
import { spawn } from "node:child_process";
import { appendFileSync, existsSync, mkdirSync, writeFileSync } from "node:fs";
import { chmod, mkdir, writeFile } from "node:fs/promises";
import path from "node:path";
import { createInterface } from "node:readline";

/** Installs `codex` in a directory that the kept-box environment names as its `binDir`. */
export async function installScriptedCodex(binDir, options) {
  await mkdir(binDir, { recursive: true });
  const target = path.join(binDir, "codex");
  await writeFile(target, `#!/usr/bin/env node\nimport(${JSON.stringify(import.meta.url)}).then(module => module.runScriptedCodex(${JSON.stringify(options)}));\n`);
  await chmod(target, 0o755);
}

const texts = value => typeof value === "string" ? [value] : Array.isArray(value) ? value.flatMap(texts)
  : value && typeof value === "object" ? Object.values(value).flatMap(texts) : [];

/** The turn's own completion contract, from the envelope in its input. The server refuses a result that names an older
 * revision or other criteria: both change when a person answers. */
export function completionContract(input) {
  const find = value => value && typeof value === "object" ? value.completionContract?.revision ? value.completionContract
    : Object.values(value).map(find).find(Boolean) : undefined;
  for (const text of texts(input)) {
    let envelope;
    try { envelope = JSON.parse(text); } catch { continue; }
    const found = find(envelope);
    if (found) return { revision: found.revision, criterionIds: found.criteria.map(criterion => criterion.id) };
  }
  return null;
}

const question = key => ({ idempotencyKey: `finish-line-${key}`, interactionKind: "questions", title: "The finish line", prompt: "Which finish line?",
  continuationPolicy: "wake_assignee", payload: { version: 1, title: "The finish line", questions: [{ id: "finish", prompt: "Which finish line?", selectionMode: "single",
    required: true, options: [{ id: "second-song", label: "A second song" }, { id: "lesson-layout", label: "The lesson layout" }] }] } });
const confirmation = key => ({ idempotencyKey: `finish-line-${key}`, interactionKind: "confirmation", title: "Confirm the finish line",
  prompt: "Is the finish line a second song?", continuationPolicy: "wake_assignee", payload: { version: 1 } });
const finish = contract => ({ schema: "paperclip.run_result.v1", summary: "The finish line is done.", reportedWorkDisposition: "done",
  completionClaim: { contractRevision: contract?.revision ?? "1", objectiveSatisfied: true, remainingWork: [],
    criteria: (contract?.criterionIds ?? ["objective"]).map(criterionId => ({ criterionId, status: "satisfied", evidenceRefs: ["check:scripted"] })) },
  evidence: [{ ref: "check:scripted" }], verification: [{ status: "passed", commandOrCheck: "scripted", detail: "scripted" }] });

export function runScriptedCodex({ fake: fakeBinary, log }) {
  if (process.argv[2] === "--version") { console.log("codex-cli 0.999.0"); return; }
  mkdirSync(log, { recursive: true });
  const note = (event, data) => appendFileSync(path.join(log, "provider-entry.jsonl"), `${JSON.stringify({ at: new Date().toISOString(), pid: process.pid, event, ...data })}\n`);
  const fake = spawn(fakeBinary, ["--state-file-in-codex-home", "--emit-tool-call", "--durable-turn-ids", "--durable-tool-ids", ...process.argv.slice(2)], { stdio: ["pipe", "pipe", "inherit"] });
  fake.on("exit", code => process.exit(code ?? 1));
  for (const signal of ["SIGTERM", "SIGINT"]) process.on(signal, () => fake.kill(signal));
  let turn = null, pending = null, contract = null, held = false;
  const once = name => { const marker = path.join(log, `once-${name}`); if (existsSync(marker)) return false; writeFileSync(marker, ""); return true; };
  function script(text) {
    const [, name, key] = /script:([a-z-]+):([A-Za-z0-9_-]+)/.exec(text) ?? [];
    if (name === "ask-end-then-ask-hold") return once(key) ? { act: "ask-end", key: `${key}-1` } : once(`${key}-2`) ? { act: "ask-hold", key: `${key}-2` } : { act: "finish", key };
    return name && once(key) ? { act: name, key } : { act: "finish", key: key ?? null };
  }
  createInterface({ input: process.stdin }).on("line", line => {
    let message;
    try { message = JSON.parse(line); } catch { fake.stdin.write(`${line}\n`); return; }
    if (message.method === "turn/start") {
      const all = texts(message.params?.input).join("\n");
      contract = completionContract(message.params?.input);
      turn = script(all);
      note("turn_input", { script: turn, input: all });
    }
    if (message.method === "turn/interrupt" && held) { process.stdout.write(`${JSON.stringify({ id: message.id, result: {} })}\n`); return; }
    if (pending && message.id === "tool-request-1" && message.method === undefined) {
      const { act } = pending;
      note("tool_result", { ...pending, success: message.result?.success ?? null });
      pending = null;
      if (act.endsWith("hold")) { held = true; return; }
      fake.stdin.write(`${JSON.stringify({ id: message.id, result: { success: true, contentItems: [{ type: "inputText", text: JSON.stringify({ ok: true, task: { id: "task-1" } }) }] } })}\n`);
      return;
    }
    fake.stdin.write(`${line}\n`);
  }).on("close", () => fake.stdin.end());
  createInterface({ input: fake.stdout }).on("line", line => {
    let message;
    try { message = JSON.parse(line); } catch { process.stdout.write(`${line}\n`); return; }
    if (message.id === "tool-request-1" && message.method === "item/tool/call") {
      const { act, key } = turn ?? { act: "finish", key: null };
      pending = { act, key };
      // The turn's own work: one file in the box, so that a finished save can be read on the host.
      if (key) writeFileSync(path.join(process.cwd(), `work-${key}.txt`), `${act}\n`);
      if (act !== "hold") Object.assign(message.params, act === "finish" ? { tool: "paperclip_finish", arguments: finish(contract) }
        : { tool: "request_human_input", arguments: act === "confirm-hold" ? confirmation(key) : question(key) });
      line = JSON.stringify(message);
    }
    process.stdout.write(`${line}\n`);
  });
}
