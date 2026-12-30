import { afterAll, beforeAll, describe, expect, vi } from "vitest";
import { randomUUID } from "node:crypto";
import { chmodSync, existsSync, writeFileSync } from "node:fs";
import path from "node:path";
import { and, asc, eq } from "drizzle-orm";
import { heartbeatRunEvents } from "@paperclipai/db";
import { defaultCapabilityRunnerdBinary } from "../vendor/paperclip-runner/index.js";
import { fakeCodexAppServer, realProcessIt } from "./helpers/native-restart.js";
import { startServer, terminal, until, type Server } from "./helpers/real-server.fork.js";

// Fork. A server that joins streamed text (PAPERCLIP_RUN_EVENT_COALESCE_MS) does so in the runs of tasks, not in chats:
// whoever has a chat open reads each piece when it is written. The real server, its HTTP routes, the real Runner, and the
// repository's Codex fixture behind a command that writes one sentence in 40 pieces, 25 ms apart.

const pieces = Array.from({ length: 40 }, (_, index) => `piece ${index} `);

function writeStreamingProvider(command: string, state: string) {
  writeFileSync(command, `#!${process.execPath}
const { spawn } = require("node:child_process");
const { createInterface } = require("node:readline");
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ["--state-file", ${JSON.stringify(state)}, "--durable-turn-ids", ...process.argv.slice(2)],
  { stdio: ["pipe", "pipe", "inherit"] });
process.stdin.pipe(child.stdin);
const send = frame => process.stdout.write(JSON.stringify(frame) + "\\n");
let written = Promise.resolve();
createInterface({ input: child.stdout }).on("line", line => { written = written.then(async () => {
  process.stdout.write(line + "\\n");
  const frame = JSON.parse(line);
  if (frame.method !== "turn/started") return;
  const { threadId, turn: { id: turnId } } = frame.params;
  const item = { id: "sentence", type: "agentMessage", phase: "commentary" };
  send({ method: "item/started", params: { threadId, turnId, item: { ...item, text: "" } } });
  for (const delta of ${JSON.stringify(pieces)}) {
    send({ method: "item/agentMessage/delta", params: { threadId, turnId, itemId: item.id, delta } });
    await new Promise(resolve => setTimeout(resolve, 25));
  }
  send({ method: "item/completed", params: { threadId, turnId, item: { ...item, text: ${JSON.stringify(pieces.join(""))} } } });
}); });
child.on("exit", code => { void written.then(() => process.exit(code ?? 0)); });
`);
  chmodSync(command, 0o755);
}

describe("streamed text is joined in tasks, not in chats, on the real server (fork)", () => {
  let server: Server | null = null;
  beforeAll(async () => {
    if (!existsSync(defaultCapabilityRunnerdBinary()) || !existsSync(fakeCodexAppServer)) return;
    vi.stubEnv("PAPERCLIP_RUN_EVENT_COALESCE_MS", "200");
    server = await startServer();
    writeStreamingProvider(path.join(server.providerDir, "codex"), path.join(server.providerDir, "streaming.json"));
  }, 600_000);
  afterAll(async () => { vi.unstubAllEnvs(); await server?.stop(); }, 120_000);

  /** The pieces of the sentence as the task's first finished run saved them, in order. */
  async function streamed(issueId: string): Promise<string[]> {
    const { avery, db } = server!;
    const run = await until("the run to finish", async () => (await avery<Array<{ runId: string; status: string }>>("list runs", "GET",
      `/api/issues/${issueId}/runs`)).find(row => terminal.includes(row.status)));
    const rows = await db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.runId, run.runId), eq(heartbeatRunEvents.eventType, "item.delta"))).orderBy(asc(heartbeatRunEvents.seq));
    return rows.map(row => (row.payload as { prpEvent: { itemId: string; payload: { text: string } } }).prpEvent)
      .filter(event => event.itemId === "sentence").map(event => event.payload.text);
  }

  realProcessIt("sends each piece of a chat's answer by itself, and joins those of a task", async () => {
    const { avery, companyId, agents } = server!;
    const chat = await avery("open chat", "POST", `/api/companies/${companyId}/chats/${agents.warm}`);
    await avery("write in chat", "POST", `/api/issues/${chat.id}/comments`, { body: "Say one sentence.", clientRequestId: randomUUID() });
    const task = await avery("create task", "POST", `/api/companies/${companyId}/issues`, { title: "Write one sentence",
      description: "One made-up sentence.", assigneeAgentId: agents.perTurn, status: "todo" });
    const [inChat, inTask] = await Promise.all([streamed(chat.id), streamed(task.id)]);
    process.stdout.write(`OBS ${JSON.stringify({ chat: inChat.length, task: inTask.length })}\n`);
    expect(inTask.join("")).toBe(pieces.join(""));
    expect(inTask.length).toBeLessThan(pieces.length / 2);
    expect(inChat).toEqual(pieces);
  }, 300_000);
});
