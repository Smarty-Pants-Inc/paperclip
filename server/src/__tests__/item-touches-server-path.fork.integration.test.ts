import { afterAll, beforeAll, describe, expect } from "vitest";
import { existsSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import path from "node:path";
import { eq, sql } from "drizzle-orm";
import { agents, nativeRunFinalizations } from "@paperclipai/db";
import { defaultCapabilityRunnerdBinary } from "../vendor/paperclip-runner/index.js";
import { fakeCodexAppServer, realProcessIt } from "./helpers/native-restart.js";
import { startServer, terminal, until, type Server } from "./helpers/real-server.fork.js";

// Fork. The real server as its own process, the real runner daemon and the repository's Codex protocol fixture as the
// program. A run on Codex is never refused for a card that does not say what it touches: it may have kept the tool list of an
// older conversation. What counts is the program of the run, not the one the agent is saved with: an account pool, or a
// setting of the task, can make it another. Pi itself is shown by the conversation across an update (see the notes).
describe("a Codex run asks without saying what its card touches, on the real server (fork)", () => {
  let server: Server | undefined;
  beforeAll(async () => {
    if (existsSync(defaultCapabilityRunnerdBinary()) && existsSync(fakeCodexAppServer)) server = await startServer();
  }, 600_000);
  afterAll(async () => { await server?.stop(); }, 120_000);

  /** Avery's task: the program reads the tool list, asks for a confirmation without `touches`, and ends its turn when the card is there. */
  async function asksOnTask(name: string, whileItStarts?: () => Promise<unknown>) {
    const { avery, companyId, agents: { perTurn }, providerDir, db } = server!;
    const log = path.join(providerDir, `${name}.jsonl`), options = path.join(providerDir, "OPTIONS");
    writeFileSync(options, ["--request-log", log, "--repair-first-task-confirmation"].join("\n"));
    const taskId = (await avery("create task", "POST", `/api/companies/${companyId}/issues`, { title: `Prepare the launch (${name})`, description: "Ask before you start.",
      assigneeAgentId: perTurn, status: "todo" })).id as string;
    if (whileItStarts) {
      // The run is made and its program is chosen. The runner's start waits for the run's coordinator row, which this holds.
      const runId = await until("the run's coordinator row", async () => (await db.select({ id: nativeRunFinalizations.runId }).from(nativeRunFinalizations)
        .where(eq(nativeRunFinalizations.issueId, taskId)))[0]?.id, 60_000, 5);
      await db.transaction(async tx => {
        await tx.select({ id: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)).for("update");
        await whileItStarts();
      });
    }
    await until("the run to end", async () => (await avery<Array<{ status: string }>>("list task runs", "GET", `/api/issues/${taskId}/runs`))
      .some(({ status }) => terminal.includes(status)));
    const cards = await avery<Array<{ kind: string; status: string; touches?: unknown }>>("list cards", "GET", `/api/issues/${taskId}/interactions`);
    rmSync(options);
    const started = readFileSync(log, "utf8").split("\n").filter(Boolean).map(line => JSON.parse(line)).find(({ method }) => method === "thread/start");
    const tool = (called: string) => started.params.dynamicTools.find(({ name: known }: { name: string }) => known === called);
    const { inputSchema } = tool("request_human_input");
    return { cards: cards.map(({ kind, status, touches }) => ({ kind, status, touches })), offered: inputSchema.properties.touches?.items?.enum ?? null,
      required: inputSchema.required.includes("touches"), savedAsPi: "reasoningLevel" in (tool("hire_agent")?.inputSchema.properties ?? {}) };
  }
  const expected = { cards: [{ kind: "request_confirmation", status: "pending", touches: null }],
    offered: ["money", "words_leaving_the_org", "access", "deleting", "none_of_these"], required: false };

  realProcessIt("an agent on Codex: the card is made at its call, with no mark", async () => {
    expect(await asksOnTask("codex")).toEqual({ ...expected, savedAsPi: false });
  }, 300_000);

  realProcessIt("a run on Codex of an agent that is saved as Pi: the same", async () => {
    const { db, agents: { perTurn } } = server!;
    const saved = await asksOnTask("saved-as-pi", () => db.update(agents)
      .set({ adapterConfig: sql`${agents.adapterConfig} || '{"provider":"pi_rpc","model":"anthropic/made-up-model"}'::jsonb` }).where(eq(agents.id, perTurn)));
    expect(saved).toEqual({ ...expected, savedAsPi: true });
  }, 300_000);
});
