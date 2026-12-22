import { afterAll, beforeAll, describe, expect } from "vitest";
import { existsSync, rmSync, writeFileSync } from "node:fs";
import path from "node:path";
import { asc, eq } from "drizzle-orm";
import { statusDecisions } from "@paperclipai/db";
import { defaultCapabilityRunnerdBinary } from "../vendor/paperclip-runner/index.js";
import { fakeCodexAppServer, realProcessIt } from "./helpers/native-restart.js";
import { startServer, terminal, until, type Server } from "./helpers/real-server.fork.js";

// Fork. A person blocks a task while its run is still working. The run then ends and reports Done. The person's block
// stays, with their own words, and no run starts until a person moves the task on. Driven through the real server's HTTP
// routes, with the real runner daemon and the deterministic Codex fixture. Where the block lands is read, not timed: the
// provider reports that its turn waits to end, the block is saved, and only then may the turn end.

const block = { status: "blocked", unblockDescriptor: { owner: "board", action: "Wait for the legal review of the report." } };

type Change = (issueId: string, server: Server) => Promise<unknown>;

/** One task and its first run; `change` is what people do to the task while that run still works. */
async function changeDuringRun(server: Server, change: Change) {
  const { avery, db, companyId, agents, providerDir, providerLog } = server;
  const gate = path.join(providerDir, "GATE");
  writeFileSync(gate, "");
  const logBefore = providerLog().length;
  const issueId = (await avery("create task", "POST", `/api/companies/${companyId}/issues`, { title: "Check the March report",
    description: "Read the made-up March report.", assigneeAgentId: agents.perTurn, status: "todo" })).id as string;
  const runs = () => avery<Array<{ runId: string; status: string }>>("list task runs", "GET", `/api/issues/${issueId}/runs`);
  const issue = () => avery("read task", "GET", `/api/issues/${issueId}`);
  const reasons = async () => (await db.select({ reason: statusDecisions.reasonCode, to: statusDecisions.toStatus }).from(statusDecisions)
    .where(eq(statusDecisions.issueId, issueId)).orderBy(asc(statusDecisions.createdAt))).map(row => `${row.reason}>${row.to}`);
  try {
    await until("the run's turn to reach its end", async () => providerLog().slice(logBefore).includes("waits to end its turn"));
    await change(issueId, server);
  } finally {
    rmSync(gate, { force: true });
  }
  // The run's result is settled once a decision that is not about its saved work exists.
  const settled = (count: number) => until("the run's result to settle", async () => {
    const done = (await reasons()).filter(reason => !reason.startsWith("finalization_failed_claim_preserved"));
    return done.length >= count && (await runs()).every(run => terminal.includes(run.status)) ? done : null;
  }, 240_000);
  return { issueId, issue, runs, settled };
}

describe("a person's block during a run stays when the run ends, on the real server (fork)", () => {
  let server: Server | null = null;
  beforeAll(async () => {
    if (existsSync(defaultCapabilityRunnerdBinary()) && existsSync(fakeCodexAppServer)) server = await startServer();
  }, 600_000);
  afterAll(async () => { await server?.stop(); }, 120_000);

  realProcessIt("keeps the person's block and words, starts no run, and finishes once a person moves the task on", async () => {
    const task = await changeDuringRun(server!, (issueId, { avery }) => avery("block task", "PATCH", `/api/issues/${issueId}`, block));
    const decisions = await task.settled(1);
    process.stdout.write(`OBS ${JSON.stringify({ decisions, status: (await task.issue()).status, runs: (await task.runs()).length })}\n`);
    expect(await task.issue()).toMatchObject(block);
    expect(decisions).toEqual(["person_block_preserved>blocked"]);
    expect(await task.runs()).toHaveLength(1);

    await server!.avery("move the task on", "PATCH", `/api/issues/${task.issueId}`, { status: "todo" });
    expect((await task.settled(2)).at(-1)).toBe("completion_claim_policy_accepted>done");
    expect(await task.issue()).toMatchObject({ status: "done" });
    expect(await task.runs()).toHaveLength(2);
  }, 900_000);

  realProcessIt("keeps the reference history of an edit that also blocks the task", async () => {
    const { avery, companyId } = server!;
    const other = await avery("create task", "POST", `/api/companies/${companyId}/issues`, { title: "Legal review", status: "backlog" });
    const task = await avery("create task", "POST", `/api/companies/${companyId}/issues`, { title: "Report", status: "backlog" });
    await avery("block task", "PATCH", `/api/issues/${task.id}`, { ...block, description: `Waits for ${other.identifier}.` });
    const rows = (await avery<Array<{ action: string; details: Record<string, any> | null }>>("read activity", "GET",
      `/api/issues/${task.id}/activity`)).filter(row => row.action === "issue.updated");
    expect(rows.filter(row => row.details?._previous?.status).map(row => row.details!.status)).toEqual(["blocked"]);
    expect(rows.flatMap(row => row.details?.addedReferencedIssues ?? []).map(issue => issue.id)).toEqual([other.id]);
  }, 120_000);

  realProcessIt("control: a task nobody blocks, and one whose block a person takes back, still finish", async () => {
    const plain = await changeDuringRun(server!, async () => {});
    expect((await plain.settled(1)).at(-1)).toBe("completion_claim_policy_accepted>done");
    expect(await plain.issue()).toMatchObject({ status: "done" });

    const takenBack = await changeDuringRun(server!, async (issueId, { avery }) => {
      await avery("block task", "PATCH", `/api/issues/${issueId}`, block);
      await avery("take the block back", "PATCH", `/api/issues/${issueId}`, { status: "in_progress" });
    });
    await takenBack.settled(1);
    expect(await takenBack.issue()).toMatchObject({ status: "done" });
  }, 900_000);
});
