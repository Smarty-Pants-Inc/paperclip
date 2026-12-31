import { createServer } from "node:http";
import { and, eq } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";
import { issueService } from "../../services/issues.js";

// The process must finish its own disposable task. Merely printing "done"
// leaves it open and causes a separate disposition-repair run.
export async function startMonitorWorker(db: Db) {
  const finish = createServer(async (req, res) => {
    try {
      const runId = req.url!.slice(1);
      const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.id, runId),
        eq(heartbeatRuns.status, "running")));
      const issueId = run?.contextSnapshot?.issueId;
      if (req.method !== "POST" || !run || typeof issueId !== "string" || run.contextSnapshot?.wakeReason !== "issue_monitor_due")
        throw Error("Not an active monitor run");
      await issueService(db).update(issueId, { status: "done", actorAgentId: run.agentId, actorRunId: runId });
      res.end("done");
    } catch (error) {
      res.writeHead(400).end(String(error));
    }
  });
  await new Promise<void>(resolve => finish.listen(0, "127.0.0.1", resolve));
  const address = finish.address();
  if (!address || typeof address === "string") throw Error("Expected a local port");
  const worker = `fetch("http://127.0.0.1:${address.port}/" + process.env.PAPERCLIP_RUN_ID, { method: "POST" })
    .then(async res => { if (!res.ok) throw Error(await res.text()); })`;
  return { worker, close: () => finish.close() };
}
