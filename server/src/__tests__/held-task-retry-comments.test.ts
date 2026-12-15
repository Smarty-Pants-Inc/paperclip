// Fork-only: keep real-server cases in small, independently shardable suites.
import { agents } from "@paperclipai/db";
import { expect } from "vitest";
import { describeHeldRetry, heldTest, until, withFailure } from "./held-task-retry-fixture.js";

describeHeldRetry(() => {
  heldTest("parked Retry survives a person's comment interaction during the pause", async ({ databaseUrl }) => {
    await withFailure(databaseUrl, "exit", async ({ sql, task, server, gate, waiting, hold, release, retry, read, runs, finish, succeeded }) => {
      // A new board comment is refused during Pause. Admit the comment just
      // before Pause; let the real route deliver its interaction during it.
      await sql.unsafe(`create trigger retry_release_gate before insert on activity_log
        for each row when (new.action='issue.comment_added') execute function held_retry_gate('13680445')`);
      const send = await gate(13680445);
      const parked = { status: "deferred_issue_execution", run_id: null, reason: "issue_tree_hold_active" };
      const [comment, { pause, id }] = await Promise.all([
        server.api<{ id: string }>("POST", `/issues/${task.id}/comments`, { body: "How is the review going?" }),
        waiting(13680445).then(async () => {
          const pause = await hold();
          const id = await retry();
          await finish();
          expect(await read(id)).toMatchObject(parked);
          await send();
          return { pause, id };
        }),
      ]);
      await until("comment answered during pause", async () => (await runs()).some(row => row.comment === comment.id && row.status === "succeeded"));
      expect((await runs()).filter(row => row.comment === comment.id)).toMatchObject([
        { interaction: true, hold_id: pause.id, actor: "local-board", retry: null },
      ]);
      expect(await read(id)).toMatchObject(parked);
      await release(pause, true);
      const rows = await succeeded(id);
      expect(rows.filter(row => row.reason !== "issue_disposition_repair")).toHaveLength(3);
    });
  }, 150_000);

  heldTest("parked Retry survives an agent's comment interaction during the pause", async ({ databaseUrl }) => {
    await withFailure(databaseUrl, "exit", async ({ db, sql, task, server, hold, release, retry, read, runs, finish, succeeded }) => {
      // Unlike the board composer, another agent may post during Pause.
      // Use its own live run so the HTTP route checks the real attribution.
      const script = `
        fetch('http://127.0.0.1:${server.port}/api/issues/${task.id}/comments', {
          method: 'POST', headers: { 'Content-Type': 'application/json', Authorization: 'Bearer ' + process.env.PAPERCLIP_API_KEY,
            'X-Paperclip-Run-Id': process.env.PAPERCLIP_RUN_ID },
          body: JSON.stringify({ body: 'How is the review going?' })
        }).then(async response => {
          const result = await response.json();
          if (!response.ok) throw new Error(response.status + ': ' + result.error);
          console.log('submitted', result.id);
        });`;
      const [author] = await db.insert(agents).values({ companyId: task.companyId, name: "Reviewer", adapterType: "process",
        status: "idle", lifecycleState: "ready", adapterConfig: { command: process.execPath, args: ["-e", script], cwd: process.cwd() },
        runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } } }).returning();
      const pause = await hold();
      const id = await retry();
      await finish();
      const parked = { status: "deferred_issue_execution", run_id: null, reason: "issue_tree_hold_active" };
      expect(await read(id)).toMatchObject(parked);
      const posting = await server.api<{ id: string }>("POST", `/agents/${author!.id}/heartbeat/invoke`, {});
      const authorRun = async () => (await sql`select status, error_code from heartbeat_runs where id=${posting.id}`)[0]!;
      await until("agent comment posted", async () => ["failed", "succeeded", "cancelled"].includes((await authorRun()).status));
      expect(await authorRun()).toMatchObject({ status: "succeeded" });
      const comments = await sql`select id from issue_comments where issue_id=${task.id}
        and created_by_run_id=${posting.id} and author_agent_id=${author!.id}`;
      expect(comments).toHaveLength(1);
      const commentId = comments[0]!.id;
      await until("agent comment answered during pause", async () => (await runs()).some(row => row.comment === commentId && row.status === "succeeded"));
      expect((await runs()).filter(row => row.comment === commentId)).toMatchObject([
        { interaction: true, hold_id: pause.id, retry: null },
      ]);
      expect(await read(id)).toMatchObject(parked);
      await release(pause, true);
      const rows = await succeeded(id);
      expect(rows.filter(row => row.reason !== "issue_disposition_repair")).toHaveLength(3);
    });
  }, 150_000);
});
