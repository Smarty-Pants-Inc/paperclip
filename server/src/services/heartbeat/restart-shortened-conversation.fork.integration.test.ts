import { randomBytes } from "node:crypto";
import { sql } from "drizzle-orm";
import { beforeEach, expect, vi } from "vitest";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { useRestartRecovery } from "../../__tests__/helpers/restart-recovery.js";
import { startRunEventCopyFixture, type RunEventCopyFixture } from "../../__tests__/helpers/run-event-copies.fork.js";
import { issueService } from "../issues.js";

describeEmbeddedPostgres("continuation without event storage", () => {
  const key = randomBytes(32);
  beforeEach(() => { vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", key.toString("hex")); });
  const box = useRestartRecovery();

  realProcessIt.each([3, 14])("resumes and retries with the store down after shortening the last two turns at %i days", async days => {
    const { db, companyId, agentId, owner, heartbeat } = box.current();
    let fixture: RunEventCopyFixture | undefined;
    const open = async (issueId: string) => {
      await issueService(db).update(issueId, { companyGuard: companyId, actorUserId: owner, status: "in_progress" });
      await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", manualUserWake: true,
        reason: "manual", requestedByActorType: "user", requestedByActorId: owner, payload: { issueId, taskId: issueId } });
      await box.drain();
    };
    let requests: string[] = [];
    try {
      const interrupted = await box.interrupted({ actor: owner, writer: owner, owned: true, async afterFirst(issueId, url) {
        await open(issueId);
        const history = await box.runs(issueId);
        expect(history.map(r => r.status)).toEqual(["succeeded", "succeeded"]);
        expect(history[1]!.nativeSessionId).toBe(history[0]!.nativeSessionId);
        const f = fixture = await startRunEventCopyFixture(true, url, key);
        // The clock has moved forward. Include a droppable span on both
        // real turns, even on configurations with performance logging off.
        await db.execute(sql`update issues set status='done', checkout_run_id=null, execution_run_id=null where id=${issueId}`);
        for (const { id } of history) {
          await db.execute(sql`with aged as (update heartbeat_runs set created_at=created_at-make_interval(days=>${days}::int),
            started_at=started_at-make_interval(days=>${days}::int), finished_at=finished_at-make_interval(days=>${days}::int),
            next_event_seq=next_event_seq+1 where id=${id} returning *)
            insert into heartbeat_run_events(company_id,run_id,agent_id,seq,event_type,payload)
              select company_id,id,agent_id,next_event_seq-1,'run.performance.span','{"outcome":"ok"}' from aged`);
          expect((await f.copy(companyId, id)).summary).toMatchObject({ copied: 1 });
        }
        const ids = history.map(r => r.id);
        const proof = await f.archiveCheck(companyId, ...ids);
        expect((await f.command("run-event-copy.ts", ["shorten", companyId, ...ids, "--days", String(days), "--archive-check", proof, "--apply"]).done).summary)
          .toMatchObject({ results: [{ outcome: "shortened" }, { outcome: "shortened" }] });
        expect(await db.execute(sql`select 1 from heartbeat_run_event_shortenings where company_id=${companyId}`)).toHaveLength(2);
        vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "s3");
        vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", f.objects.endpoint);
        vi.stubEnv("PAPERCLIP_STORAGE_S3_BUCKET", "run-event-copies");
        vi.stubEnv("PAPERCLIP_STORAGE_S3_PREFIX", "main");
        vi.stubEnv("PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE", "true");
        vi.stubEnv("AWS_EC2_METADATA_DISABLED", "true");
        vi.stubEnv("AWS_ACCESS_KEY_ID", "fixture-access-key");
        vi.stubEnv("AWS_SECRET_ACCESS_KEY", "fixture-secret-key");
        requests = f.objects.requestsFor("run-event-copies/");
        f.objects.refuse({ method: "GET", matches: key => key.includes("run-event-copies/") });
        await open(issueId);
        expect((await box.runs(issueId)).at(-1)).toMatchObject({ status: "succeeded", nativeSessionId: history[0]!.nativeSessionId });
      } });
      await box.retry(interrupted.runId, owner);
      await box.drain();
      const all = await box.runs(interrupted.issueId);
      expect(all.map(r => r.status)).toEqual(["succeeded", "succeeded", "succeeded", "failed", "succeeded"]);
      expect(all.at(-1)!.nativeSessionId).toBe(all[0]!.nativeSessionId);
      expect(await box.opens()).toEqual(["start", "resume", "resume", "resume"].map(op => `thread/${op}:thread-${all[0]!.nativeSessionId}`));
      expect(fixture!.objects.requestsFor("run-event-copies/")).toEqual(requests);
    } finally { vi.unstubAllEnvs(); await fixture?.close(); }
  }, 240_000);
});
