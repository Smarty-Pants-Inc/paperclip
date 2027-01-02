import { randomBytes, randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { expect, it } from "vitest";
import { issues } from "@paperclipai/db";
import { startRunEventCopyFixture } from "./helpers/run-event-copies.fork.js";

it("checks the writing key and all live servers before each event command, even when both keys can read", async () => {
  const old = randomBytes(32);
  const f = await startRunEventCopyFixture(true, undefined, old, false);
  try {
    const nextKey = randomBytes(32).toString("hex");
    const first = await f.startServer({ PAPERCLIP_SECRETS_MASTER_KEY_READ_ONLY: nextKey });
    const owner = await f.company(), issueId = randomUUID();
    await f.db.insert(issues).values({ id: issueId, companyId: owner.companyId, title: "Closed task", status: "done" });
    const make = () => f.finishedRun(owner, [
      { seq: 1, eventType: "turn.submitted", message: "start" },
      { seq: 2, eventType: "run.performance.span", payload: { outcome: "ok" } },
      { seq: 3, eventType: "item.completed", message: "answer" },
    ], { issueId });
    const a = await make(), b = await make(), c = await make();
    expect((await f.copy()).summary).toMatchObject({ copied: 3 });
    const proof = await f.archiveCheck(owner.companyId, a, b);
    const shorten = (id: string) => ["shorten", owner.companyId, id, "--days", "3", "--archive-check", proof, "--apply"];
    const putBack = ["put-back", owner.companyId, a];
    const command = "run-event-copy.ts";
    const compare = "restore-run-event-copies.ts";
    expect((await f.command(command, shorten(a)).done).code).toBe(0);
    const before = await f.rowTexts(b);
    const next = { PAPERCLIP_SECRETS_MASTER_KEY: nextKey,
      PAPERCLIP_SECRETS_MASTER_KEY_READ_ONLY: old.toString("hex") };
    const second = await f.startServer(next);
    const d = await make(), copy = ["copy", owner.companyId, d];
    const snapshot = async () => ({
      notes: await f.db.execute(sql`select * from heartbeat_run_event_copies order by run_id`),
      marks: await f.db.execute(sql`select * from heartbeat_run_event_shortenings order by run_id`),
      events: await Promise.all([a, b, c, d].map(f.rowTexts)),
      objects: f.objects.requestsFor("/run-event-copies/"),
    });
    const refuse = async (env: Record<string, string>, reason: string) => {
      const original = await snapshot();
      for (const args of [copy, shorten(b), putBack, null]) {
        const out = await f.command(args ? command : compare, args ?? [c], env).done;
        expect(out.code).toBe(1);
        expect(out.summary).toMatchObject({ reason });
      }
      const after = await snapshot();
      for (const key of Object.keys(original) as Array<keyof typeof original>) {
        expect(JSON.stringify(after[key]) === JSON.stringify(original[key]), key).toBe(true);
      }
    };
    await refuse(next, "server_key_mismatch");
    await first.stop();
    await refuse({}, "master_key_unverified");
    // A pre-registration server sleeping between requests still has a connection.
    const idle = await f.db.$client.reserve();
    try {
      await idle`select set_config('application_name', ${"paperclip:" + randomUUID()}, false)`;
      await refuse(next, "server_key_mismatch");
    } finally {
      await idle`reset application_name`;
      idle.release();
    }
    expect((await f.command(compare, [c], next).done).summary).toMatchObject({ equal: true });
    expect((await f.command(command, copy, next).done).summary).toMatchObject({ copied: 1 });
    expect((await f.command(command, shorten(b), next).done).code).toBe(0);
    expect((await f.command(command, putBack, next).done).code).toBe(0);
    expect((await f.command(command, ["put-back", owner.companyId, b], next).done).code).toBe(0);
    expect(await f.rowTexts(b)).toEqual(before);
    await second.stop();
  } finally { old.fill(0); await f.close(); }
}, 300_000);
