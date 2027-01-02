import { randomBytes, randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { readFile, readdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { sql } from "drizzle-orm";
import { expect, it } from "vitest";
import { issues } from "@paperclipai/db";
import { startRunEventCopyFixture } from "./helpers/run-event-copies.fork.js";

it("uses the server's config-only key and refuses all four commands before touching the store or any run with an unproven key", async () => {
  const f = await startRunEventCopyFixture(true, undefined, undefined, false);
  try {
    const server = await f.startServer({ PAPERCLIP_SECRETS_MASTER_KEY: undefined,
      PAPERCLIP_SECRETS_MASTER_KEY_READ_ONLY: randomBytes(32).toString("hex") });
    const env = { PAPERCLIP_SECRETS_MASTER_KEY: undefined, PAPERCLIP_HOME: server.home,
      PAPERCLIP_CONFIG: join(server.home, "config.json"), PAPERCLIP_INSTANCE_ID: "event-copy-test" };
    const keys = async () => (await readdir(server.home, { recursive: true })).filter(name => name.endsWith("master.key"));
    const owner = await f.company(), issueId = randomUUID();
    await f.db.insert(issues).values({ id: issueId, companyId: owner.companyId, title: "Past work", status: "done" });
    const make = () => f.finishedRun(owner, [
      { seq: 1, eventType: "turn.submitted", message: "original" },
      { seq: 2, eventType: "item.delta", payload: { prpEvent: { payload: { kind: "reasoning", text: "draft" } } } },
      { seq: 3, eventType: "item.completed", message: "answer" },
    ], { issueId });
    const a = await make(), b = await make(), untouched = await make();
    const page = async () => {
      const response = await fetch(`${server.origin}/api/heartbeat-runs/${a}/events`);
      expect(response.status).toBe(200);
      return response.text();
    };
    const before = await page();
    expect(before).toContain("draft");
    const copy = (id: string) => ["copy", owner.companyId, id];
    const command = (args: string[], overrides: Record<string, string | undefined> = {}) =>
      f.command("run-event-copy.ts", args, { ...env, ...overrides }).done;
    for (const id of [a, b]) expect((await command(copy(id))).summary).toMatchObject({ copied: 1 });
    expect(await keys()).toEqual(["master.key"]);
    const proof = await f.archiveCheck(owner.companyId, a, b);
    const shorten = (id: string) => ["shorten", owner.companyId, id, "--days", "3", "--apply", "--archive-check", proof];
    const putBack = ["put-back", owner.companyId, a];
    const compare = (overrides: Record<string, string | undefined> = {}) =>
      f.command("restore-run-event-copies.ts", [b], { ...env, ...overrides }).done;
    expect((await compare()).summary).toMatchObject({ equal: true });
    expect((await command(shorten(a))).summary).toMatchObject({ results: [{ outcome: "shortened" }] });
    expect(await page()).toBe(before);

    const wrong = randomBytes(32), wrongPath = join(server.home, "other.key"), missingPath = join(server.home, "absent.key");
    await writeFile(wrongPath, wrong.toString("hex"), { mode: 0o600 });
    // A stale key can still open earlier saved states. It may not write.
    const snapshot = async () => JSON.stringify({
      notes: await f.db.execute(sql`select * from heartbeat_run_event_copies order by run_id`),
      marks: await f.db.execute(sql`select * from heartbeat_run_event_shortenings order by run_id`),
      rows: await Promise.all([a, b, untouched].map(f.rowTexts)), requests: f.objects.requestsFor(""),
    });
    const refuse = async (overrides: Record<string, string | undefined>, reason: string) => {
      const prior = await snapshot();
      for (const args of [copy(untouched), shorten(b), putBack, null]) {
        const result = args ? await command(args, overrides) : await compare(overrides);
        expect(result.code).toBe(1);
        expect(result.summary).toMatchObject({ reason });
      }
      expect((await snapshot()) === prior).toBe(true);
      expect(existsSync(missingPath)).toBe(false);
      expect((await readFile(wrongPath, "utf8")) === wrong.toString("hex")).toBe(true);
    };
    await refuse({ PAPERCLIP_SECRETS_MASTER_KEY_FILE: missingPath }, "master_key_unavailable");
    await refuse({ PAPERCLIP_SECRETS_MASTER_KEY_FILE: wrongPath }, "master_key_unverified");
    await f.db.execute(sql`update heartbeat_run_event_copies set state='waiting', started_at=now()-interval '1 hour' where run_id=${b}`);
    const state = await snapshot();
    expect((await command(copy(b), { PAPERCLIP_SECRETS_MASTER_KEY_FILE: wrongPath })).code).toBe(1);
    expect((await snapshot()) === state).toBe(true);
    expect((await command(copy(b))).summary).toMatchObject({ reused: 1 });
    expect((await command(putBack)).summary).toEqual({ restored: 3 });
    expect(await page()).toBe(before);
    expect((await command(shorten(a))).code).toBe(0);
    await f.db.execute(sql`delete from secrets_master_keys`);
    await refuse({}, "master_key_unverified");
    expect(await keys()).toEqual(["master.key"]);
  } finally { await f.close(); }
}, 300_000);
