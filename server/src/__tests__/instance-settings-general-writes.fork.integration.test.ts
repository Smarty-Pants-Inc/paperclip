// test-budget:allow-standalone-db: two connections stand for two server processes that write the one settings row.
import { randomUUID } from "node:crypto";
import { createDb, instanceSettings } from "@paperclipai/db";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { instanceSettingsService } from "../services/instance-settings.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();

(support.supported ? describe : describe.skip)("general settings written by two server processes at once", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let first: ReturnType<typeof createDb>, second: ReturnType<typeof createDb>, observer: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase(`general-settings-${randomUUID()}`);
    [first, second, observer] = [createDb(database.connectionString), createDb(database.connectionString), createDb(database.connectionString)];
  });
  afterAll(async () => { await database?.cleanup(); });

  it("keeps both changes", async () => {
    await instanceSettingsService(first).updateGeneral({ censorUsernameInLogs: false, feedbackDataSharingPreference: "prompt" });
    let release!: () => void;
    const released = new Promise<void>(resolve => { release = resolve; });
    let held!: () => void;
    const holding = new Promise<void>(resolve => { held = resolve; });
    // Another transaction holds the row until both writes wait for it, so they overlap every time.
    const holder = observer.transaction(async tx => {
      await tx.select().from(instanceSettings).for("update");
      held();
      await released;
    });
    await holding;
    const writes = Promise.all([
      instanceSettingsService(first).updateGeneral({ censorUsernameInLogs: true }),
      instanceSettingsService(second).updateGeneral({ feedbackDataSharingPreference: "not_allowed" }),
    ]);
    try {
      await vi.waitFor(async () => {
        const [row] = await observer.execute<{ waiting: number }>(sql`select count(*)::int as waiting from pg_stat_activity
          where datname = current_database() and wait_event_type = 'Lock'`);
        expect(row!.waiting).toBe(2);
      }, { timeout: 20_000, interval: 25 });
    } finally { release(); }
    await holder;
    await writes;
    expect((await instanceSettingsService(observer).getReadOnly())!.general).toMatchObject({ censorUsernameInLogs: true, feedbackDataSharingPreference: "not_allowed" });
  });
});
