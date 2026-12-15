import { createDb } from "@paperclipai/db";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { continuationCauseIsSystemOwned, continuationCauseIsSystemOwnedSql } from "./continuation-cause.js";

const support = await getEmbeddedPostgresTestSupport();

// A run recorded before the Pi history restore refusal was typed (native_session_interrupted, its
// error carrying the driver's words) must never auto-continue, or the automatic continuation starts
// the conversation fresh on a new box.
const REFUSED = "native_session_recovery_failed: Codex thread/resume failed: pi_startup_refused: pi_history_restore_refused: "
  + "this conversation's saved history could not be restored on this machine (cause: pi_history_restore_response_403); "
  + "it was not replaced by a new conversation";

describe.skipIf(!support.supported)("a restore refusal is never a system-owned continuation cause", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("continuation-restore-refusal-");
    db = createDb(database.connectionString);
  }, 60_000);
  afterAll(async () => {
    await db?.$client.end();
    await database?.cleanup();
  });

  async function ownedInSql(error: string) {
    const result = await db.execute(sql`select ${continuationCauseIsSystemOwnedSql("r")} as owned
      from (values ('failed', 'native_session_interrupted', ${error}, null::jsonb)) as r(status, error_code, error, runner_profile_json)`);
    return (result as unknown as { rows?: Array<{ owned: boolean }> }).rows?.[0]?.owned
      ?? (result as unknown as Array<{ owned: boolean }>)[0]?.owned;
  }

  it("by its words, in the run row and in SQL", async () => {
    const run = { status: "failed", errorCode: "native_session_interrupted", error: REFUSED, runnerProfileJson: null };
    expect(continuationCauseIsSystemOwned(run)).toBe(false);
    expect(await ownedInSql(REFUSED)).toBe(false);
  });

  it("keeps an ordinary interruption system-owned", async () => {
    const run = { status: "failed", errorCode: "native_session_interrupted", error: "runnerd exited while waiting for session.start",
      runnerProfileJson: null };
    expect(continuationCauseIsSystemOwned(run)).toBe(true);
    expect(await ownedInSql(run.error)).toBe(true);
  });
});
