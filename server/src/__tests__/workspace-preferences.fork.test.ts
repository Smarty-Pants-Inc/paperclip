// test-budget:allow-standalone-db: fork-only case for a server default; the owning suite, workspace-preferences.test.ts, stays byte-equal to upstream.
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { createDb } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { workspacePreferenceService } from "../services/workspace-preferences.js";

// Fork-only case; workspace-preferences.test.ts stays byte-equal to upstream paperclipai/paperclip.
// The database setup is copied from that file.

const support = await getEmbeddedPostgresTestSupport();
if (!support.supported) console.warn(`Workspace preference database tests unavailable: ${support.reason}`);

(support.supported ? describe : describe.skip)("personal workspace preferences", () => {
  let db: ReturnType<typeof createDb>;
  let temp: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temp = await startEmbeddedPostgresTestDatabase("paperclip-workspace-preferences-fork-");
    db = createDb(temp.connectionString);
  }, 30_000);
  afterAll(async () => { await temp?.cleanup(); });

  it("carries this server's default for Show reasoning beside the person's own choices", async () => {
    const userId = randomUUID();
    vi.stubEnv("PAPERCLIP_SETTING_DEFAULTS", '{"reasoningDisplayDefault":"folded"}');
    try {
      expect(await workspacePreferenceService(db).get(userId)).toMatchObject({ reasoningDisplayDefault: "folded" });
    } finally { vi.unstubAllEnvs(); }
    expect(await workspacePreferenceService(db).get(userId)).not.toHaveProperty("reasoningDisplayDefault");
  });
});
