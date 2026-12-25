import { eq } from "drizzle-orm";
import { describe, expect, it } from "vitest";
import { toolConnections } from "@paperclipai/db";
import { toolAccessService } from "../services/tool-access.js";
import { settingsChangeFixture, support, toldAbout } from "./helpers/settings-change-conversation.fork.js";

/** A connection's own config is no part of what a kept conversation is compared with. */
describe.skipIf(!support.supported)("a connection marked as repeatable between two turns", () => {
  const { seed, expectStarted } = settingsChangeFixture();

  it.each([false, true])("leaves the conversation as it is (its program kept warm: %s)", async warm => {
    const t = await seed({ warm });
    const app = await t.connectApp("Notes", null);
    const first = await t.run();
    expectStarted(first, t.first);
    const [saved] = await t.db.select().from(toolConnections).where(eq(toolConnections.id, app.connection.id));
    await toolAccessService(t.db).updateConnection(app.connection.id, { config: { ...saved!.config, repeatableWrites: true } });
    const second = await t.run();
    expect(second.row, JSON.stringify([second.row.error, second.row.errorCode])).toMatchObject({ status: "succeeded" });
    expect(second.session?.resetReasons).toEqual([]);
    expect(second.session).toMatchObject({ reset: false, taskSessionReused: true });
    expect(second.row.nativeSessionId).toBe(first.row.nativeSessionId);
    expect(second.turn!.how).not.toBe("opened");
    expect(toldAbout(second)).toBeNull();
    const [marked] = await t.db.select().from(toolConnections).where(eq(toolConnections.id, app.connection.id));
    expect(marked!.config).toEqual({ ...saved!.config, repeatableWrites: true });
  }, 120_000);
});
