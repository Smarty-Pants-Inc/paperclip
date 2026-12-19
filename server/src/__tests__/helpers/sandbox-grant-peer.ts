// Process A owns writes. Only the disposable test database, never a configured database, is in scope.
import { randomBytes, randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { companySecretBindings, createDb, environments } from "@paperclipai/db";
import { cacheInvalidationBus, type PeerCacheInvalidationEnvelope } from "../../services/cache-invalidation-bus.js";
import { secretService } from "../../services/secrets.js";

export type GrantWrite =
  | { kind: "rotate" | "unbind"; companyId: string; secretId: string; environmentId: string }
  | { kind: "change"; environmentId: string }
  | { kind: "transport"; enabled: boolean }
  | { kind: "stop" };
export type GrantReply = { pid: number; events: PeerCacheInvalidationEnvelope[]; failed?: boolean };

if (!process.send || !process.env.SANDBOX_GRANT_TEST_DB) throw new Error("This fixture needs its parent process");
const db = createDb(process.env.SANDBOX_GRANT_TEST_DB);
const secrets = secretService(db);
const events: PeerCacheInvalidationEnvelope[] = [];
// Use the real publisher and deliver the actual envelopes over child-process IPC. The receiving
// test can withhold a delivery. This does not claim that a deployed peer transport is attached.
const transport = { localBootId: randomUUID(), broadcast(event: PeerCacheInvalidationEnvelope) {
  if (event.scope === "company_secrets") events.push(event);
} };
const reply = (failed = false) => process.send!({ pid: process.pid, events: events.splice(0), failed } satisfies GrantReply);
process.on("disconnect", () => process.exit(0));
process.on("message", async (request: GrantWrite) => {
  try {
    if (request.kind === "stop") {
      cacheInvalidationBus.detachPeerTransport();
      await db.$client.end();
      process.disconnect();
      return;
    }
    if (request.kind === "transport") {
      if (request.enabled) cacheInvalidationBus.attachPeerTransport(transport);
      else cacheInvalidationBus.detachPeerTransport();
    } else if (request.kind === "change") {
      // This writer registers the sandbox hooks. The secret-only writer needs no sandbox.
      const { environmentRuntimeService } = await import("../../services/environment-runtime.js");
      environmentRuntimeService(db);
      const rows = await db.update(environments).set({ config: { provider: "grant-test", image: "second" } })
        .where(eq(environments.id, request.environmentId)).returning({ id: environments.id });
      if (rows.length !== 1) throw new Error("Environment missing");
    } else if (request.kind === "rotate") {
      await secrets.rotate(request.secretId, { value: randomBytes(32).toString("hex") });
    } else {
      const rows = await db.delete(companySecretBindings).where(and(eq(companySecretBindings.companyId, request.companyId),
        eq(companySecretBindings.targetId, request.environmentId), eq(companySecretBindings.secretId, request.secretId)))
        .returning({ id: companySecretBindings.id });
      if (rows.length !== 1) throw new Error("Binding missing");
    }
    reply();
  } catch { reply(true); }
});
reply();
