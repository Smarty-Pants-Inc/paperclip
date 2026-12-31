import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import express from "express";
import { expect, it, vi } from "vitest";
import { agents, authUsers, companyMemberships, heartbeatRuns, principalPermissionGrants } from "@paperclipai/db";
import { suite, usePiBox } from "../../__tests__/helpers/pi-remote-box.js";
import { liveRunCallLastBoundary, withLiveRunCallAdmission } from "../../http/live-run-call-admission.js";
import { actorMiddleware } from "../../middleware/auth.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { initializeRunIdentity } from "../run-identity.js";

suite("hiring on the first return to a live Runner", () => {
  const conversation = usePiBox();
  it.each(["pi_rpc", "codex"])("uses the saved %s caller, not the active Pi runtime", async provider => {
    const box = await conversation({ born: "uploaded" });
    const { db, agentId, companyId, issueId, server, packA: pack } = box;
    const app = express();
    app.use(express.json(), actorMiddleware(db, { deploymentMode: "authenticated" }), liveRunCallLastBoundary);
    app.use("/api", agentRoutes(db));
    app.use(errorHandler);
    const listener = withLiveRunCallAdmission(server, app);
    server.on("request", listener);
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
    vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH", pack.root);
    try {
      const responsibleUserId = randomUUID();
      await db.insert(authUsers).values({ id: responsibleUserId, name: "Test owner", email: `${responsibleUserId}@example.invalid`,
        emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
      for (const [principalType, principalId] of [["agent", agentId], ["user", responsibleUserId]] as const) {
        const principal = { companyId, principalType, principalId };
        await db.insert(companyMemberships).values({ ...principal, status: "active", membershipRole: "member" }).onConflictDoNothing();
        await db.insert(principalPermissionGrants).values({ ...principal, permissionKey: "agents:create" }).onConflictDoNothing();
      }
      const inherited = { provider: "codex", model: "gpt-5.4", modelReasoningEffort: "medium" };
      const saved = provider === "pi_rpc" ? { provider, model: "example/first", piRpcThinkingLevel: "low" } : inherited;
      await db.update(agents).set({ adapterConfig: saved }).where(eq(agents.id, agentId));
      const beforeRun = async (runId: string) => {
        await db.update(heartbeatRuns).set({ responsibleUserId, startedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
        await initializeRunIdentity(db, { companyId, runId, issueId, responsibleUserId, cause: "instruction" });
      };
      const name = `Teammate ${provider}`, model = "openai-codex/gpt-5.6", reasoningLevel = "high";
      await box.send({ pack, beforeRun, reply: "Ready." });
      await box.send({ pack, beforeRun, reply: "Checked.", request: { tool: "hire_agent",
        arguments: { name, instructions: "Check the assigned work.", ...(provider === "pi_rpc" ? { model, reasoningLevel } : {}) } } });
      const events = await box.driverLog();
      const pids = events.filter(event => event.event === "turn/start").map(event => event.pid);
      const calls = events.filter(event => event.event === "tool").map(({ status, error }) => ({ status, error }));
      console.log({ provider, pids, calls });
      expect(calls).toEqual([{ status: 201, error: undefined }]);
      const hires = await db.select({ config: agents.adapterConfig }).from(agents)
        .where(and(eq(agents.companyId, companyId), eq(agents.reportsTo, agentId), eq(agents.name, name)));
      expect(hires).toMatchObject([{ config: provider === "pi_rpc" ? { provider, model, piRpcThinkingLevel: reasoningLevel } : inherited }]);
      expect(pids).toHaveLength(2);
      expect(pids[1]).toBe(pids[0]);
    } finally {
      server.off("request", listener);
      await box.close();
    }
  }, 120_000);
});
