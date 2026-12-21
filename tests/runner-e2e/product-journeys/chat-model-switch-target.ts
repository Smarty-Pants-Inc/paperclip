import { createHash } from "node:crypto";
import { appendFile, writeFile } from "node:fs/promises";
import path from "node:path";
import { request } from "@playwright/test";
import { ConnectionApi } from "../connection-target.js";
import { JourneyError, type DeploymentIdentity, type TargetProvider } from "./types.js";

export function setting(key: string) {
  const value = process.env[`SWITCH_${key}`];
  if (!value?.trim()) throw new JourneyError("blocked", `switch_missing_${key.toLowerCase()}`);
  return value;
}

function resourceId(key: string) {
  const id = setting(key);
  if (!/^[a-f0-9-]{36}$/.test(id)) throw new JourneyError("blocked", "switch_invalid_target_id");
  return id;
}

// Attached TEST deployment. No agent setup, provider keys or login state in the campaign.
export const provider: TargetProvider = {
  version: 1,
  async acquire({ browser, config, outputDir, campaignId }) {
    const url = new URL(setting("ORIGIN"));
    const companyId = resourceId("COMPANY"), agentId = resourceId("AGENT");
    if (config.journeys.join() !== "chat-model-switch" || config.mode !== "existing-cloud"
      || setting("TEST_ONLY") !== "yes" || url.origin !== setting("ORIGIN")
      || !(url.protocol === "https:" || url.protocol === "http:" && url.hostname === "127.0.0.1")) {
      throw new JourneyError("blocked", "switch_isolated_target_required");
    }
    let api: ConnectionApi;
    const companyPath = `/api/companies/${companyId}`, agentPath = `/api/agents/${agentId}`;
    const history = () => api.get<any[]>(`${companyPath}/heartbeat-runs?agentId=${agentId}&limit=4&summary=true`);
    const identity = async (): Promise<DeploymentIdentity> => {
      const health = await api.get("/api/health");
      const agent = await api.get(agentPath);
      if (health.status !== "ok" || health.commit !== setting("COMMIT") || !/^[a-f0-9]{40}$/.test(health.commit)
        || agent.id !== agentId || agent.companyId !== companyId || !agent.name.startsWith("Switch QA ")
        || agent.adapterType !== "paperclip_runner" || agent.adapterConfig.provider !== "pi_rpc"
        || !agent.defaultEnvironmentId || agent.runtimeConfig?.aiConnection?.mode !== "shared") {
        throw new JourneyError("blocked", "switch_wrong_build_or_agent");
      }
      const features = await api.get("/api/instance/settings/experimental");
      if (!features.enableAgentChat) throw new JourneyError("unsupported", "agent_chat_required");
      return { kind: "self-hosted", targetId: config.id, origin: url.origin, commit: health.commit,
        cloudRelease: null, runtimeImage: null, configurationHash: createHash("sha256").update(JSON.stringify([
          companyId, agentId, agent.defaultEnvironmentId, agent.adapterConfig.model, agent.adapterConfig.piRpcThinkingLevel,
          agent.runtimeConfig.aiConnection, features.enableAgentChat,
        ])).digest("hex") };
    };
    let issueId: string | undefined, owned = false;
    const pause = async () => {
      if (owned) {
        await api.post(agentPath + "/pause", {});
        if ((await api.get(agentPath)).status !== "paused") throw new JourneyError("failed", "switch_pause_unconfirmed");
        owned = false;
      }
    };
    return {
      identity,
      async authenticate() {
        const response = await browser.request.post(url.origin + "/api/auth/sign-in/email", {
          headers: { Origin: url.origin }, maxRedirects: 0,
          data: { email: setting("EMAIL"), password: setting("PASSWORD") },
        });
        if (!response.ok()) throw new JourneyError("blocked", "switch_test_sign_in_failed");
        // Keep authenticated API request headers out of the browser's action trace.
        api = new ConnectionApi(await request.newContext({ storageState: await browser.storageState() }), url.origin);
      },
      async prepare() {
        const deployment = await identity();
        const { user } = await api.get("/api/auth/get-session");
        const company = await api.get(companyPath), agent = await api.get(agentPath);
        if (user.email !== setting("EMAIL") || company.id !== companyId || agent.lifecycleState !== "ready"
          || agent.status !== "idle" || (await history()).length !== 0) {
          throw new JourneyError("blocked", "switch_fresh_test_agent_required");
        }
        return { page: await browser.newPage(), api, user: { id: user.id, name: user.name },
          company: { id: companyId, issuePrefix: company.issuePrefix }, environmentId: agent.defaultEnvironmentId,
          agent: { id: agentId, name: agent.name, model: agent.adapterConfig.model, provider: "pi_rpc", runtimeMode: "native" },
          capabilities: ["company", "board-user", "task-write", "agent"], startingState: "recipe", identity: deployment };
      },
      async own(resource) {
        await appendFile(path.join(outputDir, "ownership.jsonl"), JSON.stringify({ campaignId, ...resource }) + "\n", { mode: 0o600 });
        if (resource.kind === "agent" && resource.id === agentId) owned = true;
        if (resource.kind === "issue" && resource.id) issueId = resource.id;
      },
      async collect() {
        if (!owned) return [];
        const rows = await history();
        if (rows.some(row => row.companyId !== companyId || row.agentId !== agentId) || rows.length > 3) {
          throw new JourneyError("failed", "switch_extra_or_foreign_run");
        }
        const runs = await Promise.all(rows.map(async row => {
          const run = await api.get(`/api/heartbeat-runs/${row.id}`);
          const { inputTokens, outputTokens, cachedInputTokens, costUsd } = run.usageJson ?? {};
          const usage = Object.fromEntries(Object.entries({ inputTokens, outputTokens, cachedInputTokens, costUsd })
            .filter(([, value]) => value != null));
          return { runId: run.id, usage };
        }));
        await writeFile(path.join(outputDir, "switch-usage.json"), JSON.stringify(runs, null, 2), { mode: 0o600 });
        return [{ journeyId: "chat-model-switch", runIds: runs.map(row => row.runId), usage: { runs } }];
      },
      stop: pause,
      async release() {
        await pause();
        if (issueId) {
          const route = `/api/issues/${issueId}`;
          const issue = await api.get(route);
          if (issue.companyId !== companyId || issue.assigneeAgentId !== agentId || issue.executionRunId) {
            throw new JourneyError("failed", "switch_cleanup_owner_or_state_changed");
          }
          if (!issue.conversationAgentId) {
            await api.response(route, "PATCH", { hiddenAt: new Date().toISOString() });
            if (!(await api.get(route)).hiddenAt) throw new JourneyError("failed", "switch_cleanup_not_confirmed");
          }
        }
        await api?.request.dispose();
        return "released";
      },
    };
  },
};
