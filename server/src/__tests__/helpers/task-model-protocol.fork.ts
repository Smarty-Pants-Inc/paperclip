import { createHash, randomUUID } from "node:crypto";
import { writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { join } from "node:path";
import { agents, type Db } from "@paperclipai/db";
import { aiConnectionService } from "../../services/ai-connections.js";
import { canonicalProviderPackJson } from "../../services/native-runtime/provider-pack-compatibility.js";
import { PROVIDER_PACK_COMPATIBILITY } from "../../vendor/paperclip-runner/index.js";

export const models = { openai: ["gpt-5.4", "gpt-5.2"], anthropic: ["claude-sonnet-4-6", "claude-opus-4-6"] };
const catalogs = { ...models, "paperclip-chat": ["deepseek-v4.1-flash-1214"] };
export const pick = (id: string) => ({ adapterConfig: { model: `paperclip/${id}`, piRpcThinkingLevel: "high" } });
const digest = (value: string) => createHash("sha256").update(value).digest("hex");

// Only the installed pack's manifest is read when choosing a task model.
export async function installCatalog(root: string) {
  const sha = (value: string) => `sha256:${digest(value)}`;
  const artifact = (path: string) => ({ path, sha256: sha(path) });
  const chatModels = Object.fromEntries(Object.entries(catalogs).map(([provider, ids]) =>
    [provider, Object.fromEntries(ids.map(id => [id, ["high"]]))]));
  const payload = { compatibility: { pi_rpc: PROVIDER_PACK_COMPATIBILITY.pi_rpc }, pins: { nodeMinimum: "24.11.0" },
    target: { platform: process.platform, architecture: process.arch }, runnerSourceRevision: "a".repeat(40), distDigest: sha("dist"),
    pi_rpc: { version: "fixture", runtime: artifact("pi-runtime"), resources: artifact("pi-resources"), chatModels },
    artifacts: { nodeCommand: artifact("node_modules/node/bin/node"), productionLock: artifact("pnpm-lock.yaml") } };
  await writeFile(join(root, "provider-pack.json"), JSON.stringify({ schema: "paperclip-runner/remote-provider-pack/v1",
    payload, digest: sha(canonicalProviderPackJson(payload)) }));
}

export async function mixedGateway(ids = [...Object.values(catalogs).flat(), "other"], beforeList?: () => Promise<void>) {
  const hits: string[] = [];
  const server = createServer(async (req, res) => {
    hits.push(req.url!);
    if (req.url !== "/v1/models") { res.writeHead(503).end(); return; }
    await beforeList?.();
    res.setHeader("Content-Type", "application/json");
    res.end(JSON.stringify({ data: ids.map(id => ({ id })) }));
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  return { hits, url: `http://127.0.0.1:${(server.address() as { port: number }).port}/v1`, close: () => server.close() };
}

export async function addWorker(db: Db, companyId: string, userId: string, baseUrl: string, catalog: keyof typeof catalogs, name: string, defaultEnvironmentId?: string) {
  const provider = catalog === "paperclip-chat" ? "openai" : catalog;
  const model = catalogs[catalog][0]!;
  const saved = await aiConnectionService(db).save(companyId, userId, {
    provider, method: "api_key", ownership: "shared", name: `${name} gateway`, allAgents: true, agentIds: [],
    routing: { kind: "gateway", protocol: catalog === "paperclip-chat" ? "chat" : provider === "openai" ? "responses" : "messages",
      auth: "bearer", baseUrl, models: [{ id: model }] },
  }, randomUUID());
  const aiConnection = { provider, method: "api_key", mode: "shared", ...saved };
  const [agent] = await db.insert(agents).values({ companyId, name, defaultEnvironmentId, role: "engineer", status: "idle", adapterType: "paperclip_runner",
    adapterConfig: { provider: "pi_rpc", ...pick(model).adapterConfig }, runtimeConfig: { aiConnection } }).returning();
  return agent!;
}

export async function modelPolicy(root: string) {
  const allowed = Object.entries(models).flatMap(([provider_family, ids]) =>
    ids.map(id => ({ provider_family, model: `paperclip/${id}`, thinking: "high" })));
  const body = { version: 1, rows: [{ class: "engineer", v1_roles: [], v2_roles: ["engineer"], v2_agents: [],
    v2_points: ["task_create", "task_reassign"], allowed, reviewer_provider_differs_from_writer: false,
    workload: { id: "build", text: "Build the project." } }], exceptions: [], floors: { "*": "low" } };
  const sha256 = digest(canonicalProviderPackJson(body));
  const file = join(root, "policy.json");
  await writeFile(file, JSON.stringify({ ...body, sha256 }));
  return { file, sha256 };
}
