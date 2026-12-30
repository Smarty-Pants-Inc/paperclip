// test-budget:allow-standalone-db: the API and two controllers are separate processes sharing real leases.
// Fork suite. An agent writes one long sentence in many pieces. In its middle the server that runs it is killed and another
// one takes the run over; or a person stops the run. With PAPERCLIP_RUN_EVENT_COALESCE_MS on and off, no piece of text is
// stored twice or out of order, and the finished message is stored once and whole. A killed server takes with it the pieces it
// had received and not yet stored, with the setting and without: at most one stretch, where it was cut. Real API, controllers, PostgreSQL, S3 stand-in, SSH host and Runner.
import { randomBytes, randomUUID } from "node:crypto";
import { writeFile } from "node:fs/promises";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { beforeAll, describe, vi } from "vitest";
import { agents, createDb, environments, issues } from "@paperclipai/db";
import { buildSshEnvLabFixtureConfig, stopSshEnvLabFixture } from "@paperclipai/adapter-utils/ssh";
import { aiConnectionService } from "../services/ai-connections.js";
import { collectEnvironmentSecretRefs, normalizeEnvironmentConfigForPersistence } from "../services/environment-config.js";
import { secretService } from "../services/secrets.js";
import { createIsolatedTestHome } from "./helpers/isolated-test-home.js";
import { maintenanceTest } from "./helpers/maintenance/routes-test-harness.js";
import { createMaintenanceS3Boundary } from "./helpers/maintenance/s3-boundary.js";
import { startMaintenanceServer, withMaintenanceProvider } from "./helpers/maintenance/server-harness.js";
import { bins, prepareMaintenanceRuntimeAcrossWorkers, startHost } from "./helpers/stopped-ssh-workspace-scenarios.js";

const pieces = Array.from({ length: 240 }, (_, index) => `piece ${index} `);
const sentence = pieces.join("");

/** The provider command: the repository's Codex fixture, and one sentence written over six seconds before the turn goes on. */
const provider = () => `#!${process.execPath}
if (process.argv[2] === "--version") { console.log("codex-cli 0.999.0"); process.exit(0); }
const { spawn } = require("node:child_process");
const { createInterface } = require("node:readline");
const child = spawn(${JSON.stringify(join(bins!, "fake-codex-app-server"))}, ["--state-file-in-codex-home", "--durable-turn-ids", ...process.argv.slice(2)],
  { stdio: ["pipe", "pipe", "inherit"] });
process.stdin.pipe(child.stdin);
const send = frame => process.stdout.write(JSON.stringify(frame) + "\\n");
let written = Promise.resolve();
createInterface({ input: child.stdout }).on("line", line => { written = written.then(async () => {
  process.stdout.write(line + "\\n");
  const frame = JSON.parse(line);
  if (frame.method !== "turn/started") return;
  const { threadId, turn: { id: turnId } } = frame.params;
  const item = { id: "sentence", type: "agentMessage", phase: "commentary" };
  send({ method: "item/started", params: { threadId, turnId, item: { ...item, text: "" } } });
  for (const delta of ${JSON.stringify(pieces)}) {
    send({ method: "item/agentMessage/delta", params: { threadId, turnId, itemId: item.id, delta } });
    await new Promise(resolve => setTimeout(resolve, 25));
  }
  send({ method: "item/completed", params: { threadId, turnId, item: { ...item, text: ${JSON.stringify(sentence)} } } });
}); });
child.on("exit", code => { void written.then(() => process.exit(code ?? 0)); });
`;

describe("a sentence cut off in its middle (fork)", () => {
  beforeAll(prepareMaintenanceRuntimeAcrossWorkers, 150_000);
  maintenanceTest.for([["0", "taken over"], ["200", "taken over"], ["0", "stopped"], ["200", "stopped"]] as const)(
    "is stored in order and never twice, joined for %s ms, when the run is %s", { timeout: 480_000 }, async ([milliseconds, end], { databaseUrl, expect }) => {
    if (!bins) throw new Error("Build paperclip-runnerd and fake-codex-app-server before the native SSH suite");
    const { home: root, cleanup } = createIsolatedTestHome();
    const db = createDb(databaseUrl, { maxConnections: 3 });
    const runtimeSecrets = { PAPERCLIP_SECRETS_MASTER_KEY: randomBytes(32).toString("hex"),
      PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_DECISION_SIGNING_SECRET: randomUUID(),
      PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(), BETTER_AUTH_SECRET: randomUUID() };
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", runtimeSecrets.PAPERCLIP_SECRETS_MASTER_KEY);
    vi.stubEnv("PAPERCLIP_HOME", join(root, "setup"));
    let host: Awaited<ReturnType<typeof startHost>> | undefined;
    let api: Awaited<ReturnType<typeof startMaintenanceServer>> | undefined, controller: typeof api, killed: typeof api;
    const runs = () => db.$client`select id, status, error, native_phase from heartbeat_runs order by created_at`;
    const rows = async () => [...await db.$client`select event_type, source_instance_id, source_seq::int as source_seq, payload #>> '{prpEvent,payload,text}' as text
      from heartbeat_run_events where source_seq is not null and payload #>> '{prpEvent,sourceKind}' = 'runner' order by seq`];
    const deltas = async () => [...await db.$client<{ text: string }[]>`select payload #>> '{prpEvent,payload,text}' as text from heartbeat_run_events
      where event_type = 'item.delta' and payload #>> '{prpEvent,payload,kind}' = 'agentMessage' order by seq`].map(row => row.text);
    const storage = createMaintenanceS3Boundary();
    try {
      host = await startHost(root);
      const config = await buildSshEnvLabFixtureConfig(host);
      const command = join(root, "provider");
      await writeFile(command, provider(), { mode: 0o700 });
      await withMaintenanceProvider(storage.server, async endpoint => {
        const preload = join(root, "environment.cjs");
        await writeFile(preload, `Object.assign(process.env,${JSON.stringify({
          PAPERCLIP_STORAGE_PROVIDER: "s3", PAPERCLIP_STORAGE_S3_BUCKET: "maintenance-test", PAPERCLIP_STORAGE_S3_REGION: "us-east-1",
          PAPERCLIP_STORAGE_S3_ENDPOINT: endpoint, PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE: "true", AWS_EC2_METADATA_DISABLED: "true",
          AWS_ACCESS_KEY_ID: "maintenance-fixture", AWS_SECRET_ACCESS_KEY: "maintenance-fixture",
          PAPERCLIP_SECRETS_MASTER_KEY: runtimeSecrets.PAPERCLIP_SECRETS_MASTER_KEY, PAPERCLIP_RUNNER_REMOTE_CODEX_PATH: command,
          PAPERCLIP_RUNNER_REMOTE_BINARY_PATH: join(bins!, "paperclip-runnerd"), PAPERCLIP_RUN_EVENT_COALESCE_MS: milliseconds,
          // Servers of one machine share it: the next one finds there what the killed one had acknowledged and not yet stored.
          PAPERCLIP_RUNNER_STATE_DIR: join(root, "durable-sessions"),
        })});`, { mode: 0o600 });
        const common = { childPreload: pathToFileURL(preload), runtimeSecrets };
        try {
          api = await startMaintenanceServer(databaseUrl, { ...common, serverRole: "api" });
          const { id: companyId } = await api.api<{ id: string }>("POST", "/companies", { name: "One sentence" });
          const synthetic = randomUUID();
          const account = await aiConnectionService(db).save(companyId, "local-board", { provider: "openai", method: "api_key",
            ownership: "personal", name: "Loopback", apiKey: synthetic, agentIds: [], allAgents: true }, synthetic);
          const environmentId = randomUUID();
          const stored = await normalizeEnvironmentConfigForPersistence({ db, companyId, environmentName: "host", driver: "ssh",
            secretProvider: "local_encrypted", config: { ...config, useHostAuth: false } });
          await db.insert(environments).values({ id: environmentId, driver: "ssh", name: "host", config: stored });
          await secretService(db).replaceSecretRefsForInstanceTarget({ targetType: "environment", targetId: environmentId },
            await collectEnvironmentSecretRefs({ db, environment: { id: environmentId, driver: "ssh", config: stored } }));
          const [agent] = await db.insert(agents).values({ companyId, name: "Writer", adapterType: "paperclip_runner", role: "engineer",
            status: "idle", lifecycleState: "ready", defaultEnvironmentId: environmentId,
            adapterConfig: { provider: "codex", model: "test-model", lifecycleMode: "per_turn" },
            runtimeConfig: { aiConnection: { provider: "openai", method: "api_key", mode: "delegated", connectionId: account.connectionId,
              grantId: account.grantId }, heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } } }).returning();
          const [issue] = await db.insert(issues).values({ companyId, title: "One sentence", identifier: "ONE-1", issueNumber: 1,
            status: "in_progress", workMode: "standard", assigneeAgentId: agent!.id, responsibleUserId: "local-board",
            workspaceSelection: { version: 1, source: "explicit", selection: { kind: "task_directory" } } }).returning();
          controller = await startMaintenanceServer(databaseUrl, { ...common, serverRole: "controller" });
          await api.api("POST", `/issues/${issue!.id}/comments`, { body: "Write one sentence." });
          await expect.poll(async () => (await deltas()).length, { timeout: 90_000, interval: 20 }).toBeGreaterThan(2);
          const [run] = await runs();
          const atCut = (await deltas()).join("");
          if (end === "stopped") await api.api("POST", `/heartbeat-runs/${run!.id}/cancel`, {});
          else {
            // Its files stay until the end, as a killed server's do: the next one reads the agent's instructions there.
            killed = controller!;
            process.kill(killed.pid!, "SIGKILL");
            await expect.poll(() => killed!.signalCode).toBe("SIGKILL");
            controller = await startMaintenanceServer(databaseUrl, { ...common, serverRole: "controller" });
          }
          await expect.poll(async () => (await runs()).find(row => row.id === run!.id)?.status, { timeout: 180_000 })
            .toBe(end === "stopped" ? "cancelled" : "succeeded");
          const text = await deltas(), all = await rows();
          process.stdout.write(`OBS ${JSON.stringify({ milliseconds, end, cutAfter: atCut.length, rows: text.length, length: text.join("").length, of: sentence.length })}\n`);
          expect(atCut.length).toBeLessThan(sentence.length);
          expect(sentence.startsWith(atCut)).toBe(true);
          if (end === "taken over") {
            const stored = text.join("").split(/(?=piece )/).map(piece => pieces.indexOf(piece));
            const gaps = stored.filter((piece, index) => piece !== (index === 0 ? 0 : stored[index - 1]! + 1));
            expect(stored).not.toContain(-1);
            expect(stored).toEqual([...new Set(stored)].sort((a, b) => a - b));
            expect(gaps.length).toBeLessThanOrEqual(1);
            expect(stored.at(-1)).toBe(pieces.length - 1);
            expect(all.filter(row => row.event_type === "item.completed" && row.text === sentence)).toHaveLength(1);
          } else {
            expect(sentence.startsWith(text.join(""))).toBe(true);
            expect(text.join("").length).toBeGreaterThanOrEqual(atCut.length);
          }
          if (milliseconds === "200" && end === "taken over") expect(text.length).toBeLessThan(pieces.length / 2);
          // No row's number comes twice. Only a Stop leaves numbers out: what the provider says after it is not stored.
          const numbers = all.map(row => row.source_seq as number);
          expect(numbers).toEqual([...new Set(numbers)].sort((a, b) => a - b));
          if (end === "taken over") expect(numbers.at(-1)).toBe(numbers.length);
        } finally {
          try { for (const run of await runs()) if (run.status === "running") await api?.api("POST", `/heartbeat-runs/${run.id}/cancel`, {}); }
          finally { try { await controller?.stop(); } finally { try { await killed?.stop(); } finally { await api?.stop(); } } }
        }
      });
    } finally {
      vi.unstubAllEnvs();
      await db.$client.end();
      if (host) await stopSshEnvLabFixture(host);
      cleanup();
    }
  });
});
