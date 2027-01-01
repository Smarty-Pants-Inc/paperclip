// test-budget:allow-standalone-db: each case starts the real server as its own process, once per value of the operator's setting
import { randomBytes } from "node:crypto";
import { mkdir, mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, afterEach, beforeAll, expect, it } from "vitest";
import { createDb, instanceUserRoles } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { freePort, requestLog, signUp, startServerProcess, STARTUP_DEADLINE_MS, type ServerProcess } from "./helpers/private-work-switch.js";
import { removeTestHome } from "./remove-test-home.js";

// A plugin's page calls the plugin's worker through the server. The worker's error is the plugin's own text and can
// quote what a person wrote or said. The page gets it; the server's log line of the failed call must not hold it.
// The real server, a real plugin and its real worker, with and without `tasks.privacy` in PAPERCLIP_HIDDEN_SETTINGS.
const WORDS = "MADEUPWORDS the blue heron owes me forty dollars";
const support = await getEmbeddedPostgresTestSupport();

let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
let db: ReturnType<typeof createDb>;
let home: string;
let server: ServerProcess | undefined;

beforeAll(async () => {
  if (!support.supported) return;
  home = await mkdtemp(join(tmpdir(), "plugin-call-log-"));
  await writeFile(join(home, "master.key"), randomBytes(32).toString("hex"), { mode: 0o600 });
  database = await startEmbeddedPostgresTestDatabase("paperclip-plugin-call-log-");
  db = createDb(database.connectionString);
}, STARTUP_DEADLINE_MS);

// Also after a failed case, which ends before it stops its server itself.
afterEach(() => server?.stop());

afterAll(async () => {
  await db?.$client.end({ timeout: 1 });
  await database?.cleanup();
  if (home) await removeTestHome(home);
});

/** A local plugin whose calls fail with an error that quotes the caller, one of them on lines that look like stack frames. */
async function writePlugin(id: string) {
  const root = join(home, id);
  await mkdir(root);
  await writeFile(join(root, "package.json"), JSON.stringify({
    name: id, version: "1.0.0", type: "module", paperclipPlugin: { manifest: "./manifest.js", worker: "./worker.js" },
  }));
  await writeFile(join(root, "manifest.js"), `export default ${JSON.stringify({
    id, apiVersion: 1, version: "1.0.0", displayName: "Recite", description: "Fails and quotes the caller", author: "Example",
    categories: ["ui"], capabilities: ["ui.dashboardWidget.register"], entrypoints: { worker: "./worker.js" },
  })};`);
  const sdk = new URL("../../node_modules/@paperclipai/plugin-sdk/dist/index.js", import.meta.url);
  await writeFile(join(root, "worker.js"), `
    import { definePlugin, runWorker } from ${JSON.stringify(sdk.href)};
    const recite = async ({ words }) => { throw new Error("could not answer: " + words + "\\n    at " + words + " (said:1:2)"); };
    runWorker(definePlugin({ async setup(ctx) {
      ctx.actions.register("recite", recite);
      ctx.data.register("recite", recite);
      ctx.actions.register("leave", async () => process.exit(3));
    } }), import.meta.url);
  `);
  return root;
}

it.skipIf(!support.supported).each([
  { setting: "without tasks.privacy", pluginKey: "example.recite-open", hiddenSettings: undefined },
  { setting: "with tasks.privacy", pluginKey: "example.recite-private", hiddenSettings: "tasks.privacy" },
])("logs a failed plugin call without the person's words, $setting", async ({ pluginKey, hiddenSettings }) => {
  const running = server = await startServerProcess(database!.connectionString, home, await freePort(), hiddenSettings);
  const person = await signUp(running, "ada");
  await db.insert(instanceUserRoles).values({ userId: person.id, role: "instance_admin" });
  const post = (path: string, body: object) => running.api(person.cookie, "POST", path, body);
  const installed = await post("/plugins/install", { packageName: await writePlugin(pluginKey), isLocalPath: true });
  expect(installed.status, JSON.stringify(installed.body)).toBe(200);
  const pluginId = installed.body.id as string;

  const calls = [
    { path: "actions/recite", body: {}, names: { bridgeMethod: "performAction", actionKey: "recite" } },
    { path: "bridge/action", body: { key: "recite" }, names: { bridgeMethod: "performAction", actionKey: "recite" } },
    { path: "data/recite", body: {}, names: { bridgeMethod: "getData", dataKey: "recite" } },
    { path: "bridge/data", body: { key: "recite" }, names: { bridgeMethod: "getData", dataKey: "recite" } },
    // The caller chooses the key. One that is no name is somebody's text.
    { path: "bridge/action", body: { key: WORDS }, names: { bridgeMethod: "performAction", actionKey: "[REDACTED]" } },
    { path: "bridge/data", body: { key: WORDS }, names: { bridgeMethod: "getData", dataKey: "[REDACTED]" } },
    // Last: the worker is gone after it.
    { path: "actions/leave", body: {}, names: { bridgeMethod: "performAction", actionKey: "leave" }, code: "WORKER_UNAVAILABLE" },
  ];
  for (const { path, body, names, code = "WORKER_ERROR" } of calls) {
    const label = `${path} ${JSON.stringify(body)}`;
    const from = running.log.length;
    const answer = await post(`/plugins/${pluginId}/${path}`, { ...body, params: { words: WORDS } });
    // The page still gets the plugin's own reason.
    expect(answer.status, label).toBe(502);
    expect(answer.body.code, label).toBe(code);
    expect(answer.body.message, label).toContain(code === "WORKER_ERROR" ? WORDS : "Worker process exited");

    const line = await requestLog(running, from, "POST", `/plugins/${pluginId}/${path}`, 502);
    expect(line.msg, label).toMatch(/ 502 — request failed$/);
    expect(line.reqBody, label).toBe("[REDACTED]");
    expect(line.err, label).toMatchObject({ type: "Error", message: "Request failed", stack: expect.stringMatching(/^JsonRpcCallError: Request failed\n\s+at /) });
    expect(line.errorContext, label).toMatchObject({ name: "JsonRpcCallError", stack: expect.stringMatching(/^\s+at /) });
    if (hiddenSettings) {
      // As every other person's text with this setting: not even which action it was, unless the address says so.
      expect(Object.keys(line.errorContext).sort(), label).toEqual(["code", "name", "stack"]);
      expect(line.reqParams, label).toBeUndefined();
      if (path.startsWith("bridge/")) expect(JSON.stringify(line), label).not.toContain("recite");
    } else {
      expect(line.errorContext.details, label).toEqual({ pluginId, pluginKey, bridgeCode: code, ...names });
    }
  }
  await running.stop();
  expect(running.log.filter((line) => line.includes("MADEUPWORDS"))).toEqual([]);
}, STARTUP_DEADLINE_MS);
