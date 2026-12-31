import { createHash } from "node:crypto";
import { afterEach, beforeEach, expect } from "vitest";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const UNSURE = "Boat command result_unconfirmed, evidence=unknown (possibly ran).";
const N = 40;
describeEmbeddedPostgres("each command of a start loses its answer once", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  let lose = -1, seen: string[] = [], on = false;
  const name = (p: any) => {
    const script = String(p.args?.[1] ?? p.args?.[0] ?? ""), label = /^[a-z-]+$/.test(p.args?.[2] ?? "") ? p.args[2] : "";
    const text = [p.command, label || script].join(" ").replace(/\s+/g, " ").replace(/[0-9a-f-]{32,}/g, "#");
    return `${createHash("sha256").update(script.replace(/[0-9a-f-]{32,}/g, "#")).digest("hex").slice(0, 6)} ${text.slice(0, 150)}${p.stdin ? ` <stdin ${String(p.stdin).length} ${/GitHub operation launcher/.test(p.stdin) ? "launchers" : ""}>` : ""} limit=${p.timeoutMs}`;
  };
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture, { agentFiles: true });
    t.provider.reopenRecordedFolder = true;
    type Call = (plugin: string, method: string, params: any, ...rest: unknown[]) => Promise<unknown>;
    const manager = t.pluginWorkerManager as unknown as { call: Call }, call = manager.call;
    seen = []; on = false;
    manager.call = async (plugin, method, params, ...rest) => {
      if (!on || method !== "environmentExecute") return call.call(manager, plugin, method, params, ...rest);
      const n = seen.push(name(params)) - 1;
      const result = await call.call(manager, plugin, method, params, ...rest);
      if (n === lose) throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: UNSURE });
      return result;
    };
  });
  afterEach(async () => { on = false; await t?.close(); });
  const report = async (kind: string, before: number) => {
    const runs = (await t.runs()).slice(before);
    if (lose >= seen.length) return;
    const again = seen.filter(s => s === seen[lose]).length;
    process.stdout.write(`PROBE ${kind} ${lose}/${seen.length} ${runs.every(r => r.status === "succeeded") ? "GOES ON" : "FALLS"} [${runs.map(r => `${r.status}:${r.errorCode ?? ""}`).join(" ")}] x${again} ${seen[lose]}\n`);
  };
  boxIt.each(Array.from({ length: N }, (_, n) => n))("first start, command %i", async n => {
    lose = n; on = true;
    await t.wake();
    await report("first", 0);
  }, 180_000);
  boxIt.each(Array.from({ length: N }, (_, n) => n))("woken start, command %i", async n => {
    const [first] = await t.wake();
    expect(first!.status).toBe("succeeded");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    for (const box of t.boxes.values()) box.halt();
    lose = n; on = true;
    await t.say("Check April too.");
    await t.drain();
    await report("woken", 1);
  }, 180_000);
});
