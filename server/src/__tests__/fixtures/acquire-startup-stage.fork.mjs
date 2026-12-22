import { randomUUID } from "node:crypto";
import { definePlugin, runWorker } from "@paperclipai/plugin-sdk";

// Fork-only fixture: a real plugin worker that reports a startup stage from
// inside environmentAcquireLease and keeps that acquisition open until the
// test releases it. It also answers the one Runner task operation used by the
// task-runtime replacement path.
let pluginContext;

const controlUrl = (config) => typeof config?.controlUrl === "string" && config.controlUrl ? config.controlUrl : null;
const tokenQuery = (config) => `token=${encodeURIComponent(String(config?.token ?? ""))}`;

async function reportFromAcquire(config, params) {
  if (!config) return;
  if (typeof config.reportTaskId === "string" && config.reportTaskId) {
    await pluginContext.environmentTasks.reportStartupStage({
      taskId: config.reportTaskId,
      stage: config.stage ?? "waiting_for_sandbox",
    });
    return;
  }
  if (config.reportAs !== "run" && config.reportAs !== "operation") return;
  const taskId = config.reportAs === "run" ? params.runId : params.creationOperationId;
  await pluginContext.environmentTasks.reportStartupStage({
    taskId,
    stage: config.stage ?? "waiting_for_sandbox",
  });
}

runWorker(definePlugin({
  async setup(ctx) {
    pluginContext = ctx;
  },
  async onEnvironmentAcquireLease(params) {
    const config = params.config ?? {};
    await reportFromAcquire(config, params);
    const base = controlUrl(config);
    if (!base) {
      return { providerLeaseId: randomUUID(), metadata: { fixture: true } };
    }
    const response = await fetch(`${base}/acquire?${tokenQuery(config)}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        runId: params.runId,
        creationOperationId: params.creationOperationId ?? null,
        purpose: params.purpose ?? null,
        driverKey: params.driverKey,
      }),
    });
    if (!response.ok) throw new Error(`Fixture control acquire reply failed: ${response.status}`);
    const reply = await response.json();
    await fetch(`${base}/seen?${tokenQuery(config)}`, { method: "POST" }).catch(() => {});
    if (reply.ok && config.lateReport === true) {
      // Do not await: the acquire result returns first, then the test opens the
      // late-report gate to prove a report after the acquire settled is ignored.
      void (async () => {
        const gate = await fetch(`${base}/late?${tokenQuery(config)}`);
        if (!gate.ok) return;
        const lateTaskId = typeof config.lateReportTaskId === "string" && config.lateReportTaskId
          ? config.lateReportTaskId
          : config.lateReportAs === "run" ? params.runId : params.creationOperationId;
        await pluginContext.environmentTasks.reportStartupStage({
          taskId: lateTaskId,
          stage: config.lateStage ?? "waiting_for_sandbox",
        });
        await fetch(`${base}/late-done?${tokenQuery(config)}`, { method: "POST" });
      })().catch(() => {});
    }
    if (!reply.ok) throw new Error(reply.error ?? "Fixture acquire refused");
    return { providerLeaseId: reply.providerLeaseId, metadata: { fixture: true } };
  },
  async onEnvironmentTask(params) {
    if (params.operation.kind === "describe") {
      return {
        kind: "description",
        taskId: params.taskId,
        runner: { version: "fixture", digest: `sha256:${"a".repeat(64)}` },
        executionContextVersion: 1,
      };
    }
    if (params.operation.kind === "status") {
      return { kind: "status", taskId: params.taskId, phase: "completed", executionStopped: true };
    }
    return { kind: "accepted", taskId: params.taskId };
  },
}), import.meta.url);
