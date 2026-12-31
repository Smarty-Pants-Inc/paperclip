import fs from "node:fs";
import path from "node:path";

// Deterministic process adapter: it never calls a model or changes the task.
// It records each wake that actually started a run so the browser spec can
// count agent monitor wakes from the outside.
const logPath = process.argv[2];
const base = process.env.PAPERCLIP_API_URL;
const runId = process.env.PAPERCLIP_RUN_ID ?? null;

let run = null;
if (base && runId) {
  try {
    const response = await fetch(`${base}/api/heartbeat-runs/${runId}`, {
      headers: { Authorization: `Bearer ${process.env.PAPERCLIP_API_KEY}` },
    });
    if (response.ok) run = await response.json();
  } catch {
    // Recording the wake must not fail because the diagnostic read failed.
  }
}

const context = run?.contextSnapshot ?? {};
const entry = {
  recordedAt: new Date().toISOString(),
  runId,
  taskId: process.env.PAPERCLIP_TASK_ID ?? context.issueId ?? context.taskId ?? null,
  wakeReason: context.wakeReason ?? null,
  triggerDetail: run?.triggerDetail ?? null,
  invocationSource: run?.invocationSource ?? null,
  manualTrigger: context.manualTrigger ?? null,
};

if (logPath) {
  fs.mkdirSync(path.dirname(logPath), { recursive: true });
  fs.appendFileSync(logPath, `${JSON.stringify(entry)}\n`);
}
console.log(`recorded wake ${JSON.stringify(entry)}`);
process.exit(0);
