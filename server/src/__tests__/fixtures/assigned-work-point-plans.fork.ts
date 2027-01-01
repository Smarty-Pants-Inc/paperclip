import { createDb } from "@paperclipai/db";
import { heartbeatService } from "../../services/heartbeat.js";
import { assignedWorkSweep } from "../../services/recovery/assigned-work-sweep.js";

const db = createDb(process.env.POINT_TEST_DATABASE!, {
  maxConnections: 1, prepare: true, idleTimeoutSeconds: 0, maxLifetimeSeconds: 0,
});
const sweep = assignedWorkSweep(db, { enqueueWakeup: heartbeatService(db).wakeup });
const [company, open, done, other, design] = process.argv.slice(2) as [string, string, string, string, string];
const targets = [[company, open], [other, open], [other, design], [company, done]] as const;

try {
  const results = [];
  // Let a one-item delivery arrive before any direct check warms the connection.
  for (let i = 0; i < 32; i++) {
    const [companyId, id] = targets[i % targets.length]!;
    const scope = i % 5 === 4 ? { issueId: id } : { issueIds: [id] };
    results.push(await sweep.listSuspects({ companyId, ...scope }, null, 100));
  }
  const batches = [];
  for (let i = 0; i < 24; i++) {
    const issueIds = i % 2 ? [done, design, open] : [open, design];
    batches.push(await sweep.listSuspects({ companyId: i % 4 < 2 ? company : other, issueIds }, null, 100));
  }
  console.log(JSON.stringify({ results, batches }));
} finally {
  await db.$client.end();
}
