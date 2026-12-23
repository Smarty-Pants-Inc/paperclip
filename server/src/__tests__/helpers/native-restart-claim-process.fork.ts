// A second controller, in a process of its own: claims one run for restart recovery, as a running server's sweep does.
// It says when it's ready, and claims the run that it's then told (second-controller.fork.ts).
import { createDb } from "@paperclipai/db";
import { sql } from "drizzle-orm";
import { holdOwnControllerInstanceForClaim } from "../../services/controller-instance-lease.js";
import { claimNativeRestartRecoveries, currentNativeControllerIdentity } from "../../services/native-runtime/native-restart-recovery.js";

async function main() {
  const db = createDb(process.env.PEER_DATABASE_URL!);
  await db.execute(sql`select 1`);
  process.stdout.write("READY\n");
  const told = await process.stdin[Symbol.asyncIterator]().next();
  if (told.done) process.exit(1); // The test has ended.
  await db.transaction(tx => holdOwnControllerInstanceForClaim(tx));
  const controller = await currentNativeControllerIdentity();
  const [claim] = await claimNativeRestartRecoveries({ db, controller, runIds: [String(told.value).trim()], restartKind: "hard" });
  const { kind, reason, controllerGeneration } = claim as { kind: string; reason?: string; controllerGeneration?: number };
  process.stdout.write(`PEER ${JSON.stringify({ kind, reason, controllerGeneration })}\n`, () => process.exit(0));
}
void main().catch(error => { console.error(error); process.exit(1); });
