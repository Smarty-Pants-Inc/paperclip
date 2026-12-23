// A second controller, in a process of its own: claims one run for restart recovery, as a running server's sweep does.
import { createDb } from "@paperclipai/db";
import { holdOwnControllerInstanceForClaim } from "../../services/controller-instance-lease.js";
import { claimNativeRestartRecoveries, currentNativeControllerIdentity } from "../../services/native-runtime/native-restart-recovery.js";

async function main() {
  const db = createDb(process.env.PEER_DATABASE_URL!);
  await db.transaction(tx => holdOwnControllerInstanceForClaim(tx));
  const controller = await currentNativeControllerIdentity();
  const [claim] = await claimNativeRestartRecoveries({ db, controller, runIds: [process.env.PEER_RUN_ID!], restartKind: "hard" });
  const { kind, reason, controllerGeneration } = claim as { kind: string; reason?: string; controllerGeneration?: number };
  process.stdout.write(`PEER ${JSON.stringify({ kind, reason, controllerGeneration })}\n`, () => process.exit(0));
}
void main().catch(error => { console.error(error); process.exit(1); });
