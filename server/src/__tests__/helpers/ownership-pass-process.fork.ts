// Fork: one ownership pass as another server runs it, in a process of its own: node tsx/dist/cli.mjs <this file> <database URL>.
// stop-before-start-keeps-folder.fork.integration.test.ts reads the one line it prints.
import { createDb } from "@paperclipai/db";
import { createOwnershipReportState, runOwnershipReconciliationPass } from "../../services/recovery/ownership-invariant-report.js";

const db = createDb(process.argv[2]!);
const report = await runOwnershipReconciliationPass(db, { state: createOwnershipReportState(), record: true });
process.stdout.write(`OWNERSHIP ${JSON.stringify(report.kinds.find(kind => kind.kind === "remote_workspace_unsaved_files"))}\n`, () => process.exit(0));
