import { createDb } from "@paperclipai/db";
import { executionWorkspaceService } from "../../services/execution-workspaces.js";

const db = createDb(process.env.SWEEP_TEST_DATABASE_URL!);
try {
  const pages: { query: string; params: unknown[] }[] = [];
  db.$client.options.debug = (_, query, params) => {
    if (query.includes("live_run") && query.includes("jsonb_to_recordset")) {
      pages.push({ query, params: [...params] });
    }
  };
  const result = await executionWorkspaceService(db).sweepTerminalWorkspaces(50);
  console.log(JSON.stringify({ result, pages }));
} finally {
  await db.$client.end();
}
