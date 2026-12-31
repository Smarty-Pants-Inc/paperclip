// Fork: a second server process on the test's database, with a memory of its own, for onepassword-kept-values.fork.integration.test.ts.
import { startRunnerApiTestServer } from "../helpers/runner-api-server.js";
import { useOnePasswordStandIn } from "../helpers/onepassword-stand-in.fork.js";

useOnePasswordStandIn(process.env.ONEPASSWORD_STAND_IN!);
const server = await startRunnerApiTestServer({ databaseUrl: process.env.DATABASE_URL });
process.once("disconnect", () => void server.close().finally(() => process.exit(0)));
process.send!({ apiUrl: server.apiUrl });
