// Fork: shows which secrets master key each running server encrypts with. Changes nothing. See docs/deploy/secrets.md.
// First: the 1Password provider's token leaves the environment before this program starts any process.
import "../secrets/onepassword-token-startup.js";
import { closeRegisteredClients, createDb } from "@paperclipai/db";
import { loadConfig } from "../config.js";
import { failureCode } from "../secrets/master-key-startup.fork.js";
import { assertServersWriteWith, MasterKeyChangeRefused, runningServers, writingKey } from "../secrets/master-key-servers.fork.js";

const say = (line: Record<string, unknown>) => console.log(JSON.stringify({ at: new Date().toISOString(), ...line }));
const url = process.env.DATABASE_URL ?? "";
if (!/^postgres(ql)?:$/.test(URL.parse(url)?.protocol ?? "")) throw new Error("DATABASE_URL has to be a postgres:// address");
process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE ??= loadConfig().secretsMasterKeyFilePath;
const db = createDb(url, { maxConnections: 1 });
try {
  for (const server of await runningServers(db)) say({ server: server.bootId, encryptsWith: server.keyId, since: server.startedAt });
  const { writing } = await writingKey(db);
  say({ everyServerEncryptsWith: writing, servers: (await assertServersWriteWith(db, writing)).length });
} catch (error) {
  // An error's text can repeat a statement with its values, or an address. Its code can't.
  say(error instanceof MasterKeyChangeRefused ? { notYet: error.message } : { failed: failureCode(error) });
  process.exitCode = 1;
} finally { await closeRegisteredClients(url, { scope: "database" }); }
