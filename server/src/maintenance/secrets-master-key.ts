// Fork: encrypts what an earlier secrets master key encrypted again with the current one. See docs/deploy/secrets.md.
// First: the 1Password provider's token leaves the environment before this program starts any process.
import "../secrets/onepassword-token-startup.js";
import { closeRegisteredClients, createDb } from "@paperclipai/db";
import { loadConfig } from "../config.js";
import { localEncryptedMasterKeyIds } from "../secrets/local-encrypted-provider.js";
import { failureCode } from "../secrets/master-key-startup.fork.js";
import { acceptKey, MasterKeyChangeRefused, MasterKeyChangeTakenOver, olderValuesLeft, retireReadOnlyKeys, sealAgainRound } from "../secrets/master-key-change.fork.js";

const number = (flag: string, otherwise: number) => {
  const text = process.argv.find((arg) => arg.startsWith(`${flag}=`))?.slice(flag.length + 1);
  const value = text === undefined ? otherwise : Number(text);
  if (!Number.isFinite(value) || value < 0) throw new Error(`${flag} must be a number of 0 or more`);
  return value;
};
const say = (line: Record<string, unknown>) => console.log(JSON.stringify({ at: new Date().toISOString(), ...line }));

const command = process.argv[2];
const url = process.env.DATABASE_URL;
if (!url) throw new Error("DATABASE_URL must explicitly select the database");
// The driver would repeat a malformed address, with its password, in its own error.
if (!/^postgres(ql)?:$/.test(URL.parse(url)?.protocol ?? "")) throw new Error("DATABASE_URL is not a postgres:// address");
process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE ??= loadConfig().secretsMasterKeyFilePath;
const db = createDb(url, { maxConnections: 2 });
const stop = new AbortController();
for (const signal of ["SIGINT", "SIGTERM"] as const) process.once(signal, () => stop.abort());
try {
  try { localEncryptedMasterKeyIds(); } catch { throw new MasterKeyChangeRefused("The secrets master key settings are missing or not valid."); }
  if (command === "count") {
    const left = await olderValuesLeft(db);
    for (const row of left) say(row);
    say({ stillOnAnotherKey: left.reduce((sum, row) => sum + row.values, 0), ofThemUnreadable: left.reduce((sum, row) => sum + row.unreadable, 0) });
  } else if (command === "encrypt-again") {
    const result = await sealAgainRound(db, { quietMinutes: number("--quiet-minutes", 10), megabytesPerSecond: number("--megabytes-per-second", 20),
      signal: stop.signal, onTable: (table, encryptedAgain) => { if (encryptedAgain) say({ table, encryptedAgain }); } });
    say({ encryptedAgain: result.sealedAgain, unreadable: result.unreadable, leftForLater: result.leftForLater, stopped: result.stopped });
    // 3: not everything is done yet. Start it again.
    if (result.stopped || result.leftForLater > 0) process.exitCode = 3;
  } else if (command === "retire") {
    say(await retireReadOnlyKeys(db));
  } else if (command === "accept-key") {
    say(await acceptKey(db, process.argv.find((arg) => arg.startsWith("--key="))?.slice(6) ?? ""));
  } else {
    throw new Error("Say what to do: count, encrypt-again, retire or accept-key");
  }
} catch (error) {
  if (error instanceof MasterKeyChangeRefused || error instanceof MasterKeyChangeTakenOver) say({ refused: error.message });
  else {
    // An error's text can repeat a statement with its values, or an address. Its code can't.
    say({ failed: failureCode(error) });
  }
  process.exitCode = 1;
} finally { await closeRegisteredClients(url, { scope: "database" }); }
