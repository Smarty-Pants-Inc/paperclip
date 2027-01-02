// Fork: operator-only maintenance; never echo a driver error or command argument. See docs/deploy/secrets.md.
import "../secrets/onepassword-token-startup.js";
import { closeRegisteredClients, createDb } from "@paperclipai/db";
import { loadConfig } from "../config.js";
import { failureCode } from "../secrets/master-key-startup.fork.js";
import { assertServersWriteWith, MasterKeyChangeRefused, runningServers, writingKey } from "../secrets/master-key-servers.fork.js";
import { olderValuesLeft, retireReadOnlyKeys, sealAgainRound } from "../secrets/master-key-change.fork.js";

const say = (line: object) => console.log(JSON.stringify({ at: new Date().toISOString(), ...line }));
const command = process.argv[2];
const option = (flag: string, fallback: number) => {
  const argument = process.argv.find(arg => arg.startsWith(flag + "="));
  const value = argument ? Number(argument.slice(flag.length + 1)) : fallback;
  if (!Number.isFinite(value) || value < 0) throw new MasterKeyChangeRefused("invalid_rate_or_quiet_period");
  return value;
};
const url = process.env.DATABASE_URL ?? "";
try {
  if (!/^postgres(ql)?:$/.test(URL.parse(url)?.protocol ?? "")) throw new MasterKeyChangeRefused("invalid_database_url");
  process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE ??= loadConfig().secretsMasterKeyFilePath;
  const db = createDb(url, { maxConnections: 1 });
  if (!command) {
    for (const { bootId, keyId, startedAt } of await runningServers(db)) say({ server: bootId, encryptsWith: keyId, since: startedAt });
    const { writing } = await writingKey(db);
    say({ everyServerEncryptsWith: writing, servers: (await assertServersWriteWith(db, writing)).length });
  } else if (command === "count") {
    say(await olderValuesLeft(db));
  } else if (command === "encrypt-again") {
    const stop = new AbortController();
    for (const signal of ["SIGINT", "SIGTERM"] as const) process.once(signal, () => stop.abort());
    const result = await sealAgainRound(db, {
      signal: stop.signal, quietMinutes: option("--quiet-minutes", 10), megabytesPerSecond: option("--megabytes-per-second", 20),
      onTable: (_, encryptedAgain) => { if (encryptedAgain) say({ encryptedAgain }); },
    });
    say({ encryptedAgain: result.sealedAgain, unreadable: result.unreadable, leftForLater: result.leftForLater, stopped: result.stopped });
    if (result.stopped || result.leftForLater) process.exitCode = 3;
  } else if (command === "retire") {
    say(await retireReadOnlyKeys(db));
  } else throw new MasterKeyChangeRefused("unknown_command");
} catch (error) {
  if (error instanceof MasterKeyChangeRefused) say(command ? { refused: error.diagnostic } : { notYet: error.message });
  else say({ failed: failureCode(error) });
  process.exitCode = 1;
} finally { if (url) await closeRegisteredClients(url, { scope: "database" }); }
