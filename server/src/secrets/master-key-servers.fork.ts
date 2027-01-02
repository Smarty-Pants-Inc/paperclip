import { desc, sql } from "drizzle-orm";
import { controllerInstances, secretsMasterKeys, type Db } from "@paperclipai/db";
import { controllerInstanceEffectiveExpirySql } from "../services/controller-instance-lease.js";
import { localEncryptedMasterKeyIds } from "./local-encrypted-provider.js";
import { SERVER_GONE_AFTER_MINUTES } from "./master-key-startup.fork.js";

// Fork. For the time of a change of the secrets master key: which key counts, and which one each running server encrypts
// with. Only reads.

type Reader = Pick<Db, "select" | "execute">;
export class MasterKeyChangeRefused extends Error {
  constructor(message: string, readonly diagnostic = message) { super(message); }
}
/** `keyId` is null for a server that has made no note: one of an older release, or from before the change began. */
export type MasterKeyServer = { bootId: string; keyId: string | null; startedAt: string; surveyed: boolean };

/** This process's writing key, once the servers' own record agrees that it is the current one. */
export async function writingKey(db: Reader) {
  const ids = localEncryptedMasterKeyIds();
  const [newest] = await db.select().from(secretsMasterKeys).orderBy(desc(secretsMasterKeys.writingSince)).limit(1);
  if (!newest) throw new MasterKeyChangeRefused("No change of the secrets master key has begun on this instance.", "no_registered_writer");
  if (newest.keyId !== ids[0]) {
    throw new MasterKeyChangeRefused(`This program would encrypt with ${ids[0]}, but the server that started last encrypts with ${newest.keyId}. Give both the same keys.`, "writing_key_changed");
  }
  return { ids, writing: ids[0]!, record: newest };
}

/**
 * Servers that still run, as far as the database can show: by their own notes, by the lease of a server without one, and
 * by their open connections, which carry the server's id. An idle server lets its lease lapse while it lives on.
 */
export async function runningServers(db: Reader): Promise<MasterKeyServer[]> {
  return [...await db.execute<MasterKeyServer>(sql`
    with connected as (select substr(application_name, 11) as boot_id, min(backend_start) as since from pg_stat_activity
      where datname = current_database() and application_name like 'paperclip:%' group by 1)
    select boot_id as "bootId", key_id as "keyId", started_at::text as "startedAt",
      recovery_disk is not null and older_files is not null as surveyed from secrets_master_key_servers s
      where (stopped_at is null and seen_at > clock_timestamp() - make_interval(mins => ${SERVER_GONE_AFTER_MINUTES}::int))
        or exists (select 1 from connected c where c.boot_id = s.boot_id)
    union all select boot_id, null, min(since)::text, false from (
      select boot_id, coalesce(since, now()) as since from connected
      union all select ${controllerInstances.bootId}, ${controllerInstances.startedAt} from ${controllerInstances}
        where ${controllerInstances.stoppedAt} is null and ${controllerInstances.fencedAt} is null and ${controllerInstanceEffectiveExpirySql()} > clock_timestamp()
      ) o where not exists (select 1 from secrets_master_key_servers s where s.boot_id = o.boot_id) group by boot_id`)];
}

/** Every running server has to encrypt with the key named `writing`. */
export async function assertServersWriteWith(db: Reader, writing: string): Promise<MasterKeyServer[]> {
  const servers = await runningServers(db), others = servers.filter((server) => server.keyId !== writing);
  if (others.length > 0) {
    throw new MasterKeyChangeRefused(`${others.length} running servers do not encrypt with ${writing} yet (${others.map((server) => server.keyId ?? "no note").join(", ")}). `
      + `Restart them first. A server that was killed counts as gone after ${SERVER_GONE_AFTER_MINUTES} minutes.`, `other_or_unknown_writers: ${others.length}`);
  }
  return servers;
}
