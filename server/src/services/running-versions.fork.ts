import { createHash } from "node:crypto";
import type { Db } from "@paperclipai/db";
import type { IssueExecutionMonitorState } from "@paperclipai/shared";
import { sql } from "drizzle-orm";
import { readBuildCommit } from "../build-commit.js";
import { crossProcessWorkEnabled } from "./cross-process-work.js";
import type { Watch } from "./github-wake-name.fork.js";

export type Versions = NonNullable<NonNullable<IssueExecutionMonitorState["github"]>["versions"]>;
export type VersionState = Versions["names"][string];
type Boot = { boot: string; commit: string | null; started: number };
export type Fleet = { key: string; servers: Boot[]; builds: string[] };
const started = Math.floor(Date.now() - process.uptime() * 1000);

export async function readFleet(db: Pick<Db, "execute">): Promise<Fleet> {
  // Count boots, not sessions or unexpired leases. A boot can still be
  // starting (no controller row), idle or draining. Never assemble a SHA
  // from fragments belonging to different sessions or databases.
  const servers: Boot[] = crossProcessWorkEnabled() ? await db.execute<Boot>(sql`
    with fresh as materialized (select pg_stat_clear_snapshot()), sessions as materialized (
      select pid, substring(application_name from 11) as boot, backend_start
      from fresh cross join pg_stat_activity where datname = current_database()
        and application_name ~ '^paperclip:[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$'
    ), versions as (
      select pid, string_agg(lpad(to_hex(objid::bigint), 8, '0'), '' order by classid) as sha
      from pg_locks where locktype = 'advisory' and granted and mode = 'ShareLock'
        and objsubid = 2 and classid between ${0x52554e30} and ${0x52554e34}
      group by pid having count(*) = 5 and count(distinct classid) = 5
    )
    select s.boot, case when count(distinct v.sha) = 1 then min(v.sha) end as commit,
      floor(extract(epoch from coalesce(c.started_at, min(s.backend_start))) * 1000)::float8 as started
    from sessions s left join versions v using (pid) left join controller_instances c on c.boot_id = s.boot
    where c.stopped_at is null and c.fenced_at is null
    group by s.boot, c.started_at order by s.boot`)
    : [{ boot: "local", commit: readBuildCommit(), started }];
  const key = createHash("sha256").update(JSON.stringify(servers.map(s => [s.boot, s.commit]))).digest("hex");
  return { key, servers, builds: [...new Set(servers.flatMap(s => s.commit ? [s.commit] : []))] };
}

export type VersionAnswer = { kind: "version"; state: VersionState; message?: string; notice?: string };
export const mixedInterval = 600_000;

// A provisional boot blocks delivery immediately. Only a confirmed miss
// resets a running delay; a connection coming up must not erase it.
export function versionAnswer(watch: Watch, fleet: Fleet, state: VersionState, now: number,
  initial: boolean): VersionAnswer {
  const missing = fleet.builds.find(sha => !state.contains?.[sha]);
  const unknown = fleet.servers.filter(s => !s.commit);
  const result: VersionAnswer = { kind: "version", state };
  delete state.retryAt;
  if (missing || unknown.length || !fleet.servers.length) {
    if (missing || unknown.some(s => now - s.started >= mixedInterval)) delete state.since;
    result.notice = `${watch.name}: Not in the version that runs now (${missing?.slice(0, 7) ?? "unknown"}). If it comes in under another title, this can't see it, and only your date counts.`;
    return result;
  }
  state.since ??= initial ? Math.min(now, Math.max(...fleet.servers.map(s => s.started))) : now;
  const count = fleet.servers.length;
  const since = new Date(state.since).toISOString().slice(0, 16).replace("T", " ");
  const version = fleet.builds.map(b => b.slice(0, 7)).join(", ");
  const line = `${watch.name.slice(8).split("+")[0]} is running on all ${count} server${count === 1 ? "" : "s"} since ${since} UTC (version ${version})`;
  if (state.since + watch.hours! * 3_600_000 <= now) result.message = line;
  else result.notice = line + `; waiting for ${watch.hours}h.`;
  return result;
}

export function versionDeadline(fleet: Fleet, versions: Versions, watches: Watch[], now: number) {
  const unknown = !fleet.servers.length || fleet.servers.some(s => !s.commit);
  let next = (unknown && crossProcessWorkEnabled()) || fleet.builds.length > 1 ? now + mixedInterval : Infinity;
  for (const watch of watches) {
    const state = versions.names[watch.name];
    if (state?.retryAt) next = Math.min(next, state.retryAt);
    else if (!unknown && state?.since !== undefined) next = Math.min(next, state.since + watch.hours! * 3_600_000);
  }
  versions.at = Number.isFinite(next) ? next : null;
}
