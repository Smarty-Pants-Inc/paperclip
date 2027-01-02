import { createHash } from "node:crypto";
import { z } from "zod";
import type { Db } from "@paperclipai/db";
import type { Watch } from "./github-wake-name.fork.js";
import type { Fleet, VersionState } from "./running-versions.fork.js";

const sha = z.string().regex(/^[0-9a-f]{40}$/);
const commit = z.object({
  sha, commit: z.object({ author: z.object({ date: z.string().datetime({ offset: true }) }), message: z.string() }),
}).transform(row => ({
  sha: row.sha,
  // Keep no GitHub text, only the exact rebase identity.
  identity: createHash("sha256").update(JSON.stringify([
    Math.floor(Date.parse(row.commit.author.date) / 1000), row.commit.message.split(/\r?\n/, 1)[0],
  ])).digest("hex"),
}));
type Commit = z.infer<typeof commit>;
const pull = z.object({ state: z.enum(["open", "closed"]), merged: z.boolean(),
  merge_commit_sha: sha.nullish(), commits: z.number().int().nonnegative().optional() });
const part = z.intersection(commit, z.object({ parents: z.array(z.unknown()) }));
const comparison = z.object({ status: z.enum(["ahead", "identical", "behind", "diverged"]) });
export class UnavailableVersion extends Error {}
class UnlistedBuild extends Error {}
export class RetryVersion extends Error {
  constructor(readonly after?: number) { super(); }
}
type Get = (path: string) => Promise<unknown>;

// Share immutable results, including concurrent requests. Ignore failures:
// an interrupted request, denial or malformed page isn't a negative answer.
// The booking also carries its answers between servers and releases.
type Cache = {
  builds: Map<string, Promise<boolean>>;
  compares: Map<string, Promise<boolean>>;
  histories: Map<string, Promise<{ ids: Map<string, string>; last: boolean }>>;
  commits: Map<string, Promise<Commit>>;
  pulls: Map<string, Promise<z.infer<typeof pull>>>;
  parts: Map<string, Promise<Commit[]>>;
};
const caches = new WeakMap<Db, Cache>();
function remember<T>(map: Map<string, Promise<T>>, key: string, limit: number, read: () => Promise<T>) {
  const hit = map.get(key);
  if (hit) return hit;
  if (map.size >= limit) map.delete(map.keys().next().value!);
  const result = read().catch(error => {
    if (map.get(key) === result) map.delete(key);
    throw error;
  });
  map.set(key, result);
  return result;
}

export async function checkVersions(db: Db, watch: Watch, fleet: Fleet, previous: VersionState | undefined,
  login: string, get: Get): Promise<VersionState & { open?: boolean }> {
  let cache = caches.get(db);
  if (!cache) caches.set(db, cache = {
    builds: new Map(), compares: new Map(), histories: new Map(), commits: new Map(), pulls: new Map(), parts: new Map(),
  });
  const state: VersionState = previous?.login === login
    ? { ...previous, contains: { ...previous.contains }, ...(previous.twins ? { twins: { ...previous.twins } } : {}) }
    : { login, contains: {} };
  const builds = fleet.builds.filter(build => state.contains![build] === undefined);
  if (!builds.length && previous?.login === login) return state;
  const readCommit = (id: string) => remember(cache.commits, login + id, 4096, async () => {
    const result = commit.parse(await get("commits/" + id));
    if (result.sha !== id) throw new RetryVersion();
    return result;
  });
  const pr = watch.number ? "pulls/" + watch.number : null;
  const info = pr ? await remember(cache.pulls, login + pr, 2048, async () => {
    const result = pull.parse(await get(pr));
    if (result.state === "closed" && !result.merged) throw new UnavailableVersion("The pull request was closed without a merge.");
    return result;
  }) : null;
  if (info && !info.merged) cache.pulls.delete(login + pr);
  if (!builds.length && watch.sha) await readCommit(watch.sha);

  const changes = () => {
    const key = login + pr;
    return remember(cache.parts, key, 2048, async () => {
      // GitHub truncates the pull commits endpoint at 250. Never infer
      // containment from a prefix or a merge-only list.
      if (!info?.commits || info.commits > 250) throw new UnavailableVersion();
      const parts: Commit[] = [];
      const seen = new Set<string>();
      for (let page = 1; seen.size < info.commits && page <= 3; page++) {
        const rows = z.array(part).parse(await get(`${pr}/commits?per_page=100&page=${page}`));
        for (const row of rows) {
          seen.add(row.sha);
          if (row.parents.length < 2) parts.push({ sha: row.sha, identity: row.identity });
        }
        if (rows.length < 100) break;
      }
      if (seen.size !== info.commits) throw new RetryVersion();
      if (!parts.length) throw new UnavailableVersion();
      if (!info.merged) cache.parts.delete(key);
      return parts;
    });
  };

  // A build can have commits that GitHub never gets. That says nothing about
  // the change, and nothing about the next build: leave it unanswered.
  const listed = (build: string) => remember(cache.builds, login + build, 512, () => readCommit(build).then(() => true, error => {
    if (error instanceof UnavailableVersion) return false;
    throw error;
  }));
  for (const build of builds) {
    if (await cache.builds.get(login + build) === false) {
      if (watch.sha) await readCommit(watch.sha);
      continue;
    }
    const ancestor = (id: string) => remember(cache.compares, login + id + build, 32_768, async () => {
      const path = `compare/${id}...${build}?per_page=1&page=2`;
      try {
        const { status } = comparison.parse(await get(path));
        return status === "identical" || status === "ahead";
      } catch (error) {
        // No common ancestor can also return 404. Verify both endpoints
        // before treating that as a negative comparison.
        if (!(error instanceof UnavailableVersion)) throw error;
        await readCommit(id);
        if (!await listed(build)) throw new UnlistedBuild();
        return false;
      }
    });
    // Page lazily: a booking that found its title on page one shouldn't
    // wait for page thirty. Keep completed pages across a timeout.
    const twin = async (change: Commit) => {
      for (let page = 1; page <= 30; page++) {
        const { ids, last } = await remember(cache.histories, login + build + ":" + page, 1920, async () => {
          const rows = z.array(commit).parse(await get(`commits?sha=${build}&per_page=100&page=${page}`));
          if (!rows.length && page === 1) throw new UnavailableVersion();
          return { ids: new Map(rows.map(row => [row.identity, row.sha.slice(0, 7)])), last: rows.length < 100 };
        });
        const found = ids.get(change.identity);
        if (found) return found;
        if (last) break;
      }
      return null;
    };
    // A reworked commit often keeps its time and title. Remember that this was
    // the match, so that the wake can say so.
    const equivalent = async (change: Commit) => {
      const found = await twin(change);
      if (found) (state.twins ??= {})[build] ??= found;
      return found !== null;
    };
    try {
      if (watch.sha) {
        state.contains![build] = await ancestor(watch.sha) || await equivalent(await readCommit(watch.sha));
      } else if (info?.merged && info.merge_commit_sha && await ancestor(info.merge_commit_sha)) {
        state.contains![build] = true;
      } else {
        let all = true;
        for (const change of await changes()) {
          if (!await ancestor(change.sha) && !await equivalent(change)) { all = false; break; }
        }
        state.contains![build] = all;
      }
    } catch (error) {
      if (!(error instanceof UnlistedBuild)) throw error;
    }
  }
  return info && !info.merged ? { ...state, open: true } : state;
}
