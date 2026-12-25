import { createHash } from "node:crypto";

const REPO = "https://api.github.com/repos/paperclipai/paperclip";
const BOT_USER_ID = 7_000_001;
const sha = (seed: string) => createHash("sha1").update(seed).digest("hex");

type Run = { id: number; name: string; head_sha: string; status: string; conclusion: string | null;
  completed_at: string | null; external_id: string; app: { id: number }; output: { title: string; summary?: string }; html_url: string };
type FakePull = { number: number; state: string; draft: boolean; node_id: string; head: string; base: string;
  labels: string[]; files: string[]; ref: string;
  activity: Array<{ activity_type: "branch_creation" | "push"; ref: string; before: string; after: string; timestamp: string }> };

/** A GitHub repository held in memory: pulls, branch pushes and check runs. */
export function fakeRepository(appId: number, botLogin: string) {
  const pulls = new Map<number, FakePull>();
  const runs: Run[] = [];
  const requests: Array<{ method: string; url: string; name?: string; status?: string; conclusion?: string }> = [];
  const faults = new Map<number, { status: 422 | 429; remaining: number }>();
  let nextRun = 5000, clock = Date.parse("2026-01-01T00:00:00Z");
  const pullJson = (pull: FakePull) => ({ number: pull.number, state: pull.state, draft: pull.draft, node_id: pull.node_id,
    changed_files: pull.files.length, updated_at: pull.activity[0]!.timestamp,
    head: { sha: pull.head, ref: pull.ref, repo: { full_name: "paperclipai/paperclip" } },
    base: { ref: pull.base, sha: sha("base"), repo: { id: 97531, full_name: "paperclipai/paperclip", private: false, visibility: "public" } },
    labels: pull.labels.map(name => ({ name })), user: { id: 42, login: "octocat", type: "User" }, title: "Change", body: "" });
  const json = (body: unknown, status = 200) => Response.json(body, { status });
  const fetch = async (input: RequestInfo | URL, init?: RequestInit): Promise<Response | undefined> => {
    const url = String(input);
    const method = init?.method ?? "GET";
    const body = init?.body ? JSON.parse(String(init.body)) : undefined;
    if (url === `https://api.github.com/users/${encodeURIComponent(botLogin)}`)
      return json({ id: BOT_USER_ID, type: "Bot", login: botLogin });
    if (!url.startsWith(REPO)) return undefined;
    const path = url.slice(REPO.length);
    let match: RegExpExecArray | null;
    // https://docs.github.com/en/rest/checks/runs#list-check-runs-for-a-git-reference
    // The default is latest, not all. This repository has one suite per App
    // and head. An unfinished restart is current; compare completed_at for ends.
    if ((match = /^\/commits\/([0-9a-f]{40})\/check-runs(?:\?|$)/.exec(path))) {
      const query = new URL(url).searchParams;
      const name = query.get("check_name");
      const matching = runs.filter(run => run.head_sha === match![1] && (name === null || run.name === name));
      if (query.get("filter") === "all") return json({ total_count: matching.length, check_runs: matching });
      const latest = new Map<string, Run>();
      for (const run of matching) {
        const key = `${run.app.id}:${run.name}`;
        const prior = latest.get(key);
        if (!prior || !run.completed_at || (prior.completed_at && run.completed_at >= prior.completed_at)) latest.set(key, run);
      }
      return json({ total_count: latest.size, check_runs: [...latest.values()] });
    }
    if (path === "/check-runs" && method === "POST") {
      requests.push({ method, url, name: body.name, status: body.status, conclusion: body.conclusion });
      clock += 1000;
      const run: Run = { id: ++nextRun, name: body.name, head_sha: body.head_sha, status: body.status,
        conclusion: body.conclusion ?? null, completed_at: body.status === "completed" ? new Date(clock).toISOString() : null,
        external_id: body.external_id, app: { id: appId }, output: { title: body.output?.title ?? "", summary: body.output?.summary },
        html_url: `https://github.com/checks/${nextRun}` };
      runs.push(run);
      return json(run, 201);
    }
    if ((match = /^\/check-runs\/([0-9]+)$/.exec(path)) && method === "PATCH") {
      requests.push({ method, url, status: body.status, conclusion: body.conclusion });
      clock += 1000;
      const run = runs.find(item => item.id === Number(match![1]))!;
      Object.assign(run, { status: body.status, conclusion: body.conclusion ?? null, external_id: body.external_id,
        completed_at: body.status === "completed" ? new Date(clock).toISOString() : null, output: { title: body.output?.title ?? "", summary: body.output?.summary } });
      return json(run);
    }
    // https://docs.github.com/en/rest/repos/repos#list-repository-activities
    if (method === "GET" && path.startsWith("/activity?")) {
      const ref = new URL(url).searchParams.get("ref");
      const pull = [...pulls.values()].find(item => `refs/heads/${item.ref}` === ref);
      return json(pull?.activity.slice(0, 100) ?? []);
    }
    if (path.startsWith("/pulls?state=open"))
      return json([...pulls.values()].filter(pull => pull.state === "open").map(pullJson));
    if ((match = /^\/pulls\/([0-9]+)$/.exec(path))) {
      const number = Number(match[1]);
      const fault = faults.get(number);
      if (fault && fault.remaining > 0) {
        fault.remaining--;
        return fault.status === 429
          ? Response.json({ message: "You have exceeded a secondary rate limit.",
              documentation_url: "https://docs.github.com/rest/using-the-rest-api/rate-limits-for-the-rest-api" },
            { status: 429, headers: { "retry-after": "120" } })
          : json({ message: "Validation Failed", errors: [{ resource: "PullRequest", field: "number", code: "invalid" }],
              documentation_url: "https://docs.github.com/rest/pulls/pulls#get-a-pull-request" }, 422);
      }
      const pull = pulls.get(number);
      return pull ? json(pullJson(pull)) : json({ message: "Not Found" }, 404);
    }
    if ((match = /^\/pulls\/([0-9]+)\/files\?/.exec(path)))
      return json(pulls.get(Number(match[1]))!.files.map(filename => ({ filename, status: "modified",
        patch: "@@ -1 +1 @@\n-old\n+new" })));
    return undefined;
  };
  return {
    runs, fetch,
    addPull(number: number, head: string, labels: string[], files = ["src/math.ts"]) {
      const ref = `change/${number}`;
      const branch = `refs/heads/${ref}`;
      const activity: FakePull["activity"] = [{ activity_type: "branch_creation", ref: branch,
        before: "0".repeat(40), after: sha("base"), timestamp: new Date().toISOString() }];
      const pull = { number, state: "open", draft: true, node_id: `PR_${number}`, base: "master", labels, files, ref, activity,
        get head() { return activity[0]!.after; },
        set head(after: string) {
          // Redeliveries and other events for the same head are not pushes.
          const before = this.head;
          if (after !== before) activity.unshift({ activity_type: "push", ref: branch, before, after, timestamp: new Date().toISOString() });
        },
      };
      pull.head = head;
      pulls.set(number, pull);
      return pull;
    },
    failPullReads(number: number, status: 422 | 429, times: number) {
      faults.set(number, { status, remaining: times });
    },
    writes: () => requests.filter(item => item.method !== "GET"),
  };
}
