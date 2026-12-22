import { runInNewContext } from "node:vm";
import { LOCAL_OPERATOR_FRAGMENT_KEY } from "@paperclipai/shared/local-operator-constants";
import { expect, it } from "vitest";
import { DEVICE_STORAGE_KEYS } from "./device-storage";
import { EARLY_HEALTH_BOOTSTRAP_GLOBAL, EARLY_SESSION_BOOTSTRAP_GLOBAL } from "./issue-detail-preload-events";
import { preloadIssueDetail } from "./vite-issue-detail-preload";

const SHELL_READS = ["/api/health", "/api/auth/get-session"];
const OPERATOR = { [DEVICE_STORAGE_KEYS.localOperatorToken]: "synthetic-token" };

/** Runs the head script the build emits, as a browser would on a hard load of `pathname`. */
function hardLoad(pathname: string, { stored = {}, hash = "" }: { stored?: Record<string, string>; hash?: string } = {}) {
  const hook = preloadIssueDetail().transformIndexHtml;
  if (typeof hook !== "function") throw new Error("Missing HTML transform");
  const [tag] = hook.call({} as never, "", { bundle: { detail: {
    type: "chunk", fileName: "assets/issue-detail-fixture.js", moduleIds: ["/app/src/pages/IssueDetail.tsx"], imports: [],
  } } } as never) as { children: string }[];
  const fetched: string[] = [], win: Record<string, unknown> = { addEventListener: () => {} };
  runInNewContext(tag!.children, {
    URLSearchParams,
    location: { pathname, search: "", hash, origin: "https://board.example" },
    localStorage: { length: 0, key: () => null, getItem: (key: string) => stored[key] ?? null },
    fetch: (url: string) => { fetched.push(url); return Promise.resolve({ ok: true, json: () => Promise.resolve(null) }); },
    window: win,
    document: { createElement: () => ({}), head: { appendChild: () => {} }, addEventListener: () => {} },
  });
  return { shellReads: fetched.filter(url => SHELL_READS.includes(url)), win };
}

it.each(["/", "/PAP", "/PAP/dashboard", "/PAP/agents", "/PAP/company/settings", "/PAP/projects/one"])("starts the two shell reads once from the head on %s", pathname => {
  const { shellReads, win } = hardLoad(pathname);
  expect(shellReads).toEqual(SHELL_READS);
  expect(win[EARLY_HEALTH_BOOTSTRAP_GLOBAL]).toBeDefined();
  expect(win[EARLY_SESSION_BOOTSTRAP_GLOBAL]).toBeDefined();
});

it.each(["/auth", "/AUTH", "/Invite/abc", "/Board-Claim/abc", "/CLI-Auth/abc", "/Mcp-Connect/abc", "/OAuth-Handoff"])("starts no shell read on the public page %s, in any letter case", pathname => {
  expect(hardLoad(pathname).shellReads).toEqual([]);
});

// The page can't use these reads there: it sends the operator's token itself and would read both again.
it.each(["/PAP/dashboard", "/PAP/agents", "/PAP/inbox", "/PAP/issues/PAP-1", "/PAP/chats/helper"])("starts no shell read on %s in a browser signed in as the local operator", pathname => {
  expect(hardLoad(pathname, { stored: OPERATOR }).shellReads).toEqual([]);
  expect(hardLoad(pathname, { hash: `#${LOCAL_OPERATOR_FRAGMENT_KEY}=synthetic-token` }).shellReads).toEqual([]);
});
