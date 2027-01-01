import { ApiError } from "./api-error";

export type Account = { id: string; name: string; email: string };
/** `prefix` is the one of its task numbers. The page shows it where another company of the same server reads the same. */
export type Company = { id: string; name: string; prefix?: string };
export type Choice = { local: string; remote: string };
export type AccountLink = {
  id: string;
  state: "linked" | "waiting" | "failed" | "ended" | "key_changed" | "unavailable";
  other?: Account;
  peer?: string;
  reason?: string;
  canUnlink: boolean;
  /** Only in the page's list: this sign-in can still link the companies that are left. */
  canFinish?: boolean;
  deadline: string;
  /** `linked` only in the page's list: the link of these two companies stands as well. */
  companies: (Choice & { linked?: boolean })[];
};
export type LinkPage = {
  account: Account;
  fresh: boolean;
  enabled: boolean;
  companies: Company[];
  links: AccountLink[];
  legacy: { company: string; companyId: string; remote: string; id: string; peer: string; stopped: string | null }[];
};

const reasons: Record<string, string | undefined> = {
  company_setting_off: "Company links are off.",
  member_inactive: "Not an active member.",
  no_primary_agent: "No main agent.",
  link_limit: "The link limit was reached.",
  link_change_limit: "The hourly limit was reached.",
  peer_conflict: "Already linked to another account.",
  claim_expired: "The code expired.",
  claim_replayed: "The code was already used.",
  paused: "Company links are paused.",
  stopped: "Links are stopped.",
};

/** This page's own sentence for a code that it knows, wherever the code came from. */
export const reasonFor = (code: unknown) => typeof code === "string" && Object.hasOwn(reasons, code) ? reasons[code] : undefined;
/** The code of a refusal, if there is a sentence for it. Only this code goes on to the other server's page. */
export function codeOf(error: unknown) {
  const code = error instanceof ApiError ? (error.body as { code?: string } | null)?.code : undefined;
  return reasonFor(code) && code;
}

export async function linkRequest<T>(action = "", body?: unknown, base = "/api/person-links"): Promise<T> {
  const result = await fetch(base + (action ? "/" + action : ""), {
    method: body ? "POST" : "GET", credentials: "same-origin", redirect: "error",
    cache: "no-store", referrerPolicy: "no-referrer", headers: { "content-type": "application/json" },
    body: body ? JSON.stringify(body) : undefined,
  });
  if (!result.ok) {
    // Preserve a client refusal even when an intermediary sent no JSON.
    const data = await result.json().catch(() => null);
    throw new ApiError(reasonFor(data?.code) ?? "Could not confirm this step. Check your account and try again.", result.status, { code: data?.code });
  }
  return result.json();
}
