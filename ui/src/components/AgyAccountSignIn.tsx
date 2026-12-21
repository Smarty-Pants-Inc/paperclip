import { useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { aiConnectionsApi } from "@/api/ai-connections";
import { api, ApiError } from "@/api/client";
import { describeError } from "@/api/errors";
import { OnboardingLoginCard } from "@/components/AdapterLoginChrome";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { ANALYTICS_NO_CAPTURE_CLASS } from "@/lib/analytics/privacy";
import { useCopyAction } from "@/lib/use-copy-action";

interface Assignment {
  agentId: string;
  agentName: string;
  osUser: string;
  environmentName: string;
}
type Available = Assignment & { connectionId: null; environmentId: string };
type Connected = Assignment & { connectionId: string; account: string; terminalCommand: string | null; needsDirectAccess: boolean };
/** `reason` says why `signedIn` is null; an older provider pack sends none and gave null only for a session bus. */
type AccountStatus = { signedIn: boolean | null; creditsOff: boolean; reason?: "session_bus" | "status_unanswered" | "credits_on" | "credits_unconfirmed" };

function accountsPath(companyId: string) {
  return `/companies/${companyId}/ai-connections`;
}

export function AgyAccountSignIn({ companyId, userId }: { companyId: string; userId: string }) {
  const accounts = useQuery({
    queryKey: ["agy-accounts", companyId, userId],
    queryFn: ({ signal }) => api.get<(Available | Connected)[]>(`${accountsPath(companyId)}/agy`, { signal, fresh: true, cache: "no-store" }),
  });
  if (accounts.error) {
    if (accounts.error instanceof ApiError && accounts.error.status === 403) return null;
    return <div role="alert" className="flex flex-wrap items-center gap-2 text-sm">
      Couldn’t load assigned Gemini accounts.
      <Button variant="outline" onClick={() => void accounts.refetch()}>Retry</Button>
    </div>;
  }
  if (!accounts.data?.length) return null;
  return (
    <section aria-label="Gemini accounts" className={ANALYTICS_NO_CAPTURE_CLASS}>
      <h2 className="px-4 text-sm font-semibold">Gemini accounts</h2>
      <ul className="divide-y divide-border">
        {accounts.data.map(seat => (
          <li key={seat.connectionId ?? seat.osUser} className="flex min-w-0 flex-col gap-3 p-4 text-sm">
            <div className="flex min-w-0 flex-col gap-1">
              {seat.connectionId !== null && <h3 className="break-all font-medium">{seat.account}</h3>}
              <p className="break-words text-muted-foreground">
                <code className="break-all font-mono">{seat.osUser}</code> on {seat.environmentName} · {seat.agentName}
              </p>
            </div>
            {seat.connectionId === null
              ? <AddAccount companyId={companyId} seat={seat} />
              : <Account companyId={companyId} userId={userId} seat={seat} />}
          </li>
        ))}
      </ul>
      <div className="grid gap-1 px-4 text-xs text-muted-foreground">
        <p>Google’s CLI leaves paid credits off by default and may omit that setting at startup. This build requests credits off with a launch flag for operator-managed agy ACP sessions.</p>
        <p>The board can’t verify Google’s effective setting. Check credits and account telemetry in agy’s <code className="font-mono">/config</code>.</p>
      </div>
    </section>
  );
}

function AddAccount({ companyId, seat }: { companyId: string; seat: Available }) {
  const client = useQueryClient();
  const [editing, setEditing] = useState(false);
  const [email, setEmail] = useState("");
  const add = useMutation({
    mutationFn: () => aiConnectionsApi.create(companyId, {
      name: `Gemini · ${seat.osUser}`, provider: "google", method: "subscription", ownership: "shared",
      agentIds: [seat.agentId], allAgents: false, agyOsUser: seat.osUser,
      agyEnvironmentId: seat.environmentId, agyAccountEmail: email.trim(),
    }),
    onSuccess: async () => {
      await Promise.all(["agy-accounts", "ai-connections", "tools"].map(key =>
        client.invalidateQueries({ queryKey: key === "tools" ? [key] : [key, companyId] })));
    },
  });
  if (!editing) return <Button className="self-start" onClick={() => setEditing(true)}>Add Gemini account</Button>;
  return (
    <form className="flex flex-col gap-3" onSubmit={event => { event.preventDefault(); if (!add.isPending) add.mutate(); }}>
      <label className="flex flex-col gap-1">
        Google account email
        <Input type="email" autoComplete="off" required maxLength={254} value={email} disabled={add.isPending}
          onChange={event => setEmail(event.target.value)} />
        <span className="text-xs text-muted-foreground">This labels the account. Sign in separately to connect it.</span>
      </label>
      {add.error && <p role="alert" className="text-destructive">{describeError(add.error).body}</p>}
      <div className="flex flex-wrap items-center justify-between gap-2">
        <Button type="button" variant="ghost" disabled={add.isPending} onClick={() => { setEditing(false); setEmail(""); add.reset(); }}>Cancel</Button>
        <Button type="submit" disabled={add.isPending || !email.trim()}>{add.isPending ? "Adding…" : "Add account"}</Button>
      </div>
    </form>
  );
}

function Account({ companyId, userId, seat }: { companyId: string; userId: string; seat: Connected }) {
  const client = useQueryClient();
  const clipboard = useCopyAction();
  const path = `${accountsPath(companyId)}/${seat.connectionId}/agy`;
  const queryKey = ["agy-status", companyId, userId, seat.connectionId];
  const status = useQuery({
    queryKey, refetchOnWindowFocus: false,
    queryFn: ({ signal }) => api.get<AccountStatus>(`${path}/status`, { signal, fresh: true, cache: "no-store", timeoutMs: 50_000 }),
  });
  const denied = status.error instanceof ApiError && status.error.status === 403;
  const command = denied ? null : seat.terminalCommand;
  const credits = useMutation({
    mutationFn: () => api.post<AccountStatus>(`${path}/credits-off`, {}),
    onSuccess: data => { client.setQueryData(queryKey, data); },
  });
  const busy = status.isFetching || credits.isPending;
  return (
    <>
      {status.isPending ? <p role="status">Checking account…</p> : status.error ? (
        <p role="alert" className="text-destructive">{describeError(status.error).body}</p>
      ) : (
        <div role="status" className="flex flex-wrap gap-2">
          <Badge variant="secondary" className="max-w-full shrink whitespace-normal">
            {status.data.signedIn === null
              ? status.data.reason === "credits_on" ? "Sign-in not checked: credits are on"
                : status.data.reason === "credits_unconfirmed" ? "Sign-in not checked: credits not confirmed off"
                : status.data.reason === "status_unanswered" ? "Sign-in unknown: the sign-in check did not answer"
                : "Sign-in unknown: this host user has a session bus"
              : status.data.signedIn ? "Signed in" : "Not signed in, or this host user has a session bus"}
          </Badge>
          <Badge variant="secondary">Credits off at launch</Badge>
          <Badge variant="secondary">Telemetry off at launch</Badge>
        </div>
      )}
      {status.data && !status.data.signedIn && status.data.reason !== "status_unanswered" && status.data.reason !== "credits_on"
        && status.data.reason !== "credits_unconfirmed" && (
        <a className="self-start text-xs underline underline-offset-4" target="_blank" rel="noopener noreferrer"
          href="https://github.com/Smarty-Pants-Inc/paperclip/blob/fix-line/docs/adapters/antigravity.md#operator-managed-host-let-agy-own-google-sign-in">
          Operator note: session bus
        </a>
      )}
      <OnboardingLoginCard revealTogether instruction={command ? (
        <span className="grid gap-1">
          {status.data?.reason === "credits_on" ? <span>Set credits off below, then check sign-in.</span>
            : status.data?.reason === "credits_unconfirmed" ? <span>Credits not confirmed off: set credits off below, then check sign-in.</span>
            : status.data?.signedIn === null ? <span>Check the account environment before signing in again.</span> : (
            <span>{status.data?.signedIn ? "Renew sign-in" : "Sign in with Google"}: run this line in Terminal. Enter the code only in agy.</span>
          )}
          {seat.needsDirectAccess && <span>Needs SSH access as <code className="break-all font-mono">{seat.osUser}</code>.</span>}
        </span>
      ) : "Ask the operator to check the assigned SSH host before signing in."}>
        {command && <code dir="ltr" className="select-all whitespace-pre-wrap wrap-anywhere font-mono text-xs">{command}</code>}
        {clipboard.failed && <p role="alert">Couldn’t copy the command. Select and copy it above.</p>}
        <div className="flex flex-wrap items-center justify-between gap-2">
          {command && <Button variant="outline" onClick={() => void clipboard.copy(command)}>
            {clipboard.copied ? "Copied" : "Copy command"}
          </Button>}
          <Button disabled={busy} onClick={() => { credits.reset(); void status.refetch(); }}>
            {status.isFetching ? "Checking…" : "Check sign-in"}
          </Button>
        </div>
      </OnboardingLoginCard>
      {credits.error && <p role="alert" className="text-destructive">{describeError(credits.error).body}</p>}
      {status.data && !status.data.creditsOff && (
        <div className="flex flex-wrap items-center justify-between gap-2">
          <p className="text-xs text-muted-foreground">Can’t confirm both saved credit settings are off.</p>
          <Button variant="outline" disabled={busy} onClick={() => credits.mutate()}>{credits.isPending ? "Setting credits off…" : "Set credits off"}</Button>
        </div>
      )}
    </>
  );
}
