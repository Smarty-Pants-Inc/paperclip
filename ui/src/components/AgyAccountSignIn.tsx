import { useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { aiConnectionsApi } from "@/api/ai-connections";
import { api, ApiError } from "@/api/client";
import { describeError } from "@/api/errors";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { ANALYTICS_NO_CAPTURE_CLASS } from "@/lib/analytics/privacy";

interface Assignment {
  agentId: string;
  agentName: string;
  osUser: string;
  environmentName: string;
}
type Available = Assignment & { connectionId: null; environmentId: string };
type Connected = Assignment & { connectionId: string; account: string };
type AccountStatus = { signedIn: boolean; creditsOff: boolean };

function accountsPath(companyId: string) {
  return `/companies/${companyId}/ai-connections`;
}

export function AgyAccountSignIn({ companyId, userId }: { companyId: string; userId: string }) {
  const accounts = useQuery({
    queryKey: ["agy-accounts", companyId, userId],
    queryFn: ({ signal }) => api.get<(Available | Connected)[]>(`${accountsPath(companyId)}/agy`, { signal, fresh: true, cache: "no-store" }),
    retry: false,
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
      <p className="px-4 text-xs text-muted-foreground">
        Agent runs start with telemetry off. Check the account setting in <code className="font-mono">/config</code> in agy.
      </p>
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
  const path = `${accountsPath(companyId)}/${seat.connectionId}/agy`;
  const queryKey = ["agy-status", companyId, userId, seat.connectionId];
  const status = useQuery({
    queryKey, retry: false, refetchOnWindowFocus: false,
    queryFn: ({ signal }) => api.get<AccountStatus>(`${path}/status`, { signal, fresh: true, cache: "no-store", timeoutMs: 50_000 }),
  });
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
          <Badge variant="secondary">{status.data.signedIn ? "Signed in" : "Sign-in required"}</Badge>
          <Badge variant="secondary">{status.data.creditsOff ? "Credits off" : "Credits not confirmed off"}</Badge>
          <Badge variant="secondary">Telemetry off at launch</Badge>
        </div>
      )}
      {credits.error && <p role="alert" className="text-destructive">{describeError(credits.error).body}</p>}
      {status.data && !status.data.signedIn && <p>Run <code className="font-mono">agy login --no-browser</code> as <code className="font-mono">{seat.osUser}</code> on {seat.environmentName}, then check the status again.</p>}
      <div className="flex flex-wrap items-center gap-2">
        <Button variant="outline" disabled={busy} onClick={() => { credits.reset(); void status.refetch(); }}>Check status</Button>
        {status.data && !status.data.creditsOff && (
          <Button variant="outline" disabled={busy} onClick={() => credits.mutate()}>{credits.isPending ? "Setting credits off…" : "Set credits off"}</Button>
        )}
      </div>
    </>
  );
}
