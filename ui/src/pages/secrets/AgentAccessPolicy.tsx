import { useEffect, useId, useMemo, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import type { AgentSecretBindingPolicyMode, AgentSecretBindingPolicyView, AgentSecretSortChoice } from "@paperclipai/shared";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { NativeSelect } from "@/components/ui/select";
import { ApiError } from "../../api/client";
import { secretsApi } from "../../api/secrets";
import { queryKeys } from "../../lib/queryKeys";
import { agentAccessPolicyChange } from "./agent-access-policy-change";
import { useKeyWords } from "@/float/key-words";

const MODE_LABELS: Record<AgentSecretBindingPolicyMode, string> = {
  automatic: "It applies with no person (after the target’s open conversations end)",
  approval: "A person approves each one",
};

/**
 * The company's agent secret binding policy, for company admins: whether an
 * agent's request to use an existing company secret, for itself or one of its
 * reports, applies at once or waits for a person, which secrets always wait,
 * and the secrets not sorted yet, which wait until an admin sorts each once.
 * The server answers only company admins; for anyone else this renders
 * nothing.
 */
export function AgentAccessPolicy({ companyId }: { companyId: string }) {
  const say = useKeyWords();
  const fieldId = useId();
  const queryClient = useQueryClient();
  const policyQuery = useQuery({
    queryKey: queryKeys.secrets.agentBindingPolicy(companyId),
    queryFn: () => secretsApi.getAgentSecretBindingPolicy(companyId),
    enabled: Boolean(companyId),
    retry: (count, error) => !(error instanceof ApiError && (error.status === 401 || error.status === 403)) && count < 2,
  });
  const secretsQuery = useQuery({
    queryKey: queryKeys.secrets.list(companyId),
    queryFn: () => secretsApi.list(companyId),
    enabled: Boolean(companyId) && policyQuery.isSuccess,
  });

  const saved = policyQuery.data;
  const savedIds = useMemo(() => saved?.personApprovalSecrets.map((secret) => secret.id) ?? [], [saved]);
  const [mode, setMode] = useState<AgentSecretBindingPolicyMode | null>(null);
  const [markedIds, setMarkedIds] = useState<string[] | null>(null);
  useEffect(() => {
    setMode(null);
    setMarkedIds(null);
  }, [saved]);

  const currentMode = mode ?? saved?.mode ?? "automatic";
  const currentIds = markedIds ?? savedIds;
  const change = saved ? agentAccessPolicyChange(saved, currentMode, currentIds) : null;
  const dirty = change !== null;

  // Sends only what this admin changed, with the revision it was read at. If
  // another admin changed the policy meanwhile, the server refuses (409) and
  // the setting is read again, so this view never undoes their change.
  const save = useMutation({
    mutationFn: () => {
      if (!change) throw new Error("Nothing to save.");
      return secretsApi.updateAgentSecretBindingPolicy(companyId, change);
    },
    onSuccess: (next: AgentSecretBindingPolicyView) => {
      queryClient.setQueryData(queryKeys.secrets.agentBindingPolicy(companyId), next);
    },
    onError: (error) => {
      if (error instanceof ApiError && error.status === 409) {
        void queryClient.invalidateQueries({ queryKey: queryKeys.secrets.agentBindingPolicy(companyId) });
      }
    },
  });
  const staleSave = save.error instanceof ApiError && save.error.status === 409;

  // Sorts one secret not sorted yet, at once, with the revision
  // the list was read at; a stale view is refused (409) and read again.
  const sort = useMutation({
    mutationFn: (input: { secretId: string; as: AgentSecretSortChoice }) => {
      if (!saved) throw new Error("Nothing to sort.");
      // Only the sort is sent; the marks part stays undefined, so the request body leaves it out.
      return secretsApi.updateAgentSecretBindingPolicy(companyId, {
        expectedRevision: saved.revision,
        personApprovalSecretIds: undefined,
        sort: [input],
      });
    },
    onSuccess: (next: AgentSecretBindingPolicyView) => {
      queryClient.setQueryData(queryKeys.secrets.agentBindingPolicy(companyId), next);
    },
    onError: (error) => {
      if (error instanceof ApiError && error.status === 409) {
        void queryClient.invalidateQueries({ queryKey: queryKeys.secrets.agentBindingPolicy(companyId) });
      }
    },
  });
  const staleSort = sort.error instanceof ApiError && sort.error.status === 409;

  if (!saved) return null;

  const unsortedIds = new Set(saved.unsortedSecrets.map((secret) => secret.id));
  // A secret not sorted yet is sorted below, not marked here.
  const secrets = (secretsQuery.data ?? [])
    .filter((secret) => secret.status !== "deleted" && !unsortedIds.has(secret.id));
  const toggle = (secretId: string, checked: boolean) => {
    const next = new Set(currentIds);
    if (checked) next.add(secretId);
    else next.delete(secretId);
    setMarkedIds([...next]);
  };

  return (
    <section aria-label={say("Agent access to secrets")} className="flex flex-col gap-3">
      <h2 className="text-xs font-medium text-muted-foreground">{say("Agent access to existing secrets")}</h2>
      {saved.unsortedSecrets.length > 0 ? (
        <div className="flex max-w-xl flex-col gap-2">
          <p className="text-sm font-medium">{say("Sort these secrets once")}</p>
          <p className="text-xs text-muted-foreground">
            {say("No admin has sorted these secrets yet. Until you sort one, every agent request to use it waits for a person. Sort each as fine for agents, or as holding a client’s or another party’s data, which always asks a person first.")}
          </p>
          <ul className="flex flex-col gap-1.5">
            {saved.unsortedSecrets.map((secret) => (
              <li key={secret.id} className="flex flex-wrap items-center gap-2 text-sm">
                <span className="min-w-0 flex-1 break-all">{secret.name}</span>
                <Button
                  size="sm"
                  variant="outline"
                  disabled={sort.isPending || save.isPending}
                  onClick={() => sort.mutate({ secretId: secret.id, as: "fine_for_agents" })}
                  aria-label={`Sort ${secret.name} as fine for agents`}
                >
                  Fine for agents
                </Button>
                <Button
                  size="sm"
                  variant="outline"
                  disabled={sort.isPending || save.isPending}
                  onClick={() => sort.mutate({ secretId: secret.id, as: "client_data" })}
                  aria-label={`Sort ${secret.name} as client data`}
                >
                  Client data
                </Button>
              </li>
            ))}
          </ul>
          {sort.error ? (
            <p className="text-xs text-destructive" role="alert">
              {staleSort
                ? "Another admin changed this setting, so your choice wasn’t saved. The list now shows their change; choose again."
                : sort.error instanceof Error
                  ? sort.error.message
                  : "The choice couldn’t be saved. Try again."}
            </p>
          ) : null}
        </div>
      ) : null}
      <label htmlFor={`${fieldId}-mode`} className="flex max-w-xl flex-col gap-1.5 text-sm font-medium">
        {say("When an agent gives one of the company’s secrets to itself or to one of its reports")}
        <NativeSelect
          id={`${fieldId}-mode`}
          value={currentMode}
          onChange={(event) => setMode(event.target.value as AgentSecretBindingPolicyMode)}
          disabled={save.isPending}
          className="font-normal"
        >
          <option value="automatic">{MODE_LABELS.automatic}</option>
          <option value="approval">{MODE_LABELS.approval}</option>
        </NativeSelect>
      </label>
      <div className="flex max-w-xl flex-col gap-2">
        <p className="text-sm font-medium">{say("Always ask a person first for these secrets")}</p>
        <p className="text-xs text-muted-foreground">
          {say("Tick every secret that holds a client’s or another party’s data. You decide this, for the secrets you have now and each one you add; agents never do. A new secret starts unticked. A secret you have not sorted yet is listed above instead.")}
        </p>
        {secrets.length > 0 ? (
          <ul className="flex flex-col gap-1.5">
            {secrets.map((secret) => (
              <li key={secret.id}>
                <label className="flex items-center gap-2 text-sm">
                  <Checkbox
                    checked={currentIds.includes(secret.id)}
                    onCheckedChange={(checked) => toggle(secret.id, checked === true)}
                    disabled={save.isPending}
                    aria-label={`Always ask a person first for ${secret.name}`}
                  />
                  <span className="break-all">{secret.name}</span>
                </label>
              </li>
            ))}
          </ul>
        ) : (
          <p className="text-xs text-muted-foreground">
            {say(secretsQuery.isPending ? "Loading secrets…" : "No company secrets yet.")}
          </p>
        )}
      </div>
      {save.error ? (
        <p className="text-xs text-destructive" role="alert">
          {staleSave
            ? "Another admin changed this setting, so yours wasn’t saved. It now shows their change; make yours again."
            : save.error instanceof Error
              ? save.error.message
              : "The setting couldn’t be saved. Try again."}
        </p>
      ) : null}
      <div>
        <Button size="sm" disabled={!dirty || save.isPending} onClick={() => save.mutate()}>
          {save.isPending ? "Saving…" : "Save agent access"}
        </Button>
      </div>
    </section>
  );
}
