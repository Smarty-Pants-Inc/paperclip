import { useEffect, useId, useMemo, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import type { AgentSecretBindingPolicyMode, AgentSecretBindingPolicyView } from "@paperclipai/shared";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { NativeSelect } from "@/components/ui/select";
import { ApiError } from "../../api/client";
import { secretsApi } from "../../api/secrets";
import { queryKeys } from "../../lib/queryKeys";
import { agentAccessPolicyChange } from "./agent-access-policy-change";

const MODE_LABELS: Record<AgentSecretBindingPolicyMode, string> = {
  automatic: "It applies with no person (after the target’s open conversations end)",
  approval: "A person approves each one",
};

/**
 * The company's agent secret binding policy, for company admins: whether an
 * agent's request to use an existing company secret, for itself or one of its
 * reports, applies at once or waits for a person, and which secrets always
 * wait. The server answers only company admins; for anyone else this renders
 * nothing.
 */
export function AgentAccessPolicy({ companyId }: { companyId: string }) {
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

  if (!saved) return null;

  const secrets = (secretsQuery.data ?? []).filter((secret) => secret.status !== "deleted");
  const toggle = (secretId: string, checked: boolean) => {
    const next = new Set(currentIds);
    if (checked) next.add(secretId);
    else next.delete(secretId);
    setMarkedIds([...next]);
  };

  return (
    <section aria-label="Agent access to secrets" className="flex flex-col gap-3">
      <h2 className="text-xs font-medium text-muted-foreground">Agent access to existing secrets</h2>
      <label htmlFor={`${fieldId}-mode`} className="flex max-w-xl flex-col gap-1.5 text-sm font-medium">
        When an agent passes on a secret it already uses, to itself under another name or to one of
        its reports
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
        <p className="text-sm font-medium">Always ask a person first for these secrets</p>
        <p className="text-xs text-muted-foreground">
          Tick every secret that holds a client’s or another party’s data. You decide this, for the
          secrets you have now and each one you add; agents never do. A new secret starts unticked.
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
            {secretsQuery.isPending ? "Loading secrets…" : "No company secrets yet."}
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
