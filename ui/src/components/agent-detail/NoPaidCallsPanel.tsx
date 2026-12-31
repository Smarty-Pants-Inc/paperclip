import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import type { Agent } from "@paperclipai/shared";
import { agentsApi } from "@/api/agents";
import { describeError } from "@/api/errors";
import { ToggleField } from "@/components/agent-config-primitives";
import { useToastActions } from "@/context/ToastContext";
import { queryKeys } from "@/lib/queryKeys";
import { AgentPanel } from "./AgentPanels";

/**
 * Fork: an operator says of a script agent's script that it makes no paid calls. It is said of the settings that are read here
 * and shown beside it, so the save sends their revision. Not part of the settings form, whose save writes everything it once read.
 */
export function NoPaidCallsPanel({ agent, busy }: { agent: Agent; /** The form above has changes that are not saved yet. */ busy: boolean }) {
  const queryClient = useQueryClient();
  const { pushToast } = useToastActions();
  const { data: read, isFetching } = useQuery({
    queryKey: [...queryKeys.agents.detail(agent.id), "no-paid-calls", agent.adapterConfig],
    queryFn: () => agentsApi.getConfiguration(agent.id, agent.companyId),
  });
  const save = useMutation({
    mutationFn: (says: boolean) => agentsApi.update(agent.id, { noPaidCalls: says,
      ...(says ? { expectedConfigurationRevision: read!.configurationRevision } : {}) }, agent.companyId),
    onError: error => pushToast({ title: "Save failed", body: describeError(error).body, tone: "error" }),
    onSettled: () => Promise.all([queryKeys.agents.detail(agent.id), queryKeys.agents.detail(agent.urlKey), queryKeys.agents.configRevisions(agent.id)]
      .map(queryKey => queryClient.invalidateQueries({ queryKey }))),
  });
  if (!read) return null;
  const { command, args, cwd, env, callsNoModel } = read.adapterConfig as Record<string, unknown>;
  const script = [command, ...(Array.isArray(args) ? args.map(part => JSON.stringify(part)) : [])].join(" ");
  const variables = Object.keys(env && typeof env === "object" ? env : {});
  return (
    <AgentPanel title="Paid calls" aria-label="Paid calls" className="mt-3">
      <fieldset disabled={busy || isFetching || save.isPending} className="space-y-3 px-(--agent-detail-module-inset) pb-(--agent-detail-module-inset) disabled:opacity-60">
        <ToggleField label="This script makes no paid calls" checked={typeof callsNoModel === "string"} onChange={says => save.mutate(says)} />
        <div className="space-y-1 break-all text-xs">
          <code className="block">{script}</code>
          {typeof cwd === "string" && cwd ? <p>Folder: <code>{cwd}</code></p> : null}
          {variables.length > 0 ? <p>Variables: <code>{variables.join(", ")}</code></p> : null}
        </div>
        <p className="text-xs text-muted-foreground">
          Turn it on only if the script calls no model and no other paid service. Its runs then cost a known $0. A cost the script reports itself is
          still recorded. A change of the command, arguments, folder or environment turns it off. It does not cover a run whose task, routine, project or
          execution environment changes these settings or adds variables.
        </p>
        {busy ? <p className="text-xs text-muted-foreground">Save the changes above first.</p> : null}
      </fieldset>
    </AgentPanel>
  );
}
