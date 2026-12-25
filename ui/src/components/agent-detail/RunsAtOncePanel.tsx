import { useEffect, useId, useState, type ReactNode } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { AGENT_DEFAULT_MAX_CONCURRENT_RUNS, isReservedRunsValue, type Agent } from "@paperclipai/shared";
import { agentsApi } from "@/api/agents";
import { describeError } from "@/api/errors";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { useToastActions } from "@/context/ToastContext";
import type { SavedRuns } from "@/lib/agent-configuration/follow-saved-runs";
import { queryKeys } from "@/lib/queryKeys";
import { AgentPanel } from "./AgentPanels";

const MOST_RUNS = 50; // The server's own bound for heartbeat.maxConcurrentRuns.
const ONE_RUN_PROVIDERS = ["openai_dot", "grok_bot", "muse"];

const record = (value: unknown) => (value && typeof value === "object" && !Array.isArray(value) ? value : {}) as Record<string, unknown>;

function NumberField({ label, value, onChange, valid, max, min, children }: {
  label: string; value: string; onChange: (value: string) => void; valid: boolean; min: number; max: number; children: ReactNode;
}) {
  const id = useId();
  return (
    <div className="min-w-0 space-y-1.5">
      <label htmlFor={id} className="block text-sm">{label}</label>
      <Input id={id} type="number" inputMode="numeric" min={min} max={max} step={1} value={value} onChange={event => onChange(event.target.value)}
        aria-invalid={!valid} aria-describedby={`${id}-note`} className="h-11 w-24 tabular-nums md:h-9" />
      <div id={`${id}-note`} className="space-y-1 text-xs text-muted-foreground">{children}</div>
    </div>
  );
}

/** The saved number, until the person types another one. What they typed stays, also when a new saved number arrives late. */
function useTyped(saved: string) {
  const [typed, setTyped] = useState<string | null>(null);
  if (typed === saved) setTyped(null);
  return [typed ?? saved, setTyped] as const;
}

/**
 * Fork: how many runs of an agent go on at once: `runtimeConfig.heartbeat.maxConcurrentRuns`, and `reservedRuns` for an admin of
 * the whole server, whose places are taken from every company on it. The "slots max" link of a waiting run opens this view.
 */
export function RunsAtOncePanel({ agent, mayGuarantee, busy, onDirtyChange, onSaved }: {
  agent: Agent; mayGuarantee: boolean;
  /** The text below is loading or saving the same settings. */
  busy?: boolean;
  onDirtyChange?: (dirty: boolean) => void;
  onSaved?: (runs: SavedRuns) => void;
}) {
  const queryClient = useQueryClient();
  const { pushToast } = useToastActions();
  const heartbeat = record(record(agent.runtimeConfig).heartbeat);
  const savedMaximum = String(heartbeat.maxConcurrentRuns ?? AGENT_DEFAULT_MAX_CONCURRENT_RUNS);
  const savedGuaranteed = String(heartbeat.reservedRuns ?? 0);
  const [maximum, setMaximum] = useTyped(savedMaximum);
  const [guaranteed, setGuaranteed] = useTyped(savedGuaranteed);
  const [done, setDone] = useState(false);

  const most = maximum.trim() === "" ? NaN : Number(maximum);
  const maximumValid = Number.isInteger(most) && most >= 1 && most <= MOST_RUNS;
  const sure = guaranteed.trim() === "" ? NaN : Number(guaranteed);
  const guaranteedValid = isReservedRunsValue(sure);
  const maximumChanged = maximum !== savedMaximum, guaranteedChanged = mayGuarantee && guaranteed !== savedGuaranteed;
  const changed = maximumChanged || guaranteedChanged;
  useEffect(() => { onDirtyChange?.(changed); }, [changed, onDirtyChange]);
  useEffect(() => () => onDirtyChange?.(false), [onDirtyChange]);

  const save = useMutation({
    // A save replaces the whole runtimeConfig: read it now, change only these numbers, and send the revision that was read.
    mutationFn: async (runs: SavedRuns) => {
      const current = await agentsApi.getConfiguration(agent.id, agent.companyId);
      const settings = record(current.runtimeConfig);
      await agentsApi.update(agent.id, { expectedConfigurationRevision: current.configurationRevision,
        runtimeConfig: { ...settings, heartbeat: { ...record(settings.heartbeat), ...runs } } }, agent.companyId);
    },
    onSuccess: async (_saved, runs) => {
      onSaved?.(runs);
      await Promise.all([queryKeys.agents.detail(agent.id), queryKeys.agents.detail(agent.urlKey), queryKeys.agents.configRevisions(agent.id),
        queryKeys.agents.list(agent.companyId)].map(queryKey => queryClient.invalidateQueries({ queryKey })));
      setDone(true);
    },
    onError: error => pushToast({ title: "Save failed", body: describeError(error).body, tone: "error" }),
  });

  const ready = changed && !busy && !save.isPending && maximumValid && (!mayGuarantee || guaranteedValid);
  if (agent.adapterType === "paperclip_runner" && ONE_RUN_PROVIDERS.includes(String(record(agent.adapterConfig).provider))) return null;
  return (
    <AgentPanel title="Runs at once" aria-label="Runs at once">
      <form noValidate className="px-(--agent-detail-module-inset) pb-(--agent-detail-module-inset)"
        onSubmit={event => {
          event.preventDefault();
          if (ready) save.mutate({ ...(maximumChanged ? { maxConcurrentRuns: most } : {}), ...(guaranteedChanged ? { reservedRuns: sure } : {}) });
        }}>
        <div className="grid gap-5 sm:grid-cols-2">
          <NumberField label="Maximum" value={maximum} onChange={value => { setMaximum(value); setDone(false); }} valid={maximumValid} min={1} max={MOST_RUNS}>
            <p>More than this many wait in line.</p>
            {!maximumValid ? <p role="alert" className="text-destructive">{`Enter a whole number from 1 to ${MOST_RUNS}.`}</p> : null}
          </NumberField>
          {mayGuarantee ? (
            <NumberField label="Guaranteed" value={guaranteed} onChange={value => { setGuaranteed(value); setDone(false); }} valid={guaranteedValid} min={0} max={10}>
              <p>Up to this many of this agent’s runs start even when the server is full. With 0, they all wait their turn.</p>
              {!guaranteedValid ? <p role="alert" className="text-destructive">Enter a whole number from 0 to 10.</p>
                : maximumValid && sure > most ? <p>{`Only ${most} can run at once, so more than ${most} has no effect.`}</p> : null}
            </NumberField>
          ) : null}
        </div>
        <div className={changed || done ? "pt-4" : undefined}>
          {changed ? <Button type="submit" size="sm" className="h-11 px-4 md:h-9" disabled={!ready}>{save.isPending ? "Saving…" : "Save"}</Button> : null}
          <p role="status" className="flex h-11 items-center text-sm text-muted-foreground empty:absolute empty:h-0 md:h-9">{done && !changed ? "Saved" : null}</p>
        </div>
      </form>
    </AgentPanel>
  );
}
