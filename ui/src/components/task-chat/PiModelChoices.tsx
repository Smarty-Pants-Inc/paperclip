import { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { Check } from "lucide-react";
import type { IssuePiSelectionRow } from "@paperclipai/shared";
import { issuesApi } from "@/api/issues";
import { queryKeys } from "@/lib/queryKeys";
import { piModelName, DEFAULT_COMPOSER_RUN_SETTINGS, EFFORT_LABELS, type ComposerRunSettings } from "./composer-run-settings";

export function usePiModelChoices(issueId: string | null | undefined, agentId: string, open: boolean) {
  return useQuery({
    queryKey: queryKeys.issues.piSelectionRows(issueId ?? "", agentId),
    queryFn: () => issuesApi.piSelectionRows(issueId!, agentId),
    enabled: Boolean(issueId && agentId && open),
    staleTime: 0,
    retry: false,
  });
}

export function selectedPiRow(rows: IssuePiSelectionRow[] | undefined, selected: ComposerRunSettings) {
  const binding = selected.aiConnection;
  return rows?.find(row => (selected.model ? piModelName(row.model) === piModelName(selected.model) : row.isAgentDefault)
    && (!binding || (row.aiConnection?.connectionId === binding.connectionId && row.aiConnection.grantId === binding.grantId)));
}

export function piPick(row: IssuePiSelectionRow, effort: string | null): ComposerRunSettings {
  return { model: row.model, effort, aiConnection: row.aiConnection, fast: false };
}

const familyNames = { anthropic: "Claude", openai: "OpenAI", deepseek: "DeepSeek", gemini: "Gemini" };

export function PiModelChoices({ choices, selected, onChange }: {
  choices: ReturnType<typeof usePiModelChoices>;
  selected: ComposerRunSettings;
  onChange: (settings: ComposerRunSettings) => void;
}) {
  const [search, setSearch] = useState("");
  const [needsLevel, setNeedsLevel] = useState<string>();
  const query = search.trim().toLowerCase();
  if (choices.isError) return <div role="alert" className="space-y-2 p-2 text-sm">
    <p>{choices.error.message}</p>
    <button type="button" className="rounded-md px-2 py-1 hover:bg-accent" onClick={() => void choices.refetch()}>Reload models</button>
  </div>;
  if (!choices.data || choices.isFetching) return <p role="status" className="p-2 text-sm">Loading models…</p>;
  const active = selectedPiRow(choices.data, selected);
  const inherited = choices.data.find(row => row.isAgentDefault)?.level;
  const rows = choices.data.filter(row => row.model.toLowerCase().includes(query));
  const choose = (row: IssuePiSelectionRow) => {
    if (!row.available) return;
    if (row.isAgentDefault) {
      onChange(DEFAULT_COMPOSER_RUN_SETTINGS);
    } else {
      const level = selected.effort ?? inherited;
      if (!level || !row.levels.includes(level)) {
        setNeedsLevel(row.model);
        return;
      }
      onChange(piPick(row, level));
    }
    setNeedsLevel(undefined);
  };
  return <>
    <input type="search" aria-label="Search or paste a model ID" placeholder="Search or paste a model ID"
      value={search} onChange={event => { setSearch(event.target.value); setNeedsLevel(undefined); }}
      onKeyDown={event => {
        if (event.key !== "Enter") return;
        event.preventDefault();
        const exact = rows.find(row => piModelName(row.model).toLowerCase() === piModelName(query));
        if (exact) choose(exact);
      }}
      className="my-2 h-9 w-full rounded-md border border-border bg-background px-2 text-sm focus-visible:ring-2 focus-visible:ring-ring" />
    <div className="min-h-0 max-h-60 overflow-y-auto overscroll-contain touch-pan-y" role="listbox" aria-label="Models">
      {rows.map((row, index) => <div key={row.model} role="presentation">
        {row.family && row.family !== rows[index - 1]?.family
          ? <div className="px-2 pt-2 text-xs text-muted-foreground">{familyNames[row.family]}</div> : null}
        <button type="button" role="option" aria-selected={active === row} disabled={!row.available}
          onClick={() => choose(row)}
          className="flex w-full items-center gap-2 rounded-md px-2 py-2 text-left text-sm hover:bg-accent focus-visible:ring-2 focus-visible:ring-ring disabled:opacity-60">
          <span className="min-w-0 flex-1 break-words">
            <span className="block font-medium">{piModelName(row.model)}</span>
            {row.isAgentDefault ? <span className="block text-xs text-muted-foreground">Use agent default</span> : null}
            {!row.available ? <span className="block text-xs text-destructive">Unavailable: {row.unavailableReason}</span> : null}
            {row.notice ? <span className="block text-xs text-muted-foreground">{row.notice}</span> : null}
          </span>
          {active === row ? <Check className="size-4 shrink-0" /> : null}
        </button>
      </div>)}
      {!rows.length ? <p className="p-2 text-sm text-muted-foreground">No matching model.</p> : null}
    </div>
    {rows.filter(row => row.available && row.model === needsLevel).map(row =>
      <div key={row.model} className="p-2 text-xs">
        <p role="status">Choose a level for {piModelName(row.model)}.</p>
        <div className="flex flex-wrap gap-1">{row.levels.map(level =>
          <button key={level} type="button" className="rounded-md p-2 hover:bg-accent focus-visible:ring-2 focus-visible:ring-ring"
            onClick={() => { setNeedsLevel(undefined); onChange(piPick(row, level)); }}>{EFFORT_LABELS[level] ?? level}</button>)}</div>
      </div>)}
  </>;
}
