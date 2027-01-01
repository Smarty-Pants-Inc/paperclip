import { useState } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import type { McpConnection } from "@paperclipai/shared";
import { publicMcpApi } from "@/api/publicMcp";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { ANALYTICS_NO_CAPTURE_CLASS } from "@/lib/analytics/privacy";

export function AssistantConnectionName({ connection }: { connection: McpConnection }) {
  const client = useQueryClient();
  const [draft, setDraft] = useState<string | null>(null);
  const value = draft ?? connection.name ?? "";
  const rename = useMutation({
    mutationFn: () => publicMcpApi.rename(connection.id, value.trim() || null),
    onSuccess: ({ name }) => {
      client.setQueryData<McpConnection[]>(["mcp-connections"], rows =>
        rows?.map(row => row.id === connection.id ? { ...row, name } : row));
      setDraft(null);
    },
  });

  return (
    <form className={ANALYTICS_NO_CAPTURE_CLASS} onSubmit={event => {
      event.preventDefault();
      rename.mutate();
    }}>
      <div className="flex items-end gap-2">
        <label className="space-y-1 text-sm">
          Connection name
          <Input value={value} maxLength={80} placeholder="No name yet"
            disabled={rename.isPending} onChange={event => setDraft(event.target.value)} />
        </label>
        <Button type="submit" size="sm" disabled={rename.isPending || value.trim() === (connection.name ?? "")}>
          Save name
        </Button>
      </div>
      <p className="text-xs text-muted-foreground">Activity shows this name when a tool is called, even if the change fails.</p>
      {rename.error && <p role="alert" className="text-sm text-destructive">Couldn’t save the name. Try again.</p>}
    </form>
  );
}
