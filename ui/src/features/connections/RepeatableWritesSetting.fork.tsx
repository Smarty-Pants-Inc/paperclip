import { useId } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import type { ConnectionGrantsResponse } from "@paperclipai/shared";
import { describeError } from "@/api/errors";
import { toolsApi } from "@/api/tools";
import { InlineBanner } from "@/components/InlineBanner";
import { ToggleSwitch } from "@/components/ui/toggle-switch";

/** Fork: may an agent send a failed save again? The server says how it stands and who may change it; everybody else reads it. */
export function RepeatableWritesSetting({ connectionId, setting }: {
  connectionId: string;
  setting: NonNullable<ConnectionGrantsResponse["repeatableWrites"]>;
}) {
  const id = useId();
  const client = useQueryClient();
  const mutation = useMutation({
    mutationFn: (repeatableWrites: boolean) => toolsApi.updateConnection(connectionId, { repeatableWrites }),
    // Also after a refusal: somebody else may have changed it meanwhile.
    onSettled: () => client.invalidateQueries({ queryKey: ["tools"] }),
  });
  const title = "Agents may send a failed save again";
  return <section aria-label={title} className="space-y-2 rounded-2xl bg-muted/50 px-4 py-3">
    <div className="flex min-h-6 items-center justify-between gap-4 text-sm">
      {setting.canSet ? <label htmlFor={id}>{title}</label> : <span>{title}</span>}
      {setting.canSet
        ? <ToggleSwitch id={id} aria-describedby={`${id}-what`} checked={mutation.isPending ? mutation.variables : setting.on}
          disabled={mutation.isPending} onCheckedChange={(on) => mutation.mutate(on)} />
        : <span className="text-muted-foreground">{setting.on ? "On" : "Off"}</span>}
    </div>
    <p id={`${id}-what`} className="text-sm text-muted-foreground">
      When this is on, an agent may repeat a save that failed or got no clear answer, even if the entry then arrives twice.
    </p>
    {mutation.error && <div role="alert"><InlineBanner tone="danger">{describeError(mutation.error).body}</InlineBanner></div>}
  </section>;
}
