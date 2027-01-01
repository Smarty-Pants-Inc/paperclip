import { useEffect, useRef, useState } from "react";
import { CHARACTER_VERSIONS, resolveAgentAppearance, type Agent, type AgentAppearance } from "@paperclipai/shared";
import { cn } from "@/lib/utils";
export type MountLook = (host: HTMLElement, options: LookOptions) => { update(options: LookOptions): void; destroy(): void };

export interface LookOptions { name: string; appearance: AgentAppearance; onSave(appearance: AgentAppearance): Promise<unknown> }

/** The character pack's own control for an agent's look. Without a pack there is nothing to choose, and nothing shows. */
export function AgentLook({ agent, onSave }: { agent: Agent; onSave: LookOptions["onSave"] }) {
  const host = useRef<HTMLDivElement>(null), view = useRef<ReturnType<MountLook>>(undefined);
  const options = useRef<LookOptions>(undefined);
  options.current = { name: agent.name, appearance: resolveAgentAppearance(agent.appearance, agent.id), onSave };
  // The control loads after the page. For an agent that wears a pack's set, what stands below stays out of sight until it
  // is in, so that nothing is seen to move. Its height is the pack's own, so no room of a fixed size would fit it. After
  // 3 seconds it shows anyway: a download that stalls must not keep the instructions out of reach.
  const [waiting, setWaiting] = useState(true);
  useEffect(() => {
    let gone = false;
    setWaiting(true);
    const late = setTimeout(() => setWaiting(false), 3000);
    if (CHARACTER_VERSIONS.length > 1) void import("@/lib/character-pack").then((pack) => {
      if (!gone && host.current) view.current = (pack as { mountLook?: MountLook | null }).mountLook?.(host.current, options.current!);
    }).catch(() => { /* No WebGL 2: the still shows, and the agent keeps its look. */ }).finally(() => { if (!gone) setWaiting(false); });
    return () => { gone = true; clearTimeout(late); view.current?.destroy(); view.current = undefined; };
  }, [agent.id]);
  useEffect(() => { view.current?.update(options.current!); }, [agent.name, agent.appearance]);
  return <div ref={host} className={cn("mb-6 empty:hidden", waiting && options.current.appearance.characterVersion !== "cap-v1" && "[&~*]:invisible")} />;
}
