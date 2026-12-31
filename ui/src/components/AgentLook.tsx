import { useEffect, useRef } from "react";
import { CHARACTER_VERSIONS, resolveAgentAppearance, type Agent, type AgentAppearance } from "@paperclipai/shared";
export type MountLook = (host: HTMLElement, options: LookOptions) => { update(options: LookOptions): void; destroy(): void };

export interface LookOptions { name: string; appearance: AgentAppearance; onSave(appearance: AgentAppearance): Promise<unknown> }

/** The character pack's own control for an agent's look. Without a pack there is nothing to choose, and nothing shows. */
export function AgentLook({ agent, onSave }: { agent: Agent; onSave: LookOptions["onSave"] }) {
  const host = useRef<HTMLDivElement>(null), view = useRef<ReturnType<MountLook>>(undefined);
  const options = useRef<LookOptions>(undefined);
  options.current = { name: agent.name, appearance: resolveAgentAppearance(agent.appearance, agent.id), onSave };
  useEffect(() => {
    let gone = false;
    if (CHARACTER_VERSIONS.length > 1) void import("@/lib/character-pack").then((pack) => {
      if (!gone && host.current) view.current = (pack as { mountLook?: MountLook | null }).mountLook?.(host.current, options.current!);
    }).catch(() => { /* No WebGL 2: the still shows, and the agent keeps its look. */ });
    return () => { gone = true; view.current?.destroy(); view.current = undefined; };
  }, [agent.id]);
  useEffect(() => { view.current?.update(options.current!); }, [agent.name, agent.appearance]);
  return <div ref={host} className="mb-6 empty:hidden" />;
}
