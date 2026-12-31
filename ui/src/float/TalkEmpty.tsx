import type { Agent } from "@paperclipai/shared";
import { AgentAvatar } from "@/components/AgentAvatar";
import { isFloat } from "./float";
import { Empty } from "./parts";

/** A chat or a task before its first message. Without the Float look, `otherwise` stays. */
export function TalkEmpty({ agent, chat, otherwise }: { agent?: Pick<Agent, "id" | "name" | "appearance"> | null; chat: boolean; otherwise: string }) {
  if (!isFloat()) return otherwise;
  return (
    <Empty picture={agent ? <AgentAvatar agent={agent} name={agent.name} size={64} /> : undefined} title={agent?.name ?? "Nothing here yet"}>
      {!agent ? "Write the first message below." : chat ? "Nothing here yet. Ask anything." : "Nothing here yet. Write below if you want to add something."}
    </Empty>
  );
}
