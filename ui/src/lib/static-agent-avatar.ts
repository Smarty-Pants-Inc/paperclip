import { shownCharacterVersion, type AgentAppearance, type AgentAvatarSize, type AgentAvatarView, type CharacterState } from "@paperclipai/shared";
import { agentAvatarUrl } from "@/lib/agent-avatar-url";
import { uiRefresh } from "@/lib/ui-refresh";

export function staticAgentAvatar(
  appearance: AgentAppearance,
  size: AgentAvatarSize,
  scale: 1 | 2,
  pose: CharacterState = "rest",
  muted = false,
  view: AgentAvatarView = uiRefresh ? "portrait" : "front",
) {
  // Only Paperclip's own character has a portrait to turn; a pack's still is one picture for every view.
  const mirrored = uiRefresh && view === "portrait" && !appearance.customAvatarAssetId && shownCharacterVersion(appearance.characterVersion) === "cap-v1";
  const sourceSize = mirrored && size < 48 ? 48 : size;
  return {
    src: agentAvatarUrl(appearance, sourceSize, scale, pose, muted, "transparent", view),
    transform: mirrored ? "scaleX(-1)" : undefined,
  };
}
