// MADE UP, like the list beside it: the stills of the made-up sets are Paperclip's own drawing in the asked palette.
// The server calls this as it calls a pack's still.mjs (PAPERCLIP_CHARACTER_STILLS_DIR).
import { renderAgentSvg } from "../../../packages/shared/src/cliplab/static.ts";

export async function still({ appearance, size, scale, pose, muted, view }, sharp) {
  const svg = renderAgentSvg({ ...appearance, characterVersion: "cap-v1" }, size, scale, pose, muted, view);
  return sharp(Buffer.from(svg)).png().toBuffer();
}
