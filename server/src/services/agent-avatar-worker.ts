import { parentPort } from "node:worker_threads";
import { readFile } from "node:fs/promises";
import path from "node:path";
import sharp from "sharp";
import { renderAgentSvg } from "@paperclipai/shared/cliplab/static";
import { PAPERCLIP_DARK_AVATAR_BACKGROUND } from "@paperclipai/shared";
import type { AgentAvatarRequest } from "./agent-avatars.js";

/** A pack's set ships stills baked from its live renderer: `<dir>/<version>/<pose>-<size>@<scale>x.png`, else `<pose>-1024.png` resized. */
async function packStill(request: AgentAvatarRequest) {
  const dir = path.join(process.env.PAPERCLIP_CHARACTER_STILLS_DIR ?? "", path.basename(request.appearance.characterVersion));
  const pose = request.muted ? "muted" : request.pose, pixels = request.size * request.scale;
  return readFile(path.join(dir, `${pose}-${request.size}@${request.scale}x.png`))
    .catch(() => sharp(path.join(dir, `${pose}-1024.png`)).resize(pixels, pixels).toBuffer());
}

parentPort!.on("message", async (request: AgentAvatarRequest) => {
  try {
    const image = request.appearance.characterVersion === "cap-v1"
      ? sharp(Buffer.from(renderAgentSvg(request.appearance, request.size, request.scale, request.pose, request.muted, request.view)))
      : sharp(await packStill(request));
    if (request.background === "paperclip-dark") image.flatten({ background: PAPERCLIP_DARK_AVATAR_BACKGROUND });
    const png = await image.png().toBuffer();
    parentPort!.postMessage({ png });
  } catch (error) {
    parentPort!.postMessage({ error: error instanceof Error ? error.message : "Avatar rendering failed" });
  }
});
