import { parentPort } from "node:worker_threads";
import path from "node:path";
import { pathToFileURL } from "node:url";
import sharp from "sharp";
import { renderAgentSvg } from "@paperclipai/shared/cliplab/static";
import { PAPERCLIP_DARK_AVATAR_BACKGROUND } from "@paperclipai/shared";
import type { AgentAvatarRequest } from "./agent-avatars.js";

/** A pack draws the stills of its own sets: `still(request, sharp)` in `still.mjs` of its stills folder returns the PNG. */
async function packStill(request: AgentAvatarRequest): Promise<Buffer> {
  const { still } = await import(pathToFileURL(path.join(process.env.PAPERCLIP_CHARACTER_STILLS_DIR ?? "", "still.mjs")).href);
  return still(request, sharp);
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
