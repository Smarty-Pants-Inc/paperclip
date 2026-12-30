import path from "node:path";
import { build } from "esbuild";
import type { HtmlTagDescriptor, Plugin } from "vite";

// Inline what runs before the app: a chat's last screen, which asks the server first of all, and the observer of a hard
// open. No blocking request or change to the app's chunks. The server hashes the final inline bytes for each HTML response.
export function runBeforeTheApp(): Plugin {
  let root: string;
  const inline = async (file: string, tag: Partial<HtmlTagDescriptor>): Promise<HtmlTagDescriptor> => {
    const { outputFiles } = await build({
      entryPoints: [path.resolve(root, "src/lib", file)],
      bundle: true, format: "iife", target: "es2022", minify: true, write: false,
    });
    return { tag: "script", ...tag, children: outputFiles[0].text };
  };
  return {
    name: "paperclip-before-the-app",
    configResolved(config) { root = config.root; },
    transformIndexHtml: () => Promise.all([
      inline("last-screen-early.fork.ts", { attrs: { "data-last-screen": true }, injectTo: "head-prepend" }),
      inline("hard-open.fork.ts", { attrs: { "data-open-timing": true }, injectTo: "head" }),
    ]),
  };
}
