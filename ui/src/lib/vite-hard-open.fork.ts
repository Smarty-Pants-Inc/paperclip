import path from "node:path";
import { build } from "esbuild";
import type { Plugin } from "vite";

// Inline the observer before the app runs. No blocking request or change to the
// app's chunks. The server hashes the final inline bytes for each HTML response.
export function timeHardOpens(): Plugin {
  let root: string;
  return {
    name: "paperclip-hard-open-timing",
    configResolved(config) { root = config.root; },
    async transformIndexHtml() {
      const { outputFiles } = await build({
        entryPoints: [path.resolve(root, "src/lib/hard-open.fork.ts")],
        bundle: true, format: "iife", target: "es2022", minify: true, write: false,
      });
      return [{ tag: "script", attrs: { "data-open-timing": true }, injectTo: "head", children: outputFiles[0].text }];
    },
  };
}
