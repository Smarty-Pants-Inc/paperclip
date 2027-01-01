import { createHash } from "node:crypto";
import { Router, type Request, type Response } from "express";
import {
  ADAPTER_PARSER_WORKER_BOOTSTRAP,
  ADAPTER_PARSER_WORKER_PATH,
  ADAPTER_PARSER_WORKER_POLICY,
} from "@paperclipai/shared/adapter-parser-worker";
import {
  BROWSER_USE_LIVE_VIEW_ORIGIN,
  LIVE_BROWSER_FRAME_LOADED,
  LIVE_BROWSER_FRAME_OPEN,
  LIVE_BROWSER_FRAME_PATH,
  LIVE_BROWSER_FRAME_READY,
  SANDBOXED_FRAME_DOCUMENT,
  SANDBOXED_FRAME_PATH,
  SANDBOXED_FRAME_READY,
  SANDBOXED_FRAME_WRITTEN,
  normalizeSandboxedFramePolicy,
} from "@paperclipai/shared";
import { SANDBOXED_FRAME_GUARD } from "./sandboxed-frame-guard.js";

/**
 * Asks for the document only after the host itself has loaded, so the frame
 * fires exactly two loads before the view runs: the host's, then the written
 * document's (whenever its own subresources finish). Any later load means the
 * frame left the view. Document.open() drops these listeners, so the host
 * accepts exactly one document.
 */
export function sandboxedFrameBootstrap(policy: string): string {
  const guard = runsInlineScripts(policy) ? `${SANDBOXED_FRAME_GUARD}(${outsideOrigins(policy).length === 0})` : "function(html){document.write(html);}";
  return `(function(){var written=false,show=${guard};addEventListener("message",function(event){if(written||event.source!==parent||event.origin!==location.origin)return;var data=event.data;if(!data||data.type!==${JSON.stringify(SANDBOXED_FRAME_DOCUMENT)}||typeof data.html!=="string")return;written=true;document.open();show(data.html);document.close();setTimeout(function(){parent.postMessage({type:${JSON.stringify(SANDBOXED_FRAME_WRITTEN)}},"*");},0);});function ready(){parent.postMessage({type:${JSON.stringify(SANDBOXED_FRAME_READY)}},"*");}if(document.readyState==="complete")ready();else addEventListener("load",ready);})();`;
}

function hashSource(code: string): string {
  return `'sha256-${createHash("sha256").update(code, "utf8").digest("base64")}'`;
}

function sources(policy: string, directive: string): string[] | undefined {
  for (const part of policy.split(";")) {
    const [name, ...values] = part.trim().split(/\s+/);
    if (name === directive) return values;
  }
  return undefined;
}

function runsInlineScripts(policy: string): boolean {
  return (sources(policy, "script-src") ?? sources(policy, "default-src") ?? []).includes("'unsafe-inline'");
}

/** The https origins a document's policy names, for any kind of load. */
function outsideOrigins(policy: string): string[] {
  const named = policy.split(";").flatMap((part) => part.trim().split(/\s+/).slice(1));
  return [...new Set(named.filter((source) => /^https:/i.test(source)))];
}

/**
 * The `Connection-Allowlist` for a frame host: the origins the document's own
 * policy names, or none. Browsers that know the header hold every connection
 * of the document and its inner frames to it. Hosts that serve libraries
 * redirect between versions, and the policy still applies to each hop.
 */
export function sandboxedFrameConnections(policy: string): string {
  const origins = outsideOrigins(policy);
  return origins.length === 0 ? "()" : `(${origins.map((origin) => `"${origin}"`).join(" ")}); redirects=allow`;
}

/**
 * The header policy for a frame host: always sandboxed (opaque origin, no
 * popups, forms or top navigation), embeddable only by the board's own
 * origin, and otherwise exactly the document's policy. A document with inline
 * scripts runs under the guard, whose default Trusted Types policy sees all
 * markup its scripts create. When the policy runs no inline scripts, the
 * host's bootstrap is admitted by its hash alone.
 */
export function sandboxedFrameHostPolicy(policy: string): string {
  if (runsInlineScripts(policy)) {
    return `sandbox allow-scripts; ${policy}; require-trusted-types-for 'script'; trusted-types default; frame-ancestors 'self'`;
  }
  const bootstrapHash = hashSource(sandboxedFrameBootstrap(policy));
  const explicit = sources(policy, "script-src");
  const effective = explicit
    ? policy
        .split(";")
        .map((part) => (part.trim().startsWith("script-src ")
          ? `script-src ${explicit.filter((value) => value !== "'none'").concat(bootstrapHash).join(" ")}`
          : part.trim()))
        .join("; ")
    : `${policy}; script-src ${bootstrapHash}`;
  return `sandbox allow-scripts; ${effective}; frame-ancestors 'self'`;
}

export function handleSandboxedFrame(req: Request, res: Response): void {
  const raw = typeof req.query.policy === "string" ? req.query.policy : null;
  const policy = normalizeSandboxedFramePolicy(raw);
  if (!policy) {
    res.status(400).type("text/plain").send("Invalid frame policy");
    return;
  }
  res
    .status(200)
    .set({
      "Content-Type": "text/html; charset=utf-8",
      "Content-Security-Policy": sandboxedFrameHostPolicy(policy),
      "Connection-Allowlist": sandboxedFrameConnections(policy),
      "X-DNS-Prefetch-Control": "off",
      "Cache-Control": "private, max-age=3600",
      "Referrer-Policy": "no-referrer",
      "X-Content-Type-Options": "nosniff",
    })
    .send(`<!doctype html><html><head><meta charset="utf-8"><meta name="referrer" content="no-referrer"><script>${sandboxedFrameBootstrap(policy)}</script></head><body></body></html>`);
}

/**
 * Shows the Browser Use live viewer. Only this page may embed the viewer's
 * origin, so the board's own policy, which also governs where sandboxed
 * documents may go, does not name it. The board sends the viewer's address by
 * message: it is a bearer link and belongs in no URL of ours.
 */
const LIVE_BROWSER_FRAME_SCRIPT = `(function(){addEventListener("message",function(event){if(event.source!==parent||event.origin!==location.origin)return;var data=event.data;if(!data||data.type!==${JSON.stringify(LIVE_BROWSER_FRAME_OPEN)}||typeof data.url!=="string"||new URL(data.url).origin!==${JSON.stringify(BROWSER_USE_LIVE_VIEW_ORIGIN)})return;var frame=document.createElement("iframe");frame.title="Live Browser Use browser";frame.referrerPolicy="no-referrer";frame.allow="autoplay; clipboard-write";frame.onload=function(){parent.postMessage({type:${JSON.stringify(LIVE_BROWSER_FRAME_LOADED)}},location.origin);};frame.src=data.url;document.body.replaceChildren(frame);});parent.postMessage({type:${JSON.stringify(LIVE_BROWSER_FRAME_READY)}},location.origin);})();`;
const LIVE_BROWSER_FRAME_STYLE = "html,body,iframe{display:block;margin:0;border:0;width:100%;height:100%}";

export function handleLiveBrowserFrame(_req: Request, res: Response): void {
  res
    .status(200)
    .set({
      "Content-Type": "text/html; charset=utf-8",
      "Content-Security-Policy": `default-src 'none'; script-src ${hashSource(LIVE_BROWSER_FRAME_SCRIPT)}; style-src ${hashSource(LIVE_BROWSER_FRAME_STYLE)}; frame-src ${BROWSER_USE_LIVE_VIEW_ORIGIN}; base-uri 'none'; form-action 'none'; frame-ancestors 'self'`,
      "Cache-Control": "no-cache",
      "Referrer-Policy": "no-referrer",
      "X-Content-Type-Options": "nosniff",
    })
    .send(`<!doctype html><html><head><meta charset="utf-8"><style>${LIVE_BROWSER_FRAME_STYLE}</style></head><body><script>${LIVE_BROWSER_FRAME_SCRIPT}</script></body></html>`);
}

export function handleAdapterParserWorker(_req: Request, res: Response): void {
  res
    .status(200)
    .set({
      "Content-Type": "text/javascript; charset=utf-8",
      "Content-Security-Policy": ADAPTER_PARSER_WORKER_POLICY,
      "Cache-Control": "no-cache",
      "X-Content-Type-Options": "nosniff",
    })
    .send(ADAPTER_PARSER_WORKER_BOOTSTRAP);
}

export function sandboxedFrameRoutes(): Router {
  const router = Router();
  router.get(SANDBOXED_FRAME_PATH, handleSandboxedFrame);
  router.get(LIVE_BROWSER_FRAME_PATH, handleLiveBrowserFrame);
  router.get(ADAPTER_PARSER_WORKER_PATH, handleAdapterParserWorker);
  return router;
}
