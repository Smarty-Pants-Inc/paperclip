import type { Plugin } from "vite";
import { LOCAL_OPERATOR_FRAGMENT_KEY } from "@paperclipai/shared/local-operator-constants";
import { DEVICE_STORAGE_KEYS } from "./device-storage";
import {
  EARLY_AGENT_CHAT_BOOTSTRAP_GLOBAL,
  EARLY_AGENT_CHAT_GLOBAL,
  type EarlyAgentChat,
  EARLY_CHAT_BOOTSTRAP_GLOBAL,
  EARLY_MINE_BOOTSTRAP_GLOBAL,
  TASK_COLLECTION_PAINTED_EVENT,
} from "./issue-detail-preload-events";
import {
  MINE_ROUTE_EVALUATION_CONSTANTS,
  evaluateMineRouteDecision,
} from "./task-views";

// Runs before the app installs its fetch wrapper. The chat itself uses the single
// by-prefix bootstrap below; only the three shell reads start here.
function startChatShell(global: typeof EARLY_AGENT_CHAT_GLOBAL) {
  const href = location.href;
  const entryCount = history.length;
  const navigation = (window as Window & { navigation?: EventTarget & { currentEntry?: { key: string } } }).navigation;
  const entryKey = navigation?.currentEntry?.key;
  const lifetime = 5_000;
  const deadline = performance.now() + lifetime;
  const controller = new AbortController();
  const { signal } = controller;
  let verify!: (valid: boolean) => void;
  const verified = new Promise<boolean>(resolve => { verify = resolve; });
  const load: EarlyAgentChat = {
    verified,
    acceptSession: () => verify(true),
    current: () => !signal.aborted && performance.now() < deadline && location.href === href
      && entryCount === history.length && entryKey === navigation?.currentEntry?.key,
    discard: () => {
      if (window[global] === load) delete window[global];
      verify(false);
      controller.abort();
    },
  };
  window[global] = load;
  for (const event of ["pagehide", "popstate", "hashchange", "storage"]) {
    window.addEventListener(event, load.discard, { signal });
  }
  navigation?.addEventListener("currententrychange", () => {
    if (!load.current()) load.discard();
  }, { signal });
  window.setTimeout(load.discard, lifetime);
  const read = (url: string) => fetch(url, {
    signal, credentials: "include", mode: "same-origin", redirect: "error",
    cache: "no-store", headers: { Accept: "application/json" },
  }).then(response => response.ok && load.current() ? response.json() : undefined).catch(() => undefined);
  load.session = read("/api/auth/get-session");
  load.health = read("/api/health");
  load.experimental = read("/api/instance/settings/experimental");
}

export function preloadIssueDetail(): Plugin {
  return {
    name: "paperclip-preload-issue-detail",
    apply: "build",
    transformIndexHtml(_html, { bundle }) {
      const issueDetail = Object.values(bundle ?? {}).find((chunk) =>
        chunk.type === "chunk" && chunk.moduleIds.some((id) => id.endsWith("/src/pages/IssueDetail.tsx")),
      );
      if (!issueDetail) return [];
      const agentChat = Object.values(bundle ?? {}).find((chunk) =>
        chunk.type === "chunk" && chunk.moduleIds.some((id) => id.endsWith("/src/pages/AgentChat.tsx")),
      );
      const issuesCollection = Object.values(bundle ?? {}).find((chunk) =>
        chunk.type === "chunk" && chunk.moduleIds.some((id) => id.endsWith("/src/pages/Issues.tsx")),
      );
      const inboxCollection = Object.values(bundle ?? {}).find((chunk) =>
        chunk.type === "chunk" && chunk.moduleIds.some((id) => id.endsWith("/src/pages/Inbox.tsx")),
      );
      const chunks = new Map(Object.values(bundle ?? {}).filter(chunk => chunk.type === "chunk").map(chunk => [chunk.fileName, chunk]));
      const collectDependencies = (rootFileName: string) => {
        const deps = new Set<string>();
        const visit = (fileName: string) => {
          if (!chunks.has(fileName) || deps.has(fileName)) return;
          deps.add(fileName);
          for (const imported of chunks.get(fileName)?.imports ?? []) visit(imported);
        };
        visit(rootFileName);
        return [...deps].map(fileName => `/${fileName}`);
      };
      const issueDependencies = collectDependencies(issueDetail.fileName);
      const chatDependencies = agentChat
        ? [...new Set([...collectDependencies(agentChat.fileName), ...issueDependencies])]
        : issueDependencies;
      const issuesCollectionDependencies = issuesCollection ? collectDependencies(issuesCollection.fileName) : [];
      const inboxCollectionDependencies = inboxCollection ? collectDependencies(inboxCollection.fileName) : [];
      return [{
        tag: "script",
        injectTo: "head-prepend",
        children: `(() => {
          const detailRoute = pathname => {
            const parts = pathname.split("/").filter(Boolean);
            const route = parts.length === 3 ? parts[1] : parts.length === 2 ? parts[0] : null;
            if (route === "chats") return "chats";
            if (route === "issues" && !["all", "active", "backlog", "done", "recent"].includes(parts[parts.length - 1])) return "issues";
            return null;
          };
          const collectionRoute = pathname => {
            const parts = pathname.split("/").filter(Boolean);
            const second = parts.length >= 2 ? parts[1] : null;
            const first = parts[0] ?? null;
            if (first === "inbox" || second === "inbox") return "inbox";
            if ((parts.length === 1 && (first === "issues" || first === "tasks")) || (parts.length === 2 && (second === "issues" || second === "tasks"))) return "issues_collection";
            if (parts.length === 3 && second === "issues" && ["all", "active", "backlog", "done", "recent"].includes(parts[2])) return "issues_collection";
            return null;
          };
          const evaluateMineRoute = ${evaluateMineRouteDecision.toString()};
          const mineRouteConstants = ${JSON.stringify(MINE_ROUTE_EVALUATION_CONSTANTS)};
          const minePrefix = (pathname, search) => evaluateMineRoute(pathname, search, undefined, mineRouteConstants).minePrefix;
          const append = href => {
            const link = document.createElement("link");
            link.rel = "modulepreload";
            link.href = href;
            link.crossOrigin = "";
            document.head.appendChild(link);
          };
          let requested = false;
          const preload = (speculative = false, kind = "issues") => {
            if (requested) return;
            requested = true;
            if (speculative) {
              void fetch(${JSON.stringify(`/${issueDetail.fileName}`)}, { credentials: "same-origin", cache: "force-cache", priority: "low" }).then(async response => {
                await response.arrayBuffer();
                if (response.ok && response.headers.get("cache-control")?.split(",").some(value => value.trim().toLowerCase() === "immutable")) append(${JSON.stringify(`/${issueDetail.fileName}`)});
              }).catch(() => {});
              return;
            }
            for (const href of kind === "chats" ? ${JSON.stringify(chatDependencies)} : ${JSON.stringify(issueDependencies)}) append(href);
          };
          const currentRoute = detailRoute(location.pathname);
          if (currentRoute) {
            // Give the chat and shell reads a connection before modulepreload fans out.
            if (currentRoute !== "chats") preload(false, currentRoute);
            // A hard load of a task starts the chat's first-frame data now, in
            // parallel with the app's JavaScript; the page adopts this answer.
            const parts = location.pathname.split("/").filter(Boolean);
            const ref = parts[parts.length - 1];
            if (parts[parts.length - 2] === "issues" && ref) {
              window[${JSON.stringify(EARLY_CHAT_BOOTSTRAP_GLOBAL)}] = {
                ref: decodeURIComponent(ref),
                startedAt: Date.now(),
                promise: fetch("/api/issues/" + ref + "/chat-bootstrap", { credentials: "include", headers: { Accept: "application/json" } })
                  .then(response => response.ok ? response.json() : null)
                  .catch(() => null),
              };
            } else if (parts.length === 3 && parts[1] === "chats" && parts[0] && parts[2]) {
              try {
                const decodedPrefix = decodeURIComponent(parts[0]);
                const decodedAgentRef = decodeURIComponent(parts[2]);
                const operator = new URLSearchParams(location.hash?.slice(1)).has(${JSON.stringify(LOCAL_OPERATOR_FRAGMENT_KEY)})
                  || (window.localStorage && ${JSON.stringify(DEVICE_STORAGE_KEYS.localOperatorToken)} in window.localStorage);
                if (!operator && decodedPrefix && !decodedPrefix.includes("/") && decodedAgentRef && !decodedAgentRef.includes("/")) {
                  window[${JSON.stringify(EARLY_AGENT_CHAT_BOOTSTRAP_GLOBAL)}] = {
                    prefix: decodedPrefix.toUpperCase(),
                    agentRef: decodedAgentRef,
                    startedAt: Date.now(),
                    promise: fetch(
                      "/api/companies/by-prefix/" + encodeURIComponent(decodedPrefix) + "/chats/" + encodeURIComponent(decodedAgentRef) + "/bootstrap",
                      { credentials: "include", headers: { Accept: "application/json" } },
                    )
                      .then(response => response.ok ? response.json() : null)
                      .catch(() => null),
                  };
                  (${startChatShell.toString()})(${JSON.stringify(EARLY_AGENT_CHAT_GLOBAL)});
                }
              } catch {}
            }
            if (currentRoute === "chats") preload(false, currentRoute);
          } else {
            const currentCollection = collectionRoute(location.pathname);
            if (currentCollection === "inbox") {
              for (const href of ${JSON.stringify(inboxCollectionDependencies)}) append(href);
            } else if (currentCollection === "issues_collection") {
              for (const href of ${JSON.stringify(issuesCollectionDependencies)}) append(href);
            }
            const prefix = minePrefix(location.pathname, location.search);
            if (prefix) {
              // A hard load of Mine starts the snapshot fetch in parallel with
              // downloading and evaluating the app's JavaScript.
              try {
                const decodedPrefix = decodeURIComponent(prefix);
                if (decodedPrefix && !decodedPrefix.includes("/")) {
                  window[${JSON.stringify(EARLY_MINE_BOOTSTRAP_GLOBAL)}] = {
                    prefix: decodedPrefix.toUpperCase(),
                    startedAt: Date.now(),
                    promise: fetch("/api/companies/by-prefix/" + encodeURIComponent(decodedPrefix) + "/inbox/mine", {
                      credentials: "include",
                      headers: { Accept: "application/json" },
                    })
                      .then(response => response.ok ? response.json() : null)
                      .catch(() => null),
                  };
                }
              } catch {}
            }
          }
          window.addEventListener(${JSON.stringify(TASK_COLLECTION_PAINTED_EVENT)}, () => preload(true), { once: true });
          const onIntent = event => {
            const link = event.target.closest?.("a[href]");
            if (link?.origin === location.origin && detailRoute(link.pathname)) preload(true);
          };
          document.addEventListener("pointerover", onIntent, { passive: true });
          document.addEventListener("pointerdown", onIntent, { passive: true });
          document.addEventListener("focusin", onIntent);
        })();`,
      }];
    },
  };
}
