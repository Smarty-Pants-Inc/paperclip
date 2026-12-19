import type { Plugin } from "vite";
import type { BoardBootstrapSession, Company, InstanceExperimentalSettingsWithManaged, Issue } from "@paperclipai/shared";
import type { HealthStatus } from "../api/health";
import { LOCAL_OPERATOR_FRAGMENT_KEY } from "@paperclipai/shared/local-operator-constants";
import { DEVICE_STORAGE_KEYS } from "./device-storage";
import type { IssueChatBootstrapEntry } from "./issueChatBootstrapCache";
import {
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

// Runs in the document head, before the bundle or its local-operator fetch wrapper.
// Keep this self-contained: the HTML receives the function source, not a module.
function startAgentChat(global: typeof EARLY_AGENT_CHAT_GLOBAL, operatorKey: string, fragmentKey: string) {
  const parts = location.pathname.split("/").filter(Boolean);
  if (parts.length !== 3 || parts[1] !== "chats") return;
  const prefix = decodeURIComponent(parts[0]).toUpperCase();
  const agentRef = decodeURIComponent(parts[2]);
  if (!prefix || !agentRef || /[/\\]/.test(agentRef) || agentRef === "." || agentRef === "..") return;
  if (new URLSearchParams(location.hash.slice(1)).has(fragmentKey) || operatorKey in window.localStorage) return;

  const href = location.href;
  const entryCount = history.length;
  const navigation = (window as Window & { navigation?: EventTarget & { currentEntry?: { key: string } } }).navigation;
  const entryKey = navigation?.currentEntry?.key;
  const lifetime = 5_000;
  const deadline = performance.now() + lifetime;
  const controller = new AbortController();
  const { signal } = controller;
  const load: EarlyAgentChat = {
    agentRef,
    current: () => !signal.aborted && performance.now() < deadline && location.href === href
      && entryCount === history.length && entryKey === navigation?.currentEntry?.key,
    discard: () => {
      if (window[global] === load) delete window[global];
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
  const read = async <T>(url: string): Promise<T | undefined> => {
    if (!load.current()) return;
    const response = await fetch(url, {
      signal, credentials: "include", mode: "same-origin", redirect: "error",
      cache: "no-store", headers: { Accept: "application/json" },
    });
    if (response.ok && load.current()) return response.json();
  };
  load.session = read<BoardBootstrapSession>("/api/auth/get-session").catch(() => undefined);
  load.health = read<HealthStatus>("/api/health").catch(() => undefined);
  load.experimental = read<InstanceExperimentalSettingsWithManaged>("/api/instance/settings/experimental").catch(() => undefined);
  load.chat = load.session.then(async (answer) => {
    const userId = answer?.user?.id;
    if (!userId || answer.session?.userId !== userId || !answer.session.id) return;
    const board = answer.boardBootstrap;
    if (board && (board.userId !== userId || board.boardAccess?.userId !== userId)) return;
    if (!board) load.companies = read<Company[]>("/api/companies?scope=accessible").catch(() => undefined);
    const companies = board ? board.companies : await load.companies;
    if (!Array.isArray(companies)) return;
    const matches = companies.filter((company) => company.issuePrefix.toUpperCase() === prefix);
    if (matches.length !== 1 || !matches[0].id || !load.current()) return;
    const companyId = matches[0].id;
    load.companyId = companyId;
    const issue = await read<Issue | null>(`/api/companies/${encodeURIComponent(companyId)}/chats/${encodeURIComponent(agentRef)}`);
    if (issue === null) return null;
    if (issue?.companyId === companyId && issue.conversationUserId === userId && issue.conversationAgentId && issue.id) return issue;
  }).catch(() => undefined);
  const bootstrap = {
    startedAt: Date.now(),
    promise: load.chat.then(async (issue) => {
      if (!issue) return;
      bootstrap.startedAt = Date.now();
      const item = await read<IssueChatBootstrapEntry>(
        `/api/issues/${encodeURIComponent(issue.id)}/chat-bootstrap`,
      );
      if (item?.issue?.id === issue.id && item.issue.companyId === issue.companyId
        && item.issue.conversationUserId === issue.conversationUserId
        && item.issue.conversationAgentId === issue.conversationAgentId) return item;
    }).catch(() => undefined),
  };
  load.bootstrap = bootstrap;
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
            if (currentRoute === "chats") {
              try {
                (${startAgentChat.toString()})(${JSON.stringify(EARLY_AGENT_CHAT_GLOBAL)}, ${JSON.stringify(DEVICE_STORAGE_KEYS.localOperatorToken)}, ${JSON.stringify(LOCAL_OPERATOR_FRAGMENT_KEY)});
              } catch {}
            }
            preload(false, currentRoute);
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
            }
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
