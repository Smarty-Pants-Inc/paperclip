import { readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { describe, expect, it } from "vitest";

/**
 * Static guard for the global multi-table row-lock order:
 *
 *     issues -> native_run_finalizations -> heartbeat_runs
 *
 * It scans every production transaction callback in server/src, records the
 * first row lock taken per target table in source order (SELECT ... FOR
 * UPDATE/SHARE/NO KEY UPDATE, UPDATE, DELETE, and raw SQL), and fails when any
 * pair is locked out of that order. Remaining LOCK-2/LOCK-3 paths are listed in
 * KNOWN_VIOLATIONS; that allow-list may only shrink (the second test rejects
 * stale entries).
 */

const REPO_ROOT = path.resolve(import.meta.dirname, "../../..");
const SERVER_SRC = path.join(REPO_ROOT, "server/src");

const GLOBAL_ORDER = ["issues", "native_run_finalizations", "heartbeat_runs"] as const;
type LockTable = (typeof GLOBAL_ORDER)[number];

const TABLE_ALIASES: Record<string, LockTable> = {
  issues: "issues",
  heartbeatRuns: "heartbeat_runs",
  nativeRunFinalizations: "native_run_finalizations",
};
const RAW_TABLES = new Set<string>(Object.values(TABLE_ALIASES));

const PAIR_RULES = [
  { kind: "LOCK-1", earlier: "heartbeat_runs", later: "issues", order: "heartbeat_runs -> issues" },
  { kind: "LOCK-2", earlier: "native_run_finalizations", later: "issues", order: "native_run_finalizations -> issues" },
  { kind: "LOCK-3", earlier: "heartbeat_runs", later: "native_run_finalizations", order: "heartbeat_runs -> native_run_finalizations" },
] as const satisfies ReadonlyArray<{
  kind: "LOCK-1" | "LOCK-2" | "LOCK-3";
  earlier: LockTable;
  later: LockTable;
  order: string;
}>;

// Known violations that remain for later lock-order work (LOCK-2/LOCK-3).
// This list may only shrink: delete an entry as soon as its path is fixed.
const KNOWN_VIOLATIONS = new Set<string>([
  // LOCK-2: native_run_finalizations before issues
  "server/src/services/heartbeat/configuration-supersession.ts|native_run_finalizations -> issues|requeueConfigurationSupersession",
  "server/src/services/heartbeat/configuration-supersession.ts|native_run_finalizations -> issues|recordConfigurationRecoveryFailure",
  "server/src/services/native-runtime/automatic-completion-reviews.ts|native_run_finalizations -> issues|dismissCandidates",
  "server/src/services/native-runtime/completed-turn-cleanup-hold-settlement.ts|native_run_finalizations -> issues|settleCompletedTurnCleanupHolds",
  "server/src/services/native-runtime/native-recovery-notices.ts|native_run_finalizations -> issues|resolveCommittedNativeRecoveryNotices",
  "server/src/services/native-runtime/native-run-finalizer.ts|native_run_finalizations -> issues|endSupersededNativeFinalizationRuns",
  "server/src/services/native-runtime/native-run-finalizer.ts|native_run_finalizations -> issues|recordRetryableFailure",
  "server/src/services/native-runtime/native-run-finalizer.ts|native_run_finalizations -> issues|recoverCommittedNativeChatResponseInScope",
  "server/src/services/native-runtime/native-run-finalizer.ts|native_run_finalizations -> issues|recoverCommittedNativeReviewResponse",
  "server/src/services/native-runtime/native-stopped-session-publication.ts|native_run_finalizations -> issues|publishStoppedNativeSession",
  "server/src/services/native-runtime/native-workspace-owner-recovery.ts|native_run_finalizations -> issues|resumeNativeWorkspaceAfterOwnerStop",
  "server/src/services/native-runtime/obsolete-policy-reviews.ts|native_run_finalizations -> issues|dismissCandidates",
  "server/src/services/native-runtime/status-decision-committer.ts|native_run_finalizations -> issues|commitNativeStatusDecision",
  "server/src/services/workspace-recovery-fallback.ts|native_run_finalizations -> issues|continueFromLastSavedWorkspace",
  // LOCK-3: heartbeat_runs before native_run_finalizations
  "server/src/services/heartbeat/run-control.ts|heartbeat_runs -> native_run_finalizations|applyTaskWriteRevocation",
  "server/src/services/native-runtime/native-cancellation-request.ts|heartbeat_runs -> native_run_finalizations|claimCancellationRequest",
  "server/src/services/native-runtime/native-harness-backup-source-absence.ts|heartbeat_runs -> native_run_finalizations|recordNativeHarnessBackupSourceAbsence",
  "server/src/services/native-runtime/native-recovery-preparation-failure.ts|heartbeat_runs -> native_run_finalizations|settleFailedNativeRecoveryPreparation",
  "server/src/services/native-runtime/native-restart-recovery.ts|heartbeat_runs -> native_run_finalizations|claimNativeRestartRecoveries",
  "server/src/services/native-runtime/native-restart-recovery.ts|heartbeat_runs -> native_run_finalizations|boundAwaitingEvidence",
  "server/src/services/native-runtime/native-session-executor.ts|heartbeat_runs -> native_run_finalizations|defer",
  "server/src/services/native-runtime/native-session-executor.ts|heartbeat_runs -> native_run_finalizations|runStop",
  "server/src/services/native-runtime/paperclip-control-plane-port.ts|heartbeat_runs -> native_run_finalizations|completeRun",
]);

type Violation = {
  kind: "LOCK-1" | "LOCK-2" | "LOCK-3";
  order: string;
  file: string;
  line: number;
  lockLine: number;
  first: Partial<Record<LockTable, number>>;
  key: string;
};

type LockEvent = { idx: number; table: LockTable; method: string };

function walkSourceFiles(dir: string): string[] {
  const out: string[] = [];
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    if (entry.name === "node_modules" || entry.name === "__tests__" || entry.name === "__fixtures__") continue;
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      out.push(...walkSourceFiles(full));
    } else if (
      /\.tsx?$/.test(entry.name)
      && !/\.test\.tsx?$/.test(entry.name)
      && !entry.name.endsWith(".d.ts")
      && !entry.name.endsWith(".test-support.ts")
      && !entry.name.endsWith(".test-worker.ts")
      && !entry.name.endsWith(".helper.ts")
    ) {
      out.push(full);
    }
  }
  return out;
}

const lineAt = (src: string, idx: number) => src.slice(0, idx).split("\n").length;

function scanBalanced(src: string, open: number, openChar = "(", closeChar = ")"): number {
  let depth = 0;
  let i = open;
  let inStr: string | null = null;
  let inTpl = false;
  let inLine = false;
  let inBlock = false;
  for (; i < src.length; i += 1) {
    const ch = src[i];
    const next = src[i + 1];
    if (inLine) {
      if (ch === "\n") inLine = false;
      continue;
    }
    if (inBlock) {
      if (ch === "*" && next === "/") {
        inBlock = false;
        i += 1;
      }
      continue;
    }
    if (inStr) {
      if (ch === "\\") {
        i += 1;
        continue;
      }
      if (ch === inStr) inStr = null;
      continue;
    }
    if (inTpl) {
      if (ch === "\\") {
        i += 1;
        continue;
      }
      if (ch === "`") {
        inTpl = false;
        continue;
      }
      if (ch === "$" && next === "{") {
        let d = 1;
        let j = i + 2;
        let s2: string | null = null;
        let t2 = false;
        let l2 = false;
        let b2 = false;
        for (; j < src.length && d > 0; j += 1) {
          const cc = src[j];
          const nn = src[j + 1];
          if (l2) {
            if (cc === "\n") l2 = false;
            continue;
          }
          if (b2) {
            if (cc === "*" && nn === "/") {
              b2 = false;
              j += 1;
            }
            continue;
          }
          if (s2) {
            if (cc === "\\") {
              j += 1;
              continue;
            }
            if (cc === s2) s2 = null;
            continue;
          }
          if (t2) {
            if (cc === "\\") {
              j += 1;
              continue;
            }
            if (cc === "`") t2 = false;
            continue;
          }
          if (cc === "/" && nn === "/") {
            l2 = true;
            j += 1;
            continue;
          }
          if (cc === "/" && nn === "*") {
            b2 = true;
            j += 1;
            continue;
          }
          if (cc === '"' || cc === "'") {
            s2 = cc;
            continue;
          }
          if (cc === "`") {
            t2 = true;
            continue;
          }
          if (cc === "{") d += 1;
          else if (cc === "}") d -= 1;
        }
        i = j - 1;
      }
      continue;
    }
    if (ch === "/" && next === "/") {
      inLine = true;
      i += 1;
      continue;
    }
    if (ch === "/" && next === "*") {
      inBlock = true;
      i += 1;
      continue;
    }
    if (ch === '"' || ch === "'") {
      inStr = ch;
      continue;
    }
    if (ch === "`") {
      inTpl = true;
      continue;
    }
    if (ch === openChar) depth += 1;
    else if (ch === closeChar) {
      depth -= 1;
      if (depth === 0) return i;
    }
  }
  return -1;
}

function importAliases(src: string): Map<string, LockTable> {
  const aliases = new Map<string, LockTable>();
  for (const match of src.matchAll(/import\s*\{([\s\S]*?)\}\s*from\s*["']@paperclipai\/db["']/g)) {
    for (const rawPart of match[1]!.split(",")) {
      const part = rawPart.trim();
      if (!part) continue;
      const am = part.match(/^([A-Za-z_$][\w$]*)(?:\s+as\s+([A-Za-z_$][\w$]*))?$/);
      if (!am) continue;
      const original = am[1]!;
      const local = am[2] ?? original;
      const table = TABLE_ALIASES[original];
      if (table) aliases.set(local, table);
    }
  }
  return aliases;
}

function tableFromExpr(expr: string, aliases: Map<string, LockTable>): LockTable | null {
  const name = expr.trim();
  if (TABLE_ALIASES[name]) return TABLE_ALIASES[name]!;
  return aliases.get(name) ?? null;
}

function normalizeSqlIdentifier(value: string): string {
  const parts = value.split(".").map((part) => part.trim().replace(/^"|"$/g, ""));
  return parts[parts.length - 1]!;
}

function rawSqlLocks(template: string, aliases: Map<string, LockTable>): LockTable[] {
  let decoded = "";
  let i = 0;
  while (i < template.length) {
    const ch = template[i]!;
    if (ch === "\\") {
      decoded += template[i + 1] ?? "";
      i += 2;
      continue;
    }
    if (ch === "$" && template[i + 1] === "{") {
      let d = 1;
      let j = i + 2;
      let str: string | null = null;
      let tpl = false;
      let line = false;
      let block = false;
      for (; j < template.length; j += 1) {
        const cc = template[j]!;
        const nn = template[j + 1];
        if (line) {
          if (cc === "\n") line = false;
          continue;
        }
        if (block) {
          if (cc === "*" && nn === "/") {
            block = false;
            j += 1;
          }
          continue;
        }
        if (str) {
          if (cc === "\\") {
            j += 1;
            continue;
          }
          if (cc === str) str = null;
          continue;
        }
        if (tpl) {
          if (cc === "\\") {
            j += 1;
            continue;
          }
          if (cc === "`") tpl = false;
          continue;
        }
        if (cc === "/" && nn === "/") {
          line = true;
          j += 1;
          continue;
        }
        if (cc === "/" && nn === "*") {
          block = true;
          j += 1;
          continue;
        }
        if (cc === '"' || cc === "'") {
          str = cc;
          continue;
        }
        if (cc === "`") {
          tpl = true;
          continue;
        }
        if (cc === "{") d += 1;
        else if (cc === "}") {
          d -= 1;
          if (d === 0) break;
        }
      }
      const expr = template.slice(i + 2, j).trim();
      let replaced = " __param__ ";
      const simple = expr.match(/^([A-Za-z_$][\w$]*)(?:\s*\.\s*[A-Za-z_$][\w$]*)?$/);
      if (simple) {
        const table = tableFromExpr(simple[1]!, aliases);
        if (table) {
          replaced = expr.slice(simple[1]!.length).trimStart().startsWith(".")
            ? ` ${table}.__col__ `
            : ` ${table} `;
        }
      }
      decoded += replaced;
      i = j + 1;
      continue;
    }
    decoded += ch;
    i += 1;
  }

  const events: Array<{ order: number; table: LockTable }> = [];
  const statements = decoded.split(";");
  statements.forEach((stmt, statementIndex) => {
    const text = stmt.replace(/--[^\n]*/g, " ").replace(/\/\*[\s\S]*?\*\//g, " ");
    for (const match of text.matchAll(/\b(update|delete\s+from)\s+(?:only\s+)?(?:(?:"?[a-z_][\w]*"?)\.)?("?[a-z_][\w]*"?)/gi)) {
      const table = normalizeSqlIdentifier(match[2]!);
      if (RAW_TABLES.has(table)) events.push({ order: statementIndex * 1000 + match.index! / 100000, table: table as LockTable });
    }
    const forPattern = /\bfor\s+(no\s+key\s+update|key\s+share|update|share)\b(?:\s+of\s+([a-z_][\w]*(?:\s*,\s*[a-z_][\w]*)*))?/gi;
    for (const match of text.matchAll(forPattern)) {
      const before = text.slice(0, match.index);
      const tables: string[] = [];
      const aliasMap = new Map<string, string>();
      const tablePattern = /\b(?:from|join)\s+(?:only\s+)?(?:(?:"?[a-z_][\w]*"?)\.)?("?[a-z_][\w]*"?)(?:\s+(?:as\s+)?([a-z_][\w]*))?/gi;
      for (const tableMatch of before.matchAll(tablePattern)) {
        const table = normalizeSqlIdentifier(tableMatch[1]!);
        const alias = tableMatch[2]?.toLowerCase();
        if (alias && !["where", "join", "left", "right", "inner", "outer", "full", "cross", "on", "using", "group", "order", "limit", "for", "union", "and", "or", "set", "values"].includes(alias)) {
          aliasMap.set(alias, table);
        }
        tables.push(table);
      }
      const lockedTables = match[2]
        ? match[2].split(",").map((part) => aliasMap.get(part.trim().toLowerCase()) ?? normalizeSqlIdentifier(part))
        : tables;
      for (const table of lockedTables) {
        if (RAW_TABLES.has(table)) events.push({ order: statementIndex * 1000 + match.index! / 100000, table: table as LockTable });
      }
    }
  });
  return events.sort((a, b) => a.order - b.order).map((event) => event.table);
}

type LocalHelperDefinition = {
  name: string;
  params: string[];
  bodyStart: number;
  bodyEnd: number;
};

function findLocalHelperDefinitions(src: string): Map<string, LocalHelperDefinition> {
  const defs = new Map<string, LocalHelperDefinition>();
  const record = (name: string, paramsText: string, openBrace: number) => {
    const closeBrace = scanBalanced(src, openBrace, "{", "}");
    if (closeBrace < 0) return;
    const params = [...paramsText.matchAll(/(?:^|,)\s*(?:\.\.\.)?([A-Za-z_$][\w$]*)/g)].map((m) => m[1]!);
    defs.set(name, { name, params, bodyStart: openBrace + 1, bodyEnd: closeBrace });
  };
  for (const match of src.matchAll(/\b(?:async\s+)?function\s+([A-Za-z_$][\w$]*)\s*\(([^)]*)\)(?:\s*:\s*[^{]+)?\s*\{/g)) {
    const openBrace = (match.index ?? 0) + match[0].lastIndexOf("{");
    record(match[1]!, match[2]!, openBrace);
  }
  for (const match of src.matchAll(/\b(?:const|let|var)\s+([A-Za-z_$][\w$]*)\s*=\s*(?:async\s*)?(?:<[^>]*>\s*)?\(([^)]*)\)(?:\s*:[^=]+)?\s*=>\s*\{/g)) {
    const openBrace = (match.index ?? 0) + match[0].lastIndexOf("{");
    record(match[1]!, match[2]!, openBrace);
  }
  return defs;
}

function splitTopLevelArguments(text: string): string[] {
  const args: string[] = [];
  let depth = 0;
  let inStr: string | null = null;
  let start = 0;
  for (let i = 0; i < text.length; i += 1) {
    const ch = text[i]!;
    if (inStr) {
      if (ch === "\\") i += 1;
      else if (ch === inStr) inStr = null;
      continue;
    }
    if (ch === '"' || ch === "'" || ch === "`") {
      inStr = ch;
      continue;
    }
    if (ch === "(" || ch === "[" || ch === "{") depth += 1;
    else if (ch === ")" || ch === "]" || ch === "}") depth -= 1;
    else if (ch === "," && depth === 0) {
      args.push(text.slice(start, i));
      start = i + 1;
    }
  }
  args.push(text.slice(start));
  return args;
}

function locksInCallback(
  src: string,
  bodyStart: number,
  bodyEnd: number,
  txName: string,
  aliases: Map<string, LockTable>,
  helperDefs: Map<string, LocalHelperDefinition> = new Map(),
  helperStack: string[] = [],
): LockEvent[] {
  const text = src.slice(bodyStart, bodyEnd);
  const base = bodyStart;
  const events: LockEvent[] = [];

  const handles = new Set([txName]);
  let changed = true;
  while (changed) {
    changed = false;
    for (const match of text.matchAll(/\b(?:const|let|var)\s+([A-Za-z_$][\w$]*)\s*=\s*(?:await\s+)?([A-Za-z_$][\w$]*)\b/g)) {
      if (handles.has(match[2]!) && !handles.has(match[1]!)) {
        handles.add(match[1]!);
        changed = true;
      }
    }
  }
  const handlePattern = [...handles].map((handle) => handle.replace(/\$/g, "\\$")).join("|");
  const opRe = new RegExp(`\\b(?:${handlePattern})\\s*\\.\\s*(select|update|delete|execute)\\b`, "g");
  let op: RegExpExecArray | null;
  while ((op = opRe.exec(text))) {
    const method = op[1]!;
    const absIdx = base + op.index;
    if (method === "update" || method === "delete") {
      const after = text.slice(op.index + op[0].length);
      const tableMatch = after.match(/^\s*\(\s*([A-Za-z_$][\w$]*)/);
      if (tableMatch) {
        const table = tableFromExpr(tableMatch[1]!, aliases);
        if (table) events.push({ idx: absIdx, table, method });
      }
    } else if (method === "select") {
      let k = op.index + op[0].length;
      let depth = 0;
      const tables: LockTable[] = [];
      let inStr: string | null = null;
      let inTpl = false;
      let inLine = false;
      let inBlock = false;
      for (; k < text.length; k += 1) {
        const ch = text[k];
        const next = text[k + 1];
        if (inLine) {
          if (ch === "\n") inLine = false;
          continue;
        }
        if (inBlock) {
          if (ch === "*" && next === "/") {
            inBlock = false;
            k += 1;
          }
          continue;
        }
        if (inStr) {
          if (ch === "\\") {
            k += 1;
            continue;
          }
          if (ch === inStr) inStr = null;
          continue;
        }
        if (inTpl) {
          if (ch === "\\") {
            k += 1;
            continue;
          }
          if (ch === "`") inTpl = false;
          continue;
        }
        if (ch === "/" && next === "/") {
          inLine = true;
          k += 1;
          continue;
        }
        if (ch === "/" && next === "*") {
          inBlock = true;
          k += 1;
          continue;
        }
        if (ch === '"' || ch === "'") {
          inStr = ch;
          continue;
        }
        if (ch === "`") {
          inTpl = true;
          continue;
        }
        if (ch === "(") depth += 1;
        else if (ch === ")") depth -= 1;
        if (depth === 0 && ch === ";") break;
        if (depth === 0 && ch === "." && /[A-Za-z_$]/.test(text[k + 1] ?? "")) {
          const rest = text.slice(k + 1);
          const tableChain = rest.match(/^(from|innerJoin|leftJoin|rightJoin|fullJoin|join)\s*\(/);
          if (tableChain) {
            const openParen = k + 1 + tableChain[0].length - 1;
            const closeParen = scanBalanced(text, openParen);
            if (closeParen > 0) {
              const inside = text.slice(openParen + 1, closeParen).trim();
              const idMatch = inside.match(/^([A-Za-z_$][\w$]*)/);
              if (idMatch) {
                const table = tableFromExpr(idMatch[1]!, aliases);
                if (table && !tables.includes(table)) tables.push(table);
              }
            }
          }
          const forChain = rest.match(/^for\s*\(/);
          if (forChain) {
            const openParen = k + 1 + forChain[0].length - 1;
            const closeParen = scanBalanced(text, openParen);
            if (closeParen > 0) {
              const inside = text.slice(openParen + 1, closeParen);
              const modeMatch = inside.match(/["']([^"']+)["']/);
              if (modeMatch && /^(update|share|no key update|key share)$/i.test(modeMatch[1]!)) {
                let locked: LockTable[] = tables;
                const ofMatch = inside.match(/\bof\s*:\s*\[?\s*([A-Za-z_$][\w$]*)/);
                if (ofMatch) {
                  const only = tableFromExpr(ofMatch[1]!, aliases);
                  locked = only ? [only] : [];
                }
                locked.forEach((table, tableIndex) => {
                  events.push({ idx: base + k + tableIndex / 1000, table, method: `select for ${modeMatch[1]}` });
                });
              }
            }
          }
        }
      }
      opRe.lastIndex = k;
    } else if (method === "execute") {
      let j = op.index + op[0].length;
      while (j < text.length && /\s/.test(text[j]!)) j += 1;
      if (text[j] !== "(") continue;
      const closeParen = scanBalanced(text, j);
      if (closeParen < 0) continue;
      const arg = text.slice(j + 1, closeParen);
      const backtick = arg.indexOf("`");
      if (backtick < 0) continue;
      let k = backtick + 1;
      let template = "";
      while (k < arg.length) {
        const ch = arg[k]!;
        if (ch === "\\") {
          template += ch + (arg[k + 1] ?? "");
          k += 2;
          continue;
        }
        if (ch === "`") break;
        if (ch === "$" && arg[k + 1] === "{") {
          let d = 1;
          template += "${";
          k += 2;
          while (k < arg.length && d > 0) {
            if (arg[k] === "{") d += 1;
            else if (arg[k] === "}") d -= 1;
            template += arg[k];
            k += 1;
          }
          continue;
        }
        template += ch;
        k += 1;
      }
      const rawLocks = rawSqlLocks(template, aliases);
      rawLocks.forEach((table, lockIndex) => {
        events.push({ idx: base + op!.index + lockIndex / 1000, table, method: "raw sql" });
      });
      opRe.lastIndex = op.index + closeParen;
    }
  }
  if (helperDefs.size > 0) {
    const helperNames = [...helperDefs.keys()].filter((name) => !helperStack.includes(name));
    if (helperNames.length > 0) {
      const escapedNames = helperNames.map((name) => name.replace(/\$/g, "\\$")).join("|");
      const callRe = new RegExp(`(?<!function\\s)(?<![\\w$.])(${escapedNames})\\s*\\(`, "g");
      let call: RegExpExecArray | null;
      while ((call = callRe.exec(text))) {
        const helperName = call[1]!;
        const def = helperDefs.get(helperName)!;
        const openParen = call.index + call[0].length - 1;
        const closeParen = scanBalanced(text, openParen);
        if (closeParen < 0) continue;
        const args = splitTopLevelArguments(text.slice(openParen + 1, closeParen));
        const escapedHandles = [...handles].map((handle) => handle.replace(/\$/g, "\\$")).join("|");
        const handleArgument = new RegExp(`^(?:${escapedHandles})(?:\\s|$)`);
        const helperHandles: string[] = [];
        for (let index = 0; index < Math.min(def.params.length, args.length); index += 1) {
          if (handleArgument.test(args[index]!.trim())) helperHandles.push(def.params[index]!);
        }
        if (helperHandles.length === 0) continue;
        // Follow only an issue-only lock helper (for example a shared
        // issue-first claim helper). Helpers that touch other tables are left
        // to their own transaction callbacks so this guard keeps its existing view.
        const helperEvents = locksInCallback(
          src,
          def.bodyStart,
          def.bodyEnd,
          helperHandles[0]!,
          aliases,
          new Map(),
          [...helperStack, helperName],
        );
        if (helperEvents.length === 0 || helperEvents.some((event) => event.table !== "issues")) continue;
        // The helper is called at this point in the transaction callback: its locks
        // count at the call site, not at the helper's definition location.
        helperEvents.forEach((event, lockIndex) => {
          events.push({ idx: base + call!.index + lockIndex / 1000, table: event.table, method: event.method });
        });
      }
    }
  }
  events.sort((a, b) => a.idx - b.idx);
  return events;
}

const FUNCTION_PATTERNS = [
  /\bfunction\s+([A-Za-z_$][\w$]*)/,
  /\bconst\s+([A-Za-z_$][\w$]*)\s*=\s*(?:async\s*)?\(/,
  /\bconst\s+([A-Za-z_$][\w$]*)\s*=\s*async\b/,
];
function enclosingFunctionName(lines: string[], lineIndex: number): string {
  for (let i = lineIndex; i >= 0; i -= 1) {
    const line = lines[i]!;
    for (const pattern of FUNCTION_PATTERNS) {
      const match = line.match(pattern);
      if (match) return match[1]!;
    }
    const method = line.match(/^\s*(?:async\s+)?([A-Za-z_$][\w$]*)\s*\([^)]*\)\s*(?::[^{]+)?\{\s*$/);
    if (method && !["if", "for", "while", "switch", "catch", "return"].includes(method[1]!)) return method[1]!;
  }
  return "module";
}

function findViolations(): Violation[] {
  const violations: Omit<Violation, "key">[] = [];
  for (const file of walkSourceFiles(SERVER_SRC)) {
    const src = readFileSync(file, "utf8");
    if (!src.includes(".transaction")) continue;
    const aliases = importAliases(src);
    const helperDefs = findLocalHelperDefinitions(src);
    const lines = src.split("\n");
    const relativeFile = path.relative(REPO_ROOT, file).split(path.sep).join("/");
    const transactionRe = /\.transaction\s*\(/g;
    let txMatch: RegExpExecArray | null;
    while ((txMatch = transactionRe.exec(src))) {
      const open = src.indexOf("(", txMatch.index + ".transaction".length);
      const close = scanBalanced(src, open);
      if (close < 0) continue;
      const arg = src.slice(open + 1, close);
      let txName: string;
      let bodyStartAbs: number;
      let bodyEndAbs: number;
      const arrow = arg.match(/(?:async\s*)?\(?\s*([A-Za-z_$][\w$]*)\s*(?::\s*[^,)=]+)?\s*(?:,[^)]*)?\)?\s*=>/);
      if (arrow) {
        txName = arrow[1]!;
        const arrowEnd = open + 1 + arrow.index! + arrow[0].length;
        let j = arrowEnd;
        while (j < close && /\s/.test(src[j]!)) j += 1;
        if (src[j] === "{") {
          const bodyEnd = scanBalanced(src, j, "{", "}");
          if (bodyEnd < 0 || bodyEnd > close) continue;
          bodyStartAbs = j + 1;
          bodyEndAbs = bodyEnd;
        } else {
          bodyStartAbs = j;
          bodyEndAbs = close;
        }
      } else {
        const fn = arg.match(/\bfunction\s*(?:[A-Za-z_$][\w$]*)?\s*\(\s*([A-Za-z_$][\w$]*)/);
        if (!fn) continue;
        txName = fn[1]!;
        const fnOffset = open + 1 + fn.index!;
        const pOpen = src.indexOf("(", fnOffset);
        const pClose = scanBalanced(src, pOpen);
        let j = pClose + 1;
        while (j < close && /\s/.test(src[j]!)) j += 1;
        if (src[j] !== "{") continue;
        const bodyEnd = scanBalanced(src, j, "{", "}");
        if (bodyEnd < 0 || bodyEnd > close) continue;
        bodyStartAbs = j + 1;
        bodyEndAbs = bodyEnd;
      }
      const events = locksInCallback(src, bodyStartAbs, bodyEndAbs, txName, aliases, helperDefs);
      const first = new Map<LockTable, LockEvent>();
      for (const event of events) {
        if (!first.has(event.table)) first.set(event.table, event);
      }
      const transactionLine = lineAt(src, txMatch.index);
      const firstLines: Partial<Record<LockTable, number>> = {};
      for (const [table, event] of first) firstLines[table] = lineAt(src, event.idx);
      for (const rule of PAIR_RULES) {
        const earlier = first.get(rule.earlier);
        const later = first.get(rule.later);
        if (!earlier || !later) continue;
        if (earlier.idx >= later.idx) continue;
        violations.push({
          kind: rule.kind,
          order: rule.order,
          file: relativeFile,
          line: transactionLine,
          lockLine: lineAt(src, earlier.idx),
          first: firstLines,
        });
      }
    }
  }

  // Stable keys for the shrinking allow-list: file + order + enclosing function.
  // Duplicate keys in one function fall back to the transaction line.
  const keyCounts = new Map<string, number>();
  for (const violation of violations) {
    const lines = readFileSync(path.join(REPO_ROOT, violation.file), "utf8").split("\n");
    const baseKey = `${violation.file}|${violation.order}|${enclosingFunctionName(lines, violation.line - 1)}`;
    keyCounts.set(baseKey, (keyCounts.get(baseKey) ?? 0) + 1);
  }
  const seen = new Map<string, number>();
  const keyed: Violation[] = violations.map((violation) => {
    const lines = readFileSync(path.join(REPO_ROOT, violation.file), "utf8").split("\n");
    const baseKey = `${violation.file}|${violation.order}|${enclosingFunctionName(lines, violation.line - 1)}`;
    if ((keyCounts.get(baseKey) ?? 0) > 1) {
      const index = (seen.get(baseKey) ?? 0) + 1;
      seen.set(baseKey, index);
      return { ...violation, key: `${baseKey}#${index}` };
    }
    return { ...violation, key: baseKey };
  });
  return keyed.sort((a, b) => a.file.localeCompare(b.file) || a.line - b.line || a.kind.localeCompare(b.kind));
}

function formatViolationList(violations: readonly Violation[]): string {
  return violations
    .map((violation) => {
      const locks = Object.entries(violation.first)
        .map(([table, line]) => `${table}:${line}`)
        .join(", ");
      return `${violation.kind} ${violation.order} ${violation.file}:${violation.line} (first locks: ${locks})`;
    })
    .join("\n");
}

describe("global multi-table row-lock order", () => {
  const violations = findViolations();

  it("locks issues -> native_run_finalizations -> heartbeat_runs, allowing only known shrinking exceptions", () => {
    console.log(`[row-lock-order] ${violations.length} violation(s)\n${formatViolationList(violations)}`);
    const unexpected = violations.filter((violation) => !KNOWN_VIOLATIONS.has(violation.key));
    expect(
      unexpected,
      `Row-lock violations outside the shrinking allow-list (${unexpected.length}):\n${formatViolationList(unexpected)}`,
    ).toEqual([]);
  });

  it("keeps the known-violation allow-list free of stale entries", () => {
    const currentKeys = new Set(violations.map((violation) => violation.key));
    const stale = [...KNOWN_VIOLATIONS].filter((key) => !currentKeys.has(key));
    expect(stale, `Fixed paths must be removed from KNOWN_VIOLATIONS:\n${stale.join("\n")}`).toEqual([]);
  });
});
