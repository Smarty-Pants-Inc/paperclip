import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agentRuntimeState, agents, companies, createDb } from "@paperclipai/db";
import { readProviderRateLimits, summarizeProviderRateLimits, type ProviderRateLimitSnapshot } from "@paperclipai/shared";
import { recordAgentProviderRateLimits } from "../services/agent-provider-rate-limits.js";
import {
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";

const NOW = Date.parse("2026-11-05T15:30:00.000Z");
type Fixture = { scenario: number; step: string; event: { eventType: string; payload: Record<string, unknown> } };

// Exact stdout from the disposable Rust probe ci4e_probe.rs on the 6d679271
// Runner: partial markers after a legacy state restore (keep snapshot, clear
// codex_rate_limit_window_observed_at), complete markers without the restore,
// and the old unmarked producer output. Provider inputs are synthetic; the
// notices, server writer, embedded PostgreSQL and shared summary are real.
const PARTIAL_RUST_NOTICES: Fixture[] = [
  {
    "event": {
      "eventType": "provider.notice.recorded",
      "payload": {
        "category": "provider.rate_limits",
        "details": [
          {
            "name": "rateLimits",
            "value": "{\"credits\":null,\"limitReached\":null,\"observedAt\":\"2026-11-05T15:00:00Z\",\"provider\":\"openai\",\"schema\":\"paperclip.provider.rate_limits.v1\",\"windows\":[{\"id\":\"codex.primary\",\"label\":\"5-hour window\",\"resetsAt\":\"2026-11-05T15:45:00Z\",\"shortLabel\":\"5h\",\"status\":null,\"usedPercent\":70.0,\"windowMinutes\":300}]}"
          },
          {
            "name": "rateLimitsObservedAt",
            "value": "{\"provider\":\"openai\",\"windows\":{\"codex.primary\":\"2026-11-05T15:00:00Z\"}}"
          }
        ],
        "noticeId": "codex-rate-limits-1",
        "recoverable": true,
        "schema": "paperclip.provider.notice.v1",
        "scope": "account",
        "severity": "info",
        "summary": "Codex rate limits: 5-hour window 70%",
        "userActionable": false
      }
    },
    "scenario": 1,
    "step": "A primary 70 at 00"
  },
  {
    "event": {
      "eventType": "provider.notice.recorded",
      "payload": {
        "category": "provider.rate_limits",
        "details": [
          {
            "name": "rateLimits",
            "value": "{\"credits\":null,\"limitReached\":null,\"observedAt\":\"2026-11-05T15:10:00Z\",\"provider\":\"openai\",\"schema\":\"paperclip.provider.rate_limits.v1\",\"windows\":[{\"id\":\"codex.primary\",\"label\":\"5-hour window\",\"resetsAt\":\"2026-11-05T15:45:00Z\",\"shortLabel\":\"5h\",\"status\":null,\"usedPercent\":78.0,\"windowMinutes\":300}]}"
          },
          {
            "name": "rateLimitsObservedAt",
            "value": "{\"provider\":\"openai\",\"windows\":{\"codex.primary\":\"2026-11-05T15:10:00Z\"}}"
          }
        ],
        "noticeId": "codex-rate-limits-1",
        "recoverable": true,
        "schema": "paperclip.provider.notice.v1",
        "scope": "account",
        "severity": "info",
        "summary": "Codex rate limits: 5-hour window 78%",
        "userActionable": false
      }
    },
    "scenario": 1,
    "step": "B primary 78 at 10"
  },
  {
    "event": {
      "eventType": "provider.notice.recorded",
      "payload": {
        "category": "provider.rate_limits",
        "details": [
          {
            "name": "rateLimits",
            "value": "{\"credits\":null,\"limitReached\":null,\"observedAt\":\"2026-11-05T15:20:00Z\",\"provider\":\"openai\",\"schema\":\"paperclip.provider.rate_limits.v1\",\"windows\":[{\"id\":\"codex.secondary\",\"label\":\"Weekly\",\"resetsAt\":\"2026-11-12T15:00:00Z\",\"shortLabel\":\"7d\",\"status\":null,\"usedPercent\":55.0,\"windowMinutes\":10080}]}"
          },
          {
            "name": "rateLimitsObservedAt",
            "value": "{\"provider\":\"openai\",\"windows\":{\"codex.secondary\":\"2026-11-05T15:20:00Z\"}}"
          }
        ],
        "noticeId": "codex-rate-limits-1",
        "recoverable": true,
        "schema": "paperclip.provider.notice.v1",
        "scope": "account",
        "severity": "info",
        "summary": "Codex rate limits: Weekly 55%",
        "userActionable": false
      }
    },
    "scenario": 1,
    "step": "C weekly 55 at 20"
  },
  {
    "event": {
      "eventType": "provider.notice.recorded",
      "payload": {
        "category": "provider.rate_limits",
        "details": [
          {
            "name": "rateLimits",
            "value": "{\"credits\":null,\"limitReached\":null,\"observedAt\":\"2026-11-05T15:15:00Z\",\"provider\":\"openai\",\"schema\":\"paperclip.provider.rate_limits.v1\",\"windows\":[{\"id\":\"codex.primary\",\"label\":\"5-hour window\",\"resetsAt\":\"2026-11-05T15:45:00Z\",\"shortLabel\":\"5h\",\"status\":null,\"usedPercent\":70.0,\"windowMinutes\":300},{\"id\":\"codex.secondary\",\"label\":\"Weekly\",\"resetsAt\":\"2026-11-12T15:00:00Z\",\"shortLabel\":\"7d\",\"status\":null,\"usedPercent\":55.0,\"windowMinutes\":10080}]}"
          },
          {
            "name": "rateLimitsObservedAt",
            "value": "{\"provider\":\"openai\",\"windows\":{\"codex.secondary\":\"2026-11-05T15:15:00Z\"}}"
          }
        ],
        "noticeId": "codex-rate-limits-2",
        "recoverable": true,
        "schema": "paperclip.provider.notice.v1",
        "scope": "account",
        "severity": "info",
        "summary": "Codex rate limits: 5-hour window 70%, Weekly 55%",
        "userActionable": false
      }
    },
    "scenario": 1,
    "step": "A delayed weekly-only 55 at 15"
  },
  {
    "event": {
      "eventType": "provider.notice.recorded",
      "payload": {
        "category": "provider.rate_limits",
        "details": [
          {
            "name": "rateLimits",
            "value": "{\"credits\":null,\"limitReached\":null,\"observedAt\":\"2026-11-05T15:00:00Z\",\"provider\":\"openai\",\"schema\":\"paperclip.provider.rate_limits.v1\",\"windows\":[{\"id\":\"codex.primary\",\"label\":\"5-hour window\",\"resetsAt\":\"2026-11-05T15:45:00Z\",\"shortLabel\":\"5h\",\"status\":null,\"usedPercent\":70.0,\"windowMinutes\":300}]}"
          },
          {
            "name": "rateLimitsObservedAt",
            "value": "{\"provider\":\"openai\",\"windows\":{\"codex.primary\":\"2026-11-05T15:00:00Z\"}}"
          }
        ],
        "noticeId": "codex-rate-limits-1",
        "recoverable": true,
        "schema": "paperclip.provider.notice.v1",
        "scope": "account",
        "severity": "info",
        "summary": "Codex rate limits: 5-hour window 70%",
        "userActionable": false
      }
    },
    "scenario": 2,
    "step": "A primary 70 at 00"
  },
  {
    "event": {
      "eventType": "provider.notice.recorded",
      "payload": {
        "category": "provider.rate_limits",
        "details": [
          {
            "name": "rateLimits",
            "value": "{\"credits\":null,\"limitReached\":null,\"observedAt\":\"2026-11-05T15:20:00Z\",\"provider\":\"openai\",\"schema\":\"paperclip.provider.rate_limits.v1\",\"windows\":[{\"id\":\"codex.primary\",\"label\":\"5-hour window\",\"resetsAt\":\"2026-11-05T15:45:00Z\",\"shortLabel\":\"5h\",\"status\":null,\"usedPercent\":70.0,\"windowMinutes\":300},{\"id\":\"codex.secondary\",\"label\":\"Weekly\",\"resetsAt\":\"2026-11-12T15:00:00Z\",\"shortLabel\":\"7d\",\"status\":null,\"usedPercent\":55.0,\"windowMinutes\":10080}]}"
          },
          {
            "name": "rateLimitsObservedAt",
            "value": "{\"provider\":\"openai\",\"windows\":{\"codex.secondary\":\"2026-11-05T15:20:00Z\"}}"
          }
        ],
        "noticeId": "codex-rate-limits-2",
        "recoverable": true,
        "schema": "paperclip.provider.notice.v1",
        "scope": "account",
        "severity": "info",
        "summary": "Codex rate limits: 5-hour window 70%, Weekly 55%",
        "userActionable": false
      }
    },
    "scenario": 2,
    "step": "A weekly-only 55 at 20"
  },
  {
    "event": {
      "eventType": "provider.notice.recorded",
      "payload": {
        "category": "provider.rate_limits",
        "details": [
          {
            "name": "rateLimits",
            "value": "{\"credits\":null,\"limitReached\":null,\"observedAt\":\"2026-11-05T15:10:00Z\",\"provider\":\"openai\",\"schema\":\"paperclip.provider.rate_limits.v1\",\"windows\":[{\"id\":\"codex.primary\",\"label\":\"5-hour window\",\"resetsAt\":\"2026-11-05T15:45:00Z\",\"shortLabel\":\"5h\",\"status\":null,\"usedPercent\":78.0,\"windowMinutes\":300}]}"
          },
          {
            "name": "rateLimitsObservedAt",
            "value": "{\"provider\":\"openai\",\"windows\":{\"codex.primary\":\"2026-11-05T15:10:00Z\"}}"
          }
        ],
        "noticeId": "codex-rate-limits-1",
        "recoverable": true,
        "schema": "paperclip.provider.notice.v1",
        "scope": "account",
        "severity": "info",
        "summary": "Codex rate limits: 5-hour window 78%",
        "userActionable": false
      }
    },
    "scenario": 2,
    "step": "B delayed primary 78 at 10"
  }
];

const COMPLETE_RUST_NOTICES: Fixture[] = [
  {
    "event": {
      "eventType": "provider.notice.recorded",
      "payload": {
        "category": "provider.rate_limits",
        "details": [
          {
            "name": "rateLimits",
            "value": "{\"credits\":null,\"limitReached\":null,\"observedAt\":\"2026-11-05T15:00:00Z\",\"provider\":\"openai\",\"schema\":\"paperclip.provider.rate_limits.v1\",\"windows\":[{\"id\":\"codex.primary\",\"label\":\"5-hour window\",\"resetsAt\":\"2026-11-05T15:45:00Z\",\"shortLabel\":\"5h\",\"status\":null,\"usedPercent\":70.0,\"windowMinutes\":300}]}"
          },
          {
            "name": "rateLimitsObservedAt",
            "value": "{\"provider\":\"openai\",\"windows\":{\"codex.primary\":\"2026-11-05T15:00:00Z\"}}"
          }
        ],
        "noticeId": "codex-rate-limits-1",
        "recoverable": true,
        "schema": "paperclip.provider.notice.v1",
        "scope": "account",
        "severity": "info",
        "summary": "Codex rate limits: 5-hour window 70%",
        "userActionable": false
      }
    },
    "scenario": 1,
    "step": "A primary 70 at 00"
  },
  {
    "event": {
      "eventType": "provider.notice.recorded",
      "payload": {
        "category": "provider.rate_limits",
        "details": [
          {
            "name": "rateLimits",
            "value": "{\"credits\":null,\"limitReached\":null,\"observedAt\":\"2026-11-05T15:10:00Z\",\"provider\":\"openai\",\"schema\":\"paperclip.provider.rate_limits.v1\",\"windows\":[{\"id\":\"codex.primary\",\"label\":\"5-hour window\",\"resetsAt\":\"2026-11-05T15:45:00Z\",\"shortLabel\":\"5h\",\"status\":null,\"usedPercent\":78.0,\"windowMinutes\":300}]}"
          },
          {
            "name": "rateLimitsObservedAt",
            "value": "{\"provider\":\"openai\",\"windows\":{\"codex.primary\":\"2026-11-05T15:10:00Z\"}}"
          }
        ],
        "noticeId": "codex-rate-limits-1",
        "recoverable": true,
        "schema": "paperclip.provider.notice.v1",
        "scope": "account",
        "severity": "info",
        "summary": "Codex rate limits: 5-hour window 78%",
        "userActionable": false
      }
    },
    "scenario": 1,
    "step": "B primary 78 at 10"
  },
  {
    "event": {
      "eventType": "provider.notice.recorded",
      "payload": {
        "category": "provider.rate_limits",
        "details": [
          {
            "name": "rateLimits",
            "value": "{\"credits\":null,\"limitReached\":null,\"observedAt\":\"2026-11-05T15:20:00Z\",\"provider\":\"openai\",\"schema\":\"paperclip.provider.rate_limits.v1\",\"windows\":[{\"id\":\"codex.secondary\",\"label\":\"Weekly\",\"resetsAt\":\"2026-11-12T15:00:00Z\",\"shortLabel\":\"7d\",\"status\":null,\"usedPercent\":55.0,\"windowMinutes\":10080}]}"
          },
          {
            "name": "rateLimitsObservedAt",
            "value": "{\"provider\":\"openai\",\"windows\":{\"codex.secondary\":\"2026-11-05T15:20:00Z\"}}"
          }
        ],
        "noticeId": "codex-rate-limits-1",
        "recoverable": true,
        "schema": "paperclip.provider.notice.v1",
        "scope": "account",
        "severity": "info",
        "summary": "Codex rate limits: Weekly 55%",
        "userActionable": false
      }
    },
    "scenario": 1,
    "step": "C weekly 55 at 20"
  },
  {
    "event": {
      "eventType": "provider.notice.recorded",
      "payload": {
        "category": "provider.rate_limits",
        "details": [
          {
            "name": "rateLimits",
            "value": "{\"credits\":null,\"limitReached\":null,\"observedAt\":\"2026-11-05T15:15:00Z\",\"provider\":\"openai\",\"schema\":\"paperclip.provider.rate_limits.v1\",\"windows\":[{\"id\":\"codex.primary\",\"label\":\"5-hour window\",\"resetsAt\":\"2026-11-05T15:45:00Z\",\"shortLabel\":\"5h\",\"status\":null,\"usedPercent\":70.0,\"windowMinutes\":300},{\"id\":\"codex.secondary\",\"label\":\"Weekly\",\"resetsAt\":\"2026-11-12T15:00:00Z\",\"shortLabel\":\"7d\",\"status\":null,\"usedPercent\":55.0,\"windowMinutes\":10080}]}"
          },
          {
            "name": "rateLimitsObservedAt",
            "value": "{\"provider\":\"openai\",\"windows\":{\"codex.primary\":\"2026-11-05T15:00:00Z\",\"codex.secondary\":\"2026-11-05T15:15:00Z\"}}"
          }
        ],
        "noticeId": "codex-rate-limits-2",
        "recoverable": true,
        "schema": "paperclip.provider.notice.v1",
        "scope": "account",
        "severity": "info",
        "summary": "Codex rate limits: 5-hour window 70%, Weekly 55%",
        "userActionable": false
      }
    },
    "scenario": 1,
    "step": "A delayed weekly-only 55 at 15"
  },
  {
    "event": {
      "eventType": "provider.notice.recorded",
      "payload": {
        "category": "provider.rate_limits",
        "details": [
          {
            "name": "rateLimits",
            "value": "{\"credits\":null,\"limitReached\":null,\"observedAt\":\"2026-11-05T15:00:00Z\",\"provider\":\"openai\",\"schema\":\"paperclip.provider.rate_limits.v1\",\"windows\":[{\"id\":\"codex.primary\",\"label\":\"5-hour window\",\"resetsAt\":\"2026-11-05T15:45:00Z\",\"shortLabel\":\"5h\",\"status\":null,\"usedPercent\":70.0,\"windowMinutes\":300}]}"
          },
          {
            "name": "rateLimitsObservedAt",
            "value": "{\"provider\":\"openai\",\"windows\":{\"codex.primary\":\"2026-11-05T15:00:00Z\"}}"
          }
        ],
        "noticeId": "codex-rate-limits-1",
        "recoverable": true,
        "schema": "paperclip.provider.notice.v1",
        "scope": "account",
        "severity": "info",
        "summary": "Codex rate limits: 5-hour window 70%",
        "userActionable": false
      }
    },
    "scenario": 2,
    "step": "A primary 70 at 00"
  },
  {
    "event": {
      "eventType": "provider.notice.recorded",
      "payload": {
        "category": "provider.rate_limits",
        "details": [
          {
            "name": "rateLimits",
            "value": "{\"credits\":null,\"limitReached\":null,\"observedAt\":\"2026-11-05T15:20:00Z\",\"provider\":\"openai\",\"schema\":\"paperclip.provider.rate_limits.v1\",\"windows\":[{\"id\":\"codex.primary\",\"label\":\"5-hour window\",\"resetsAt\":\"2026-11-05T15:45:00Z\",\"shortLabel\":\"5h\",\"status\":null,\"usedPercent\":70.0,\"windowMinutes\":300},{\"id\":\"codex.secondary\",\"label\":\"Weekly\",\"resetsAt\":\"2026-11-12T15:00:00Z\",\"shortLabel\":\"7d\",\"status\":null,\"usedPercent\":55.0,\"windowMinutes\":10080}]}"
          },
          {
            "name": "rateLimitsObservedAt",
            "value": "{\"provider\":\"openai\",\"windows\":{\"codex.primary\":\"2026-11-05T15:00:00Z\",\"codex.secondary\":\"2026-11-05T15:20:00Z\"}}"
          }
        ],
        "noticeId": "codex-rate-limits-2",
        "recoverable": true,
        "schema": "paperclip.provider.notice.v1",
        "scope": "account",
        "severity": "info",
        "summary": "Codex rate limits: 5-hour window 70%, Weekly 55%",
        "userActionable": false
      }
    },
    "scenario": 2,
    "step": "A weekly-only 55 at 20"
  },
  {
    "event": {
      "eventType": "provider.notice.recorded",
      "payload": {
        "category": "provider.rate_limits",
        "details": [
          {
            "name": "rateLimits",
            "value": "{\"credits\":null,\"limitReached\":null,\"observedAt\":\"2026-11-05T15:10:00Z\",\"provider\":\"openai\",\"schema\":\"paperclip.provider.rate_limits.v1\",\"windows\":[{\"id\":\"codex.primary\",\"label\":\"5-hour window\",\"resetsAt\":\"2026-11-05T15:45:00Z\",\"shortLabel\":\"5h\",\"status\":null,\"usedPercent\":78.0,\"windowMinutes\":300}]}"
          },
          {
            "name": "rateLimitsObservedAt",
            "value": "{\"provider\":\"openai\",\"windows\":{\"codex.primary\":\"2026-11-05T15:10:00Z\"}}"
          }
        ],
        "noticeId": "codex-rate-limits-1",
        "recoverable": true,
        "schema": "paperclip.provider.notice.v1",
        "scope": "account",
        "severity": "info",
        "summary": "Codex rate limits: 5-hour window 78%",
        "userActionable": false
      }
    },
    "scenario": 2,
    "step": "B delayed primary 78 at 10"
  }
];

const UNMARKED_RUST_NOTICES: Fixture[] = [
  {
    "event": {
      "eventType": "provider.notice.recorded",
      "payload": {
        "category": "provider.rate_limits",
        "details": [
          {
            "name": "rateLimits",
            "value": "{\"credits\":null,\"limitReached\":null,\"observedAt\":\"2026-11-05T15:00:00Z\",\"provider\":\"openai\",\"schema\":\"paperclip.provider.rate_limits.v1\",\"windows\":[{\"id\":\"codex.primary\",\"label\":\"5-hour window\",\"resetsAt\":\"2026-11-05T15:45:00Z\",\"shortLabel\":\"5h\",\"status\":null,\"usedPercent\":70.0,\"windowMinutes\":300}]}"
          }
        ],
        "noticeId": "codex-rate-limits-1",
        "recoverable": true,
        "schema": "paperclip.provider.notice.v1",
        "scope": "account",
        "severity": "info",
        "summary": "Codex rate limits: 5-hour window 70%",
        "userActionable": false
      }
    },
    "scenario": 1,
    "step": "A primary 70 at 00"
  },
  {
    "event": {
      "eventType": "provider.notice.recorded",
      "payload": {
        "category": "provider.rate_limits",
        "details": [
          {
            "name": "rateLimits",
            "value": "{\"credits\":null,\"limitReached\":null,\"observedAt\":\"2026-11-05T15:10:00Z\",\"provider\":\"openai\",\"schema\":\"paperclip.provider.rate_limits.v1\",\"windows\":[{\"id\":\"codex.primary\",\"label\":\"5-hour window\",\"resetsAt\":\"2026-11-05T15:45:00Z\",\"shortLabel\":\"5h\",\"status\":null,\"usedPercent\":78.0,\"windowMinutes\":300}]}"
          }
        ],
        "noticeId": "codex-rate-limits-1",
        "recoverable": true,
        "schema": "paperclip.provider.notice.v1",
        "scope": "account",
        "severity": "info",
        "summary": "Codex rate limits: 5-hour window 78%",
        "userActionable": false
      }
    },
    "scenario": 1,
    "step": "B primary 78 at 10"
  },
  {
    "event": {
      "eventType": "provider.notice.recorded",
      "payload": {
        "category": "provider.rate_limits",
        "details": [
          {
            "name": "rateLimits",
            "value": "{\"credits\":null,\"limitReached\":null,\"observedAt\":\"2026-11-05T15:20:00Z\",\"provider\":\"openai\",\"schema\":\"paperclip.provider.rate_limits.v1\",\"windows\":[{\"id\":\"codex.secondary\",\"label\":\"Weekly\",\"resetsAt\":\"2026-11-12T15:00:00Z\",\"shortLabel\":\"7d\",\"status\":null,\"usedPercent\":55.0,\"windowMinutes\":10080}]}"
          }
        ],
        "noticeId": "codex-rate-limits-1",
        "recoverable": true,
        "schema": "paperclip.provider.notice.v1",
        "scope": "account",
        "severity": "info",
        "summary": "Codex rate limits: Weekly 55%",
        "userActionable": false
      }
    },
    "scenario": 1,
    "step": "C weekly 55 at 20"
  },
  {
    "event": {
      "eventType": "provider.notice.recorded",
      "payload": {
        "category": "provider.rate_limits",
        "details": [
          {
            "name": "rateLimits",
            "value": "{\"credits\":null,\"limitReached\":null,\"observedAt\":\"2026-11-05T15:15:00Z\",\"provider\":\"openai\",\"schema\":\"paperclip.provider.rate_limits.v1\",\"windows\":[{\"id\":\"codex.primary\",\"label\":\"5-hour window\",\"resetsAt\":\"2026-11-05T15:45:00Z\",\"shortLabel\":\"5h\",\"status\":null,\"usedPercent\":70.0,\"windowMinutes\":300},{\"id\":\"codex.secondary\",\"label\":\"Weekly\",\"resetsAt\":\"2026-11-12T15:00:00Z\",\"shortLabel\":\"7d\",\"status\":null,\"usedPercent\":55.0,\"windowMinutes\":10080}]}"
          }
        ],
        "noticeId": "codex-rate-limits-2",
        "recoverable": true,
        "schema": "paperclip.provider.notice.v1",
        "scope": "account",
        "severity": "info",
        "summary": "Codex rate limits: 5-hour window 70%, Weekly 55%",
        "userActionable": false
      }
    },
    "scenario": 1,
    "step": "A delayed weekly-only 55 at 15"
  },
  {
    "event": {
      "eventType": "provider.notice.recorded",
      "payload": {
        "category": "provider.rate_limits",
        "details": [
          {
            "name": "rateLimits",
            "value": "{\"credits\":null,\"limitReached\":null,\"observedAt\":\"2026-11-05T15:00:00Z\",\"provider\":\"openai\",\"schema\":\"paperclip.provider.rate_limits.v1\",\"windows\":[{\"id\":\"codex.primary\",\"label\":\"5-hour window\",\"resetsAt\":\"2026-11-05T15:45:00Z\",\"shortLabel\":\"5h\",\"status\":null,\"usedPercent\":70.0,\"windowMinutes\":300}]}"
          }
        ],
        "noticeId": "codex-rate-limits-1",
        "recoverable": true,
        "schema": "paperclip.provider.notice.v1",
        "scope": "account",
        "severity": "info",
        "summary": "Codex rate limits: 5-hour window 70%",
        "userActionable": false
      }
    },
    "scenario": 2,
    "step": "A primary 70 at 00"
  },
  {
    "event": {
      "eventType": "provider.notice.recorded",
      "payload": {
        "category": "provider.rate_limits",
        "details": [
          {
            "name": "rateLimits",
            "value": "{\"credits\":null,\"limitReached\":null,\"observedAt\":\"2026-11-05T15:20:00Z\",\"provider\":\"openai\",\"schema\":\"paperclip.provider.rate_limits.v1\",\"windows\":[{\"id\":\"codex.primary\",\"label\":\"5-hour window\",\"resetsAt\":\"2026-11-05T15:45:00Z\",\"shortLabel\":\"5h\",\"status\":null,\"usedPercent\":70.0,\"windowMinutes\":300},{\"id\":\"codex.secondary\",\"label\":\"Weekly\",\"resetsAt\":\"2026-11-12T15:00:00Z\",\"shortLabel\":\"7d\",\"status\":null,\"usedPercent\":55.0,\"windowMinutes\":10080}]}"
          }
        ],
        "noticeId": "codex-rate-limits-2",
        "recoverable": true,
        "schema": "paperclip.provider.notice.v1",
        "scope": "account",
        "severity": "info",
        "summary": "Codex rate limits: 5-hour window 70%, Weekly 55%",
        "userActionable": false
      }
    },
    "scenario": 2,
    "step": "A weekly-only 55 at 20"
  },
  {
    "event": {
      "eventType": "provider.notice.recorded",
      "payload": {
        "category": "provider.rate_limits",
        "details": [
          {
            "name": "rateLimits",
            "value": "{\"credits\":null,\"limitReached\":null,\"observedAt\":\"2026-11-05T15:10:00Z\",\"provider\":\"openai\",\"schema\":\"paperclip.provider.rate_limits.v1\",\"windows\":[{\"id\":\"codex.primary\",\"label\":\"5-hour window\",\"resetsAt\":\"2026-11-05T15:45:00Z\",\"shortLabel\":\"5h\",\"status\":null,\"usedPercent\":78.0,\"windowMinutes\":300}]}"
          }
        ],
        "noticeId": "codex-rate-limits-1",
        "recoverable": true,
        "schema": "paperclip.provider.notice.v1",
        "scope": "account",
        "severity": "info",
        "summary": "Codex rate limits: 5-hour window 78%",
        "userActionable": false
      }
    },
    "scenario": 2,
    "step": "B delayed primary 78 at 10"
  }
];

function emittedDetails(event: Fixture["event"]): Array<{ name: string; value: string }> {
  return event.payload.details as Array<{ name: string; value: string }>;
}

function emittedSnapshot(event: Fixture["event"]): ProviderRateLimitSnapshot {
  const detail = emittedDetails(event).find((entry) => entry.name === "rateLimits");
  if (!detail) throw new Error("notice did not carry a rateLimits detail");
  return JSON.parse(detail.value) as ProviderRateLimitSnapshot;
}

function emittedMarkerWindows(event: Fixture["event"]): Record<string, string> | null {
  const detail = emittedDetails(event).find((entry) => entry.name === "rateLimitsObservedAt");
  if (!detail) return null;
  return (JSON.parse(detail.value) as { windows: Record<string, string> }).windows;
}

function windowValues(snapshot: ProviderRateLimitSnapshot | null) {
  return Object.fromEntries((snapshot?.windows ?? []).map((window) => [window.id, window.usedPercent]));
}

const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("Rust Codex observation markers through the real server writer", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("provider-usage-partial-marker-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await database?.cleanup();
  });

  async function seed() {
    const companyId = randomUUID();
    const agentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Partial marker fixture", issuePrefix: `P${companyId.slice(0, 6)}` });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "Rust Codex partial marker planner",
      adapterType: "paperclip_runner",
      status: "idle",
      adapterConfig: {},
    });
    return { companyId, agentId };
  }

  async function storedState(agentId: string) {
    const row = await db
      .select()
      .from(agentRuntimeState)
      .where(eq(agentRuntimeState.agentId, agentId))
      .then((rows) => rows[0]);
    const snapshot = row ? readProviderRateLimits(row.stateJson) : null;
    const summary = summarizeProviderRateLimits(snapshot, NOW);
    return {
      db: windowValues(snapshot),
      observedAt: snapshot?.observedAt ?? null,
      display: (summary?.current ?? []).map((window) => ({ id: window.id, usedPercent: window.usedPercent })),
      shownWindow: summary?.window ? `${summary.window.id}:${summary.window.usedPercent}` : null,
      tone: summary?.tone ?? null,
    };
  }

  async function runScenario(fixtures: Fixture[], scenario: number, trace: unknown[]) {
    const binding = await seed();
    for (const entry of fixtures.filter((item) => item.scenario === scenario)) {
      const changed = await recordAgentProviderRateLimits(db, binding, entry.event);
      const state = await storedState(binding.agentId);
      const emitted = emittedSnapshot(entry.event);
      const record = {
        scenario,
        step: entry.step,
        emitted: {
          observedAt: emitted.observedAt,
          windows: windowValues(emitted),
          details: emittedDetails(entry.event).map((detail) => detail.name),
          markerWindows: emittedMarkerWindows(entry.event),
        },
        changed,
        db: state.db,
        display: state.display,
        shownWindow: state.shownWindow,
        tone: state.tone,
      };
      trace.push(record);
      console.log(`provider-usage-partial-marker ${JSON.stringify(record)}`);
    }
    return storedState(binding.agentId);
  }

  async function runBoth(fixtures: Fixture[]) {
    const trace: unknown[] = [];
    const first = await runScenario(fixtures, 1, trace);
    expect(first.db).toEqual({ "codex.primary": 78, "codex.secondary": 55 });
    expect(first.display).toEqual([
      { id: "codex.primary", usedPercent: 78 },
      { id: "codex.secondary", usedPercent: 55 },
    ]);
    const second = await runScenario(fixtures, 2, trace);
    expect(second.db).toEqual({ "codex.primary": 78, "codex.secondary": 55 });
    expect(second.display).toEqual([
      { id: "codex.primary", usedPercent: 78 },
      { id: "codex.secondary", usedPercent: 55 },
    ]);
  }

  it("does not invent recency for the cached primary window missing from a partial Rust marker", async () => {
    const delayedA = PARTIAL_RUST_NOTICES.find((item) => item.scenario === 1 && item.step === "A delayed weekly-only 55 at 15");
    const weekly2 = PARTIAL_RUST_NOTICES.find((item) => item.scenario === 2 && item.step === "A weekly-only 55 at 20");
    if (!delayedA || !weekly2) throw new Error("partial Rust fixture is missing a cached-window event");
    expect(windowValues(emittedSnapshot(delayedA.event))).toEqual({ "codex.primary": 70, "codex.secondary": 55 });
    expect(emittedMarkerWindows(delayedA.event)).toEqual({ "codex.secondary": "2026-11-05T15:15:00Z" });
    expect(windowValues(emittedSnapshot(weekly2.event))).toEqual({ "codex.primary": 70, "codex.secondary": 55 });
    expect(emittedMarkerWindows(weekly2.event)).toEqual({ "codex.secondary": "2026-11-05T15:20:00Z" });
    await runBoth(PARTIAL_RUST_NOTICES);
  });

  it("keeps both delayed sequences at 78/55 with the complete Rust marker", async () => {
    const delayedA = COMPLETE_RUST_NOTICES.find((item) => item.scenario === 1 && item.step === "A delayed weekly-only 55 at 15");
    if (!delayedA) throw new Error("complete Rust fixture is missing the delayed weekly event");
    expect(emittedMarkerWindows(delayedA.event)).toEqual({
      "codex.primary": "2026-11-05T15:00:00Z",
      "codex.secondary": "2026-11-05T15:15:00Z",
    });
    await runBoth(COMPLETE_RUST_NOTICES);
  });

  it("keeps both delayed sequences at 78/55 with the unmarked Rust output", async () => {
    const delayedA = UNMARKED_RUST_NOTICES.find((item) => item.scenario === 1 && item.step === "A delayed weekly-only 55 at 15");
    if (!delayedA) throw new Error("unmarked Rust fixture is missing the delayed weekly event");
    expect(emittedMarkerWindows(delayedA.event)).toBeNull();
    await runBoth(UNMARKED_RUST_NOTICES);
  });
});
