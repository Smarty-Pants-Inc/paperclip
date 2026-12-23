import { COMMAND_SECRET_HINTS, redactCommandText } from "@paperclipai/adapter-utils";
import {
  containsStandaloneSecretToken,
  isOrdinaryDiagnosticEnvSetting,
  isPublicExecutorToolSelector,
  looksLikeCredentialJwt,
} from "@paperclipai/adapter-utils/command-redaction";
import {
  getPreservedNotionUploadGrant,
  getPreservedSigV4PostKeys,
  protectStructuredTransferCapabilitiesInText,
  protectTransferCapabilityUrlParameters,
} from "@paperclipai/adapter-utils/transfer-capabilities";
import { looksLikeCredentialToken } from "@paperclipai/shared";

export interface RedactionOptions {
  /**
   * Preserve strictly validated short-lived transfer capabilities (S3/R2/MinIO
   * presigned POST fields, AWS SigV4 / GCS V4 / scoped signed upload &
   * download URLs). Defaults to `false` so durable audit logs, summaries,
   * transcripts, and stored state stay fail-closed.
   */
  preserveTransferCapabilities?: boolean;
  /**
   * Additionally preserve validated Notion MCP single-file upload grants
   * (`upload_url` paired with `upload_headers.authorization`). Defaults to
   * `false` and must only be enabled for live results from a trusted Notion
   * file-upload tool so untrusted text cannot spoof upload bearer headers.
   */
  preserveNotionUploadGrant?: boolean;
}

export const SECRET_FIELD_NAME_PATTERN = String.raw`[A-Za-z0-9_-]*(?:api[-_]?key|access[-_]?token|auth(?:_?token)?|token|authorization(?:[-_]?code)?|bearer|secrets?|passwd|passwords?|credentials?|jwt|private[-_]?key|cookie|connectionstring|browser[-_]?code|login[-_]?url)(?:[-_]?(?:value|header|prod(?:uction)?|dev(?:elopment)?|test|staging|primary|secondary))*`;
export const SECRET_FIELD_NAME_START = String.raw`(?<![A-Za-z0-9_-])`;

const SECRET_PAYLOAD_KEY_RE = new RegExp(`^(?:${SECRET_FIELD_NAME_PATTERN})(?:_plain|_ref)?$`, "i");
// Authorization reasons are policy decision codes, not credentials. They must
// remain visible in audit receipts even though the field name contains
// "authorization". JWT-shaped values are still caught by the value guard below.
const AUDIT_REASON_PAYLOAD_KEY_RE = /^authorizationReason$/;
const AUDIT_SURFACE_PAYLOAD_KEY_RE = /^surface$/;
/**
 * Cleanup counts on a connection-removal receipt (PAP-17119). Their names name
 * the thing they counted — secrets, bindings, tokens — so the key guard above
 * would blank the whole receipt and leave the operator unable to see what a
 * revocation actually tore down. They pass only while the value really is a
 * finite number, so nothing that could carry material rides through on the
 * strength of a familiar key name.
 */
const AUDIT_COUNT_PAYLOAD_KEYS = new Set([
  "secretsRevoked",
  "secretsRetainedShared",
  "credentialRefsCleared",
  "secretBindingsRemoved",
  "tokenIssuanceHashesCleared",
  "gatewayTokensRevoked",
  // PRP usage.reported metrics count model tokens; they never carry token
  // credential material. Keep the exemption closed to finite numbers.
  "inputTokens",
  "outputTokens",
  "cacheReadTokens",
  "cacheWriteTokens",
  "preTokens",
  "postTokens",
]);

function isAuditCountField(key: string, value: unknown): boolean {
  return (
    AUDIT_COUNT_PAYLOAD_KEYS.has(key) &&
    typeof value === "number" &&
    Number.isFinite(value)
  );
}
const COMMAND_PAYLOAD_KEY_RE =
  /(^command$|^cmd$|command[-_]?line|resolved[-_]?command|PAPERCLIP_RESOLVED_COMMAND)/i;
const COMMAND_ARGS_PAYLOAD_KEY_RE = /^(commandArgs|command_?args|argv)$/i;
// Public protocol discriminators are retained verbatim. A dotted identifier
// alone is not a credential; JWT detection requires an encoded JSON header.
const PAPERCLIP_SCHEMA_FIELDS = new Set(["schema", "runtimeSchema"]);
export const PAPERCLIP_PUBLIC_SCHEMA_IDS = new Set([
  "paperclip.artifact.generated.v1",
  "paperclip.artifact.viewed.v1",
  "paperclip.auth.credentials.updated.v1",
  "paperclip.capability-discovery.v1",
  "paperclip.capability.authorization-record.v1",
  "paperclip.capability.control-plane.v1",
  "paperclip.capability.devtools.v1",
  "paperclip.capability.eval-parity-report.v1",
  "paperclip.capability.exposure.v1",
  "paperclip.capability.issue-thread-view.v1",
  "paperclip.capability.live-session-checkpoint.v1",
  "paperclip.capability.live-session.v1",
  "paperclip.capability.live-smoke.v1",
  "paperclip.capability.mock-export.v1",
  "paperclip.capability.mock-state.v1",
  "paperclip.capability.model-tool-result.v1",
  "paperclip.capability.run-artifact.v1",
  "paperclip.capability.run-context.v1",
  "paperclip.capability.scenario-index.v1",
  "paperclip.capability.scenario-parity.v1",
  "paperclip.capability.semantic-tool-runtime.v1",
  "paperclip.capability.state-diff.v1",
  "paperclip.capability.tool-result.v1",
  "paperclip.capability.turn-stream.v1",
  "paperclip.capability.visible-tools.v1",
  "paperclip.completion-contract.v1",
  "paperclip.context.compacted.v1",
  "paperclip.delegation.v1",
  "paperclip.fake_harness.script.v1",
  "paperclip.hook.v1",
  "paperclip.interaction_request.v1",
  "paperclip.local-provider-boundary-golden.v1",
  "paperclip.memory.citation.v1",
  "paperclip.model.provider_message.v1",
  "paperclip.model.route_changed.v1",
  "paperclip.model.verification.v1",
  "paperclip.native-cancellation.v1",
  "paperclip.native-execution-input.v1",
  "paperclip.native-execution-input.v2",
  "paperclip.native-execution-input.v3",
  "paperclip.native-execution-input.v4",
  "paperclip.native-execution-input.v5",
  "paperclip.native-execution-input.v7",
  "paperclip.native-execution-input.v8",
  "paperclip.native-execution-input.v9",
  "paperclip.native-execution-input.v10",
  "paperclip.native-finalization.v1",
  "paperclip.native-finalization.v2",
  "paperclip.native-harness-backup-stamp.v1",
  "paperclip.native-harness-backup-stamp.v2",
  "paperclip.native-harness-backup.v1",
  "paperclip.native-model-envelope.v1",
  "paperclip.native-model-envelope.v2",
  "paperclip.native-model-envelope.v3",
  "paperclip.native-session-scope.v2",
  "paperclip.native-session-supervisor.v1",
  "paperclip.plan.updated.v1",
  "paperclip.provider.native.v1",
  "paperclip.provider.notice.v1",
  "paperclip.provider_trace_frame.v1",
  "paperclip.provider_trace_interpretation.v1",
  "paperclip.provider_trace_metadata.v1",
  "paperclip.prp.capabilities.v1",
  "paperclip.prp.command.v1",
  "paperclip.prp.contract_manifest.v1",
  "paperclip.prp.event.v1",
  "paperclip.prp.event.v2",
  "paperclip.prp.fixture.v1",
  "paperclip.prp.identity.v1",
  "paperclip.prp.semantic_tool.v1",
  "paperclip.prp.semantic_tool.v2",
  "paperclip.prp.semantic_tools.v1",
  "paperclip.prp.session-snapshot.v1",
  "paperclip.prp.stop_reason.v1",
  "paperclip.prp.terminal.v1",
  "paperclip.question_adapter_fixture.v1",
  "paperclip.question_response.v1",
  "paperclip.question_response_delivery.v1",
  "paperclip.question_set.v1",
  "paperclip.research.v1",
  "paperclip.review.mode_changed.v1",
  "paperclip.run-performance-span.v1",
  "paperclip.run-result.v1",
  "paperclip.run_presentation_decision.v1",
  "paperclip.run_result.v1",
  "paperclip.runner.acpx-identity.v1",
  "paperclip.runner.acpx-identity.v2",
  "paperclip.runner.authorized-tools.v1",
  "paperclip.runner.codex.metadata.v1",
  "paperclip.runner.codex.trace.v1",
  "paperclip.runner.compatibility.v1",
  "paperclip.runner.conformance.fixture.v1",
  "paperclip.runner.conformance.output.v1",
  "paperclip.runner.durable.control-plane-state.v1",
  "paperclip.runner.durable.control-plane-state.v2",
  "paperclip.runner.durable.diagnostics.v1",
  "paperclip.runner.durable.state.v1",
  "paperclip.runner.durable.trace.v1",
  "paperclip.runner.eval-bundle-evidence.v1",
  "paperclip.runner.eval-bundle.v1",
  "paperclip.runner.eval-scorecard.v1",
  "paperclip.runner.eval-scorecard.v2",
  "paperclip.runner.eval-slice-report.v1",
  "paperclip.runner.live-console.conformance.v1",
  "paperclip.runner.live-eval-candidate.v1",
  "paperclip.runner.live-eval-schedule.v1",
  "paperclip.runner.local-acpx-authority.v1",
  "paperclip.runner.local-runner.metadata.v1",
  "paperclip.runner.local-runner.summary.v1",
  "paperclip.runner.local-runner.trace.v1",
  "paperclip.runner.profile.v1",
  "paperclip.runner.retained_cleanup_failure.v1",
  "paperclip.runner.sanitized-provider-fixture.v1",
  "paperclip.runner.secure-frame.v1",
  "paperclip.runner.standalone.standalone-demo.v1",
  "paperclip.runner.stream.v1",
  "paperclip.runner.stress-eval-traceability.v1",
  "paperclip.runner.workflow-eval-case.v1",
  "paperclip.runner.workflow-eval-report.v1",
  "paperclip.runner.workflow-observation.v1",
  "paperclip.runtime-asset-manifest.v1",
  "paperclip.runtime-asset.v1",
  "paperclip.runtime_request.v1",
  "paperclip.runtime_request.v2",
  "paperclip.safety.review.v1",
  "paperclip.semantic-action.v1",
  "paperclip.semantic-authorization-record.v1",
  "paperclip.semantic-binding.v1",
  "paperclip.semantic-conformance-report.v1",
  "paperclip.semantic-denial.v1",
  "paperclip.semantic-discovery.v1",
  "paperclip.semantic-interaction-result.v1",
  "paperclip.semantic-tool.v1",
  "paperclip.semantic_tool_result.v1",
  "paperclip.semantic_tool_result_chunks.v1",
  "paperclip.skillless_task.v1",
  "paperclip.status-authority-conformance.v1",
  "paperclip.stop_reason.v1",
  "paperclip.tagged_graph.v1",
  "paperclip.task_envelope.v1",
  "paperclip.terminal.input_sent.v1",
  "paperclip.tool.execution.v1",
  "paperclip.wait.v1",
  "paperclip.workspace.diff.v1",
  "paperclip.workspace.file_reference.v1",
  "paperclip.workspace_create_target.v1",
  "paperclip.workspace_entry.v1",
  "paperclip.workspace_relative_display.v2",
]);
// Keep this closed catalog aligned with PRP v1's event.schema.json. These
// values are public protocol discriminators, but their dotted shape overlaps
// the deliberately broad JWT heuristic. They are exempt only in the
// discriminator field of a PRP v1 event envelope; the same string anywhere
// else remains subject to redaction.
export const PRP_V1_EVENT_TYPES = new Set([
  "runner.connected",
  "runner.reconnected",
  "runner.reconciled",
  "runner.disconnected",
  "runner.draining",
  "runner.backpressure",
  "runner.suspending",
  "runner.suspended",
  "runner.stopped",
  "runner.diagnostic",
  "runtime.phase.changed",
  "sandbox.metric",
  "workspace.ready",
  "workspace.change.updated",
  "workspace.diff.recorded",
  "workspace.file.referenced",
  "auth.credentials.updated",
  "runtime.activity.recorded",
  "harness.starting",
  "harness.ready",
  "harness.exited",
  "harness.diagnostic",
  "plan.updated",
  "plan.proposed",
  "tool.execution.started",
  "tool.execution.progressed",
  "tool.execution.completed",
  "research.started",
  "research.progressed",
  "research.completed",
  "delegation.started",
  "delegation.updated",
  "delegation.completed",
  "model.route.changed",
  "model.verification.updated",
  "context.compacted",
  "artifact.viewed",
  "artifact.generated",
  "review.mode.changed",
  "hook.started",
  "hook.completed",
  "memory.citation.referenced",
  "safety.review.started",
  "safety.review.completed",
  "terminal.input.sent",
  "wait.started",
  "wait.completed",
  "provider.notice.recorded",
  "session.starting",
  "session.started",
  "session.resuming",
  "session.resumed",
  "session.reconciled",
  "session.updated",
  "session.closed",
  "session.failed",
  "turn.submitted",
  "turn.accepted",
  "turn.started",
  "turn.completed",
  "turn.failed",
  "turn.interrupted",
  "turn.cancelled",
  "item.started",
  "item.delta",
  "item.completed",
  "item.failed",
  "usage.reported",
  "semantic_tool.input",
  "semantic_tool.result",
  "semantic_tool.reconciled",
  "mcp_app.discovered",
  "mcp_app.resource.resolved",
  "mcp_app.initializing",
  "mcp_app.ready",
  "mcp_app.tool_input",
  "mcp_app.tool_result",
  "mcp_app.action.requested",
  "mcp_app.action.resolved",
  "mcp_app.host_context.changed",
  "mcp_app.failed",
  "mcp_app.teardown",
  "runtime_request.created",
  "runtime_request.resolved",
  "runtime_request.expired",
  "runtime_request.cancelled",
  "interaction.request.proposed",
  "interaction.request.materialized",
  "interaction.request.rejected",
  "interaction.response.progressed",
  "interaction.response.resolved",
  "interaction.response.delivered",
  "run.attached",
  "run.detached",
  "run.result.proposed",
  "run.result.accepted",
  "run.result.rejected",
  "attention.request.proposed",
  "attention.request.routed",
  "attention.request.resolved",
  "attention.request.expired",
  "attention.request.superseded",
  "work.assessment.recorded",
  "issue.status.decision.recorded",
  "issue.status.decision.applied",
  "issue.status.decision.rejected",
  "issue.status.decision.superseded",
  "run.terminal",
]);
// PRP v2 currently adds the session capability/goal notifications below. Keep
// this set separate so the v1 parity test remains meaningful; common v1 event
// types are accepted for v2 envelopes as well. Unknown dotted values still go
// through the normal secret redaction path.
export const PRP_V2_EVENT_TYPES = new Set([
  "session.capabilities.updated",
  "session.goal.snapshot",
  "session.goal.updated",
  "session.goal.cleared",
]);
const NATIVE_RUN_SPAN_SCHEMA = "paperclip.run-performance-span.v1";
const NATIVE_RUN_SPAN_FIELDS = ["span", "parentSpan"] as const;
const NATIVE_RUN_SPAN_NAMES = new Set([
  "agent.turn",
  "environment.acquire",
  "environment.startup",
  "environment.workspace.realize",
  "native.coordinator.claim",
  "native.result.finalize",
  "native.session.execute",
  "provider.session.continuity_break",
  "provider.session.load",
  "provider.session.resume",
  "provider.time_to_first_agent_event",
  "provider.turn.queue",
  "question_response.to_run_created",
  "harness_state.inspect",
  "harness_state.path_check",
  "harness_state.launch_material",
  "provider_pack.select",
  "provider_pack.discover",
  "provider_pack.verify",
  "provider_pack.verify_preinstalled",
  "provider_pack.verify_uploaded",
  "provider_pack.link_preinstalled",
  "provider_pack.clear_stale",
  "provider_pack.upload",
  "runner.artifact.discover",
  "runner.artifact.match_controller",
  "runner.artifact.prepare",
  "runner.artifact.stage", "runner.attach.send", "runner.attach.runner_reply", "runner.attach.checkpoint_flush", "runner.attach.result", "runner.attach.observe", "runner.attach.runner_save", "runner.attach.runner_ack_save", "runner.attach.runner_restore", "runner.attach.runner_attach", "runner.attach.runner_open", "runner.turn_start.send", "runner.turn_start.runner_reply", "runner.turn_start.checkpoint_flush", "runner.turn_start.result", "runner.turn_start.observe", "runner.turn_start.runner_restore", "runner.turn_start.runner_prepare", "runner.turn_start.runner_save", "runner.turn_start.runner_provider", "runner.turn_start.runner_commit",
  "runner.environment.prepare",
  "runner.environment.project_auth",
  "runner.prp.authenticate",
  "runner.process.launch",
  "runner.prp.route.register",
  "runner.runtime.stage",
  "runner.session.bootstrap",
  "runner.session.resume",
  "runner.session.startup",
  "runner.transport.attach",
  "runner.transport.command_ack",
  "runner.transport.connect",
  "runner.transport.registration",
  "runner.transport.selected",
  "runner.turn.submit",
  "task.prepare",
  "task.run",
  "task.provider_session",
  "task.run.measured",
  "task.provider_session.measured",
  "task.settle",
]);
const CLI_SECRET_FLAG_RE = new RegExp(
  String.raw`^-{1,2}${SECRET_FIELD_NAME_PATTERN}$`,
  "i",
);
const JSON_SECRET_FIELD_TEXT_RE = new RegExp(
  String.raw`((?:"|')?${SECRET_FIELD_NAME_START}${SECRET_FIELD_NAME_PATTERN}(?:"|')?\s*:\s*(?:"|'))[^"'` +
    "`" +
    String.raw`\r\n]+((?:"|'))`,
  "gi",
);
const ESCAPED_JSON_SECRET_FIELD_TEXT_RE = new RegExp(
  String.raw`((?:\\")?${SECRET_FIELD_NAME_START}${SECRET_FIELD_NAME_PATTERN}(?:\\")?\s*:\s*(?:\\"))[^\\\r\n]+((?:\\"))`,
  "gi",
);
// The one shared list (adapter-utils), so this masker and the command masker look for the same hints.
const SECRET_TEXT_HINTS = COMMAND_SECRET_HINTS;
export const REDACTED_EVENT_VALUE = "***REDACTED***";

function maybeContainsSecretText(input: string) {
  const lower = input.toLowerCase();
  return (
    SECRET_TEXT_HINTS.some((hint) => lower.includes(hint)) ||
    input.includes(".")
  );
}

function inlineWhitespaceEnd(input: string, start: number): number {
  let index = start;
  while (
    index < input.length &&
    (input[index] === " " || input[index] === "\t")
  ) {
    index += 1;
  }
  return index;
}

function quotedValueBoundary(
  input: string,
  index: number,
): "hard" | "line" | "provisional" | "unsafe" {
  const boundary = input[index];
  if (boundary === undefined || /[,;&)}\]]/.test(boundary)) return "hard";
  if (boundary === "\r" || boundary === "\n") return "line";
  if (/\s/.test(boundary)) return "provisional";
  return "unsafe";
}

function isTrustedQuotedValueBoundary(input: string, index: number) {
  const boundary = quotedValueBoundary(input, index);
  return boundary === "hard" || boundary === "provisional";
}

const LINE_BREAK_RE = /[\r\n]/g;
// One scan that stops at the first line break (CR or LF), so finding each line's end costs only that line.
function lineEndFrom(input: string, from: number): number {
  LINE_BREAK_RE.lastIndex = from;
  return LINE_BREAK_RE.exec(input)?.index ?? input.length;
}

function startsIndependentCredentialLine(input: string, index: number) {
  if (input[index] !== "\r" && input[index] !== "\n") return false;
  let lineStart = index + 1;
  if (input[index] === "\r" && input[lineStart] === "\n") lineStart += 1;
  const lineEnd = lineEndFrom(input, lineStart);
  const words = input
    .slice(lineStart, lineEnd)
    .trimStart()
    .toLowerCase()
    .split(/[ \t]+/);
  return (
    (words[0] === "bearer" && words.length >= 2) ||
    (words[0] === "request" &&
      words[1] === "failed" &&
      words[2] === "with" &&
      words[3] === "bearer" &&
      words.length >= 5)
  );
}

function rawQuotedValueEnd(
  input: string,
  start: number,
  quote: '"' | "'",
): number {
  const end = input.length;
  let provisionalEnd: number | null = null;
  let unsafeAfterProvisional = false;
  for (let index = start + 1; index < end; index += 1) {
    if (input[index] === "\\") {
      index += 1;
      continue;
    }
    if (input[index] === quote) {
      const candidateEnd = index + 1;
      const boundary = quotedValueBoundary(input, candidateEnd);
      if (boundary === "hard") return candidateEnd;
      if (boundary === "provisional") {
        provisionalEnd = candidateEnd;
        unsafeAfterProvisional = false;
      } else if (
        boundary === "line" &&
        startsIndependentCredentialLine(input, candidateEnd)
      ) {
        return candidateEnd;
      } else {
        if (boundary === "line") provisionalEnd = null;
        unsafeAfterProvisional = true;
      }
    }
  }
  // Whitespace normally separates safe trailing context, so retain a final
  // provisional delimiter when no later quote contradicts it. Literal newlines
  // can occur inside provider-controlled credentials, so an unterminated
  // malformed value fails closed through the complete bounded diagnostic.
  return provisionalEnd !== null && !unsafeAfterProvisional
    ? provisionalEnd
    : end;
}

function escapedQuotedValueEnd(
  input: string,
  start: number,
  quote: '"' | "'",
): number {
  const end = input.length;
  let provisionalEnd: number | null = null;
  let unsafeAfterProvisional = false;
  for (let index = start + 2; index < end; index += 1) {
    if (input[index] !== "\\") continue;
    let afterSlashes = index + 1;
    while (afterSlashes < end && input[afterSlashes] === "\\") {
      afterSlashes += 1;
    }
    if (input[afterSlashes] !== quote) {
      index = afterSlashes - 1;
      continue;
    }
    // A serialized outer quote has one slash. Three or more slashes encode a
    // quote nested inside that value, so keep scanning for the outer delimiter.
    if (afterSlashes - index === 1) {
      const candidateEnd = afterSlashes + 1;
      const boundary = quotedValueBoundary(input, candidateEnd);
      if (boundary === "hard") return candidateEnd;
      if (boundary === "provisional") {
        provisionalEnd = candidateEnd;
        unsafeAfterProvisional = false;
      } else if (
        boundary === "line" &&
        startsIndependentCredentialLine(input, candidateEnd)
      ) {
        return candidateEnd;
      } else {
        if (boundary === "line") provisionalEnd = null;
        unsafeAfterProvisional = true;
      }
    }
    index = afterSlashes;
  }
  return provisionalEnd !== null && !unsafeAfterProvisional
    ? provisionalEnd
    : end;
}

function escapedQuoteAt(input: string, index: number): '"' | "'" | null {
  if (input[index] !== "\\") return null;
  const quote = input[index + 1];
  return quote === '"' || quote === "'" ? quote : null;
}

function credentialEndAfterQuotedDelimiter(input: string, quotedEnd: number) {
  if (isTrustedQuotedValueBoundary(input, quotedEnd)) return quotedEnd;
  if (startsIndependentCredentialLine(input, quotedEnd)) return quotedEnd;

  // A closing delimiter followed immediately by more token bytes is not a
  // trustworthy credential boundary (for example `"abc"defg`). Once a
  // provider diagnostic is malformed this way, whitespace is not a safe
  // boundary either (`"a"b c"`). Fail closed through the rest of the
  // diagnostic so no later credential fragment survives.
  return input.length;
}

interface AuthorizationCredentialRange {
  start: number;
  end: number;
  replacement: string;
}

function authorizationCredentialRange(
  input: string,
  wordEnd: number,
): AuthorizationCredentialRange | null {
  let valueStart = wordEnd;

  // JSON and serialized JSON close the quoted key before the colon. Treat a
  // quote as part of the key only when a colon follows it; otherwise it is the
  // opening delimiter of a header value such as Authorization "Bearer ...".
  const rawKeyQuote = input[valueStart];
  const escapedKeyQuote = escapedQuoteAt(input, valueStart);
  const keyQuoteWidth =
    rawKeyQuote === '"' || rawKeyQuote === "'" ? 1 : escapedKeyQuote ? 2 : 0;
  if (keyQuoteWidth > 0) {
    const possibleColon = inlineWhitespaceEnd(
      input,
      valueStart + keyQuoteWidth,
    );
    if (input[possibleColon] === ":") valueStart = possibleColon;
  }

  valueStart = inlineWhitespaceEnd(input, valueStart);
  if (input[valueStart] === ":" || input[valueStart] === "=") {
    valueStart = inlineWhitespaceEnd(input, valueStart + 1);
  }

  const rawValueQuote = input[valueStart];
  if (rawValueQuote === '"' || rawValueQuote === "'") {
    const quotedEnd = rawQuotedValueEnd(input, valueStart, rawValueQuote);
    const content = input.slice(valueStart + 1, quotedEnd - 1).trimStart();
    if (!/^(?:Bearer|Basic)\b/i.test(content)) return null;
    return {
      start: valueStart,
      end: credentialEndAfterQuotedDelimiter(input, quotedEnd),
      replacement: `${rawValueQuote}${REDACTED_EVENT_VALUE}${rawValueQuote}`,
    };
  }

  const escapedValueQuote = escapedQuoteAt(input, valueStart);
  if (escapedValueQuote) {
    const quotedEnd = escapedQuotedValueEnd(
      input,
      valueStart,
      escapedValueQuote,
    );
    const content = input.slice(valueStart + 2, quotedEnd - 2).trimStart();
    if (!/^(?:Bearer|Basic)\b/i.test(content)) return null;
    const delimiter = `\\${escapedValueQuote}`;
    return {
      start: valueStart,
      end: credentialEndAfterQuotedDelimiter(input, quotedEnd),
      replacement: `${delimiter}${REDACTED_EVENT_VALUE}${delimiter}`,
    };
  }

  const scheme = /^(?:Bearer|Basic)\b/i.exec(input.slice(valueStart));
  if (!scheme) return null;
  let credentialStart = inlineWhitespaceEnd(
    input,
    valueStart + scheme[0].length,
  );
  if (credentialStart === valueStart + scheme[0].length) return null;
  if (
    credentialStart >= input.length ||
    /[\r\n]/.test(input[credentialStart])
  ) {
    return null;
  }

  let end: number;
  const rawCredentialQuote = input[credentialStart];
  if (rawCredentialQuote === '"' || rawCredentialQuote === "'") {
    end = credentialEndAfterQuotedDelimiter(
      input,
      rawQuotedValueEnd(input, credentialStart, rawCredentialQuote),
    );
  } else {
    const escapedCredentialQuote = escapedQuoteAt(input, credentialStart);
    if (escapedCredentialQuote) {
      end = credentialEndAfterQuotedDelimiter(
        input,
        escapedQuotedValueEnd(input, credentialStart, escapedCredentialQuote),
      );
    } else {
      end = credentialStart;
      // Embedded quote/backtick bytes do not make an unquoted credential safe;
      // consume them through the next structural or whitespace boundary.
      while (end < input.length && !/[\s,;}\]]/.test(input[end])) end += 1;
    }
  }
  return { start: valueStart, end, replacement: REDACTED_EVENT_VALUE };
}

function redactAuthorizationCredentials(input: string): string {
  // Include compound diagnostic labels such as proxyAuthorization while the
  // value parser still requires a Basic/Bearer scheme before redacting.
  const authorizationWord = /(?<![A-Za-z0-9_-])[A-Za-z0-9_-]*Authorization[A-Za-z0-9_-]*\b/gi;
  const parts: string[] = [];
  let copiedThrough = 0;
  let match: RegExpExecArray | null;

  while ((match = authorizationWord.exec(input)) !== null) {
    const range = authorizationCredentialRange(
      input,
      match.index + match[0].length,
    );
    if (!range || range.start < copiedThrough) continue;
    parts.push(input.slice(copiedThrough, range.start), range.replacement);
    copiedThrough = range.end;
    authorizationWord.lastIndex = range.end;
  }

  if (copiedThrough === 0) return input;
  parts.push(input.slice(copiedThrough));
  return parts.join("");
}

function redactStandaloneBearerCredentials(input: string): string {
  const bearerWord = /\bBearer\b/gi;
  const parts: string[] = [];
  let copiedThrough = 0;
  let match: RegExpExecArray | null;

  while ((match = bearerWord.exec(input)) !== null) {
    const wordEnd = match.index + match[0].length;
    const credentialStart = inlineWhitespaceEnd(input, wordEnd);
    if (
      credentialStart === wordEnd ||
      credentialStart >= input.length ||
      /[\r\n]/.test(input[credentialStart])
    ) {
      continue;
    }

    let end: number;
    let replacement = REDACTED_EVENT_VALUE;
    const rawQuote = input[credentialStart];
    if (rawQuote === '"' || rawQuote === "'") {
      end = credentialEndAfterQuotedDelimiter(
        input,
        rawQuotedValueEnd(input, credentialStart, rawQuote),
      );
      replacement = `${rawQuote}${REDACTED_EVENT_VALUE}${rawQuote}`;
    } else {
      const escapedQuote = escapedQuoteAt(input, credentialStart);
      if (escapedQuote) {
        end = credentialEndAfterQuotedDelimiter(
          input,
          escapedQuotedValueEnd(input, credentialStart, escapedQuote),
        );
        const delimiter = `\\${escapedQuote}`;
        replacement = `${delimiter}${REDACTED_EVENT_VALUE}${delimiter}`;
      } else {
        end = credentialStart;
        while (end < input.length && !/[\s,;}\]]/.test(input[end])) end += 1;
      }
    }

    const candidate = input.slice(credentialStart, end);
    // Preserve known authentication terms after bearer, unless explicitly quoted.
    // Named Authorization fields are already handled independently above.
    if (/^(?:tokens?|authentication|authorization|credentials?|schemes?|flows?)[.,;:!?]?$/i.test(candidate)) continue;
    if (credentialStart < copiedThrough) continue;
    parts.push(input.slice(copiedThrough, credentialStart), replacement);
    copiedThrough = end;
    bearerWord.lastIndex = end;
  }

  if (copiedThrough === 0) return input;
  parts.push(input.slice(copiedThrough));
  return parts.join("");
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value))
    return false;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

function sanitizeValue(value: unknown, options?: RedactionOptions): unknown {
  if (value === null || value === undefined) return value;
  // Adapter diagnostics are provider-controlled text. Secret-bearing header or
  // command fragments can appear under otherwise innocuous keys such as
  // `message`, `reason`, or inside arrays, so apply the text scanner at every
  // string leaf after validated protocol discriminators have had a chance to
  // opt in above in sanitizeRecord.
  if (typeof value === "string") {
    return looksLikeCredentialJwt(value) && !isPublicExecutorToolSelector(value)
      ? REDACTED_EVENT_VALUE
      : redactSensitiveText(value, options);
  }
  if (Array.isArray(value)) return value.map((item) => sanitizeValue(item, options));
  if (isSecretRefBinding(value)) {
    const version = safeSecretVersion(value.version);
    return {
      type: "secret_ref",
      secretId: value.secretId,
      ...(version === undefined ? {} : { version }),
      ...(value.projectionClass === "unclassified" ||
      value.projectionClass === "class_3_static_lease"
        ? { projectionClass: value.projectionClass }
        : {}),
      ...(value.projectionAllowlistKey === null
        ? { projectionAllowlistKey: null }
        : typeof value.projectionAllowlistKey === "string" &&
            PROJECTION_ALLOWLIST_KEY_RE.test(value.projectionAllowlistKey) &&
            redactSensitiveText(value.projectionAllowlistKey) ===
              value.projectionAllowlistKey
          ? { projectionAllowlistKey: value.projectionAllowlistKey }
          : {}),
    };
  }
  if (isUserSecretRefBinding(value)) {
    const version = safeSecretVersion(value.version);
    return {
      type: "user_secret_ref",
      key: value.key,
      ...(version === undefined ? {} : { version }),
      ...(typeof value.required === "boolean"
        ? { required: value.required }
        : {}),
      ...(typeof value.allowMissingOverride === "boolean"
        ? { allowMissingOverride: value.allowMissingOverride }
        : {}),
    };
  }
  if (isPlainBinding(value))
    return { type: "plain", value: sanitizeValue(value.value, options) };
  if (!isPlainObject(value)) return value;
  return sanitizeRecord(value, options);
}

const SECRET_REFERENCE_ID_RE =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const USER_SECRET_KEY_RE = /^[A-Za-z0-9_.-]{1,120}$/;
const PROJECTION_ALLOWLIST_KEY_RE =
  /^[A-Za-z0-9_-]{1,80}\.[A-Za-z0-9_-]{1,80}$/;

function safeSecretVersion(value: unknown): number | "latest" | undefined {
  if (value === "latest") return value;
  return typeof value === "number" && Number.isInteger(value) && value > 0
    ? value
    : undefined;
}

function isSecretRefBinding(value: unknown): value is {
  type: "secret_ref";
  secretId: string;
  version?: unknown;
  projectionClass?: unknown;
  projectionAllowlistKey?: unknown;
} {
  if (!isPlainObject(value)) return false;
  return (
    value.type === "secret_ref" &&
    typeof value.secretId === "string" &&
    SECRET_REFERENCE_ID_RE.test(value.secretId)
  );
}

function isUserSecretRefBinding(value: unknown): value is {
  type: "user_secret_ref";
  key: string;
  version?: unknown;
  required?: unknown;
  allowMissingOverride?: unknown;
} {
  if (!isPlainObject(value)) return false;
  return (
    value.type === "user_secret_ref" &&
    typeof value.key === "string" &&
    USER_SECRET_KEY_RE.test(value.key) &&
    redactSensitiveText(value.key) === value.key
  );
}

function isPlainBinding(
  value: unknown,
): value is { type: "plain"; value: unknown } {
  if (!isPlainObject(value)) return false;
  return value.type === "plain" && "value" in value;
}

function sanitizeCommandArgs(args: unknown[]): unknown[] {
  let redactNext = false;
  return args.map((arg) => {
    if (redactNext) {
      redactNext = false;
      return REDACTED_EVENT_VALUE;
    }
    if (typeof arg !== "string") return sanitizeValue(arg);
    if (CLI_SECRET_FLAG_RE.test(arg.trim())) {
      redactNext = true;
      return arg;
    }
    return redactSensitiveText(arg);
  });
}

function isKnownPrpEventDiscriminator(
  container: Record<string, unknown>,
  key: string,
  value: unknown,
): value is string {
  return (
    key === "eventType" &&
    typeof value === "string" &&
    ((container.schema === "paperclip.prp.event.v1" &&
      container.schemaVersion === 1 &&
      PRP_V1_EVENT_TYPES.has(value)) ||
      (container.schema === "paperclip.prp.event.v2" &&
        container.schemaVersion === 2 &&
        (PRP_V1_EVENT_TYPES.has(value) || PRP_V2_EVENT_TYPES.has(value))))
  );
}

function isPaperclipSchemaDiscriminator(
  key: string,
  value: unknown,
): value is string {
  return (
    PAPERCLIP_SCHEMA_FIELDS.has(key) &&
    typeof value === "string" &&
    PAPERCLIP_PUBLIC_SCHEMA_IDS.has(value)
  );
}

function isCredentialShapedObjectKey(key: string): boolean {
  if (looksLikeCredentialToken(key)) return true;
  if (key.startsWith("access.") && looksLikeCredentialToken(key.slice("access.".length))) return true;
  return false;
}

function createRedactedObjectKeyAllocator(
  base: string,
  existingKeys: ReadonlySet<string>,
): () => string {
  let usedBase = false;
  let nextSuffix = 2;
  return () => {
    if (!usedBase) {
      usedBase = true;
      if (!existingKeys.has(base)) return base;
    }
    while (existingKeys.has(`${base}_${nextSuffix}`)) {
      nextSuffix += 1;
    }
    const allocated = `${base}_${nextSuffix}`;
    nextSuffix += 1;
    return allocated;
  };
}

export function sanitizeRecord(
  record: Record<string, unknown>,
  options?: RedactionOptions,
  preservedKeys?: ReadonlySet<string>,
): Record<string, unknown> {
  const preserveTransferCapabilities = options?.preserveTransferCapabilities === true;
  const preserveNotionUploadGrant =
    preserveTransferCapabilities && options?.preserveNotionUploadGrant === true;
  const preservedNotionGrant = preserveNotionUploadGrant
    ? getPreservedNotionUploadGrant(record)
    : null;
  const preservedSigV4PostKeys = preserveTransferCapabilities
    ? getPreservedSigV4PostKeys(record, containsStandaloneSecretToken)
    : null;
  const entries = Object.entries(record);
  let allocateRedactedKey: (() => string) | null = null;
  const redacted: Record<string, unknown> = {};
  for (const [key, value] of entries) {
    if (
      preserveTransferCapabilities &&
      typeof value === "string" &&
      (preservedKeys?.has(key) || preservedSigV4PostKeys?.has(key))
    ) {
      redacted[key] = value;
      continue;
    }
    if (
      preservedNotionGrant &&
      key === "upload_headers" &&
      value === preservedNotionGrant.headersRecord
    ) {
      redacted[key] = sanitizeRecord(
        preservedNotionGrant.headersRecord,
        options,
        new Set([preservedNotionGrant.authKey]),
      );
      continue;
    }
    if (isCredentialShapedObjectKey(key)) {
      if (!allocateRedactedKey) {
        allocateRedactedKey = createRedactedObjectKeyAllocator(
          REDACTED_EVENT_VALUE,
          new Set(entries.map(([k]) => k)),
        );
      }
      const safeKey = allocateRedactedKey();
      if (isSecretRefBinding(value) || isUserSecretRefBinding(value)) {
        redacted[safeKey] = sanitizeValue(value);
      } else if (isPlainBinding(value)) {
        redacted[safeKey] = { type: "plain", value: REDACTED_EVENT_VALUE };
      } else {
        redacted[safeKey] = REDACTED_EVENT_VALUE;
      }
      continue;
    }
    if (COMMAND_ARGS_PAYLOAD_KEY_RE.test(key) && Array.isArray(value)) {
      redacted[key] = sanitizeCommandArgs(value);
      continue;
    }
    if (COMMAND_PAYLOAD_KEY_RE.test(key) && typeof value === "string") {
      redacted[key] = redactSensitiveText(value);
      continue;
    }
    if (
      (SECRET_PAYLOAD_KEY_RE.test(key) || AUDIT_COUNT_PAYLOAD_KEYS.has(key)) &&
      !AUDIT_REASON_PAYLOAD_KEY_RE.test(key) &&
      !isAuditCountField(key, value)
    ) {
      if (isSecretRefBinding(value)) {
        redacted[key] = sanitizeValue(value);
        continue;
      }
      if (isUserSecretRefBinding(value)) {
        redacted[key] = sanitizeValue(value);
        continue;
      }
      if (isPlainBinding(value)) {
        redacted[key] = { type: "plain", value: REDACTED_EVENT_VALUE };
        continue;
      }
      redacted[key] = REDACTED_EVENT_VALUE;
      continue;
    }
    // Preserve public protocol identities before scanning diagnostic values.
    if (isKnownPrpEventDiscriminator(record, key, value)) {
      redacted[key] = value;
      continue;
    }
    if (isPaperclipSchemaDiscriminator(key, value)) {
      redacted[key] = value;
      continue;
    }
    if (AUDIT_SURFACE_PAYLOAD_KEY_RE.test(key) && typeof value === "string") {
      redacted[key] = redactSensitiveText(value);
      continue;
    }
    if (
      typeof value === "string" &&
      looksLikeCredentialJwt(value) &&
      !isPublicExecutorToolSelector(value) &&
      !isPaperclipSchemaDiscriminator(key, value)
    ) {
      redacted[key] = REDACTED_EVENT_VALUE;
      continue;
    }
    redacted[key] = sanitizeValue(value, options);
  }
  return redacted;
}

/**
 * Text the server writes from a native run's final message or result (a task comment, a handoff entry), masked as
 * run-event text is (sanitizeValue's string rule). Nothing is cut: a longer marker stays whole.
 */
export function redactNativeReplyText(text: string): string {
  return looksLikeCredentialJwt(text) && !isPublicExecutorToolSelector(text) ? REDACTED_EVENT_VALUE : redactSensitiveText(text);
}

/** Marks the place where bounded text left part of its middle out. */
export const BOUNDED_TEXT_OMISSION_MARKER = "\n[content omitted]\n";

/**
 * Masked text bounded to a field's limit: `utf16` counts UTF-16 units (a string's length, as the request validators
 * do), `codePoint` counts code points (as the run-result protocol's JSON schema does). Text past the limit keeps its
 * start and its end and leaves part of its middle out, marked with BOUNDED_TEXT_OMISSION_MARKER, so a closing
 * sentence survives. A cut is never inside a code point or a masked marker, and the bounded text masks to itself, so
 * masking it again (a replay, a second copy) gives the same text within the same limit.
 */
export function boundMaskedText(text: string, maxLength: number, unit: "utf16" | "codePoint" = "utf16"): string {
  const masked = redactNativeReplyText(text);
  const size = (value: string) => unit === "utf16" ? value.length : Array.from(value).length;
  if (size(masked) <= maxLength) return masked;
  const points = Array.from(masked);
  const pointSize = (point: string) => unit === "utf16" ? point.length : 1;
  const budget = maxLength - size(BOUNDED_TEXT_OMISSION_MARKER);
  if (budget <= 0) return "";
  // String offset of a code-point position, and the code-point position of a string offset.
  const offsetOf = (position: number) => points.slice(0, position).join("").length;
  const positionOf = (offset: number) => Array.from(masked.slice(0, offset)).length;
  const tailBudget = Math.floor(budget / 4);
  let headEnd = 0;
  for (let used = 0; headEnd < points.length; headEnd++) {
    used += pointSize(points[headEnd]!);
    if (used > budget - tailBudget) break;
  }
  let tailStart = points.length;
  for (let used = 0; tailStart > headEnd; tailStart--) {
    used += pointSize(points[tailStart - 1]!);
    if (used > tailBudget) break;
  }
  // A masked marker that a cut would split is left out whole: before the head's end, after the tail's start.
  const headOffset = offsetOf(headEnd);
  const headMarker = masked.lastIndexOf(REDACTED_EVENT_VALUE, headOffset - 1);
  if (headMarker !== -1 && headMarker + REDACTED_EVENT_VALUE.length > headOffset) headEnd = positionOf(headMarker);
  const tailOffset = offsetOf(tailStart);
  const tailMarker = masked.lastIndexOf(REDACTED_EVENT_VALUE, tailOffset - 1);
  if (tailMarker !== -1 && tailMarker + REDACTED_EVENT_VALUE.length > tailOffset) {
    tailStart = positionOf(tailMarker + REDACTED_EVENT_VALUE.length);
  }
  // The kept text must mask to itself; a cut can leave text the masker reads differently. Step the cuts outward.
  for (let step = 0; headEnd > 0 || tailStart < points.length; step++) {
    const candidate = `${points.slice(0, headEnd).join("")}${BOUNDED_TEXT_OMISSION_MARKER}${points.slice(tailStart).join("")}`;
    if (redactNativeReplyText(candidate) === candidate) return candidate;
    const move = step < 64 ? 1 : 64;
    headEnd = Math.max(0, headEnd - move);
    tailStart = Math.min(points.length, tailStart + move);
  }
  return BOUNDED_TEXT_OMISSION_MARKER.trim();
}

/** The run-result protocol's limit for the result's own `summary` (result.schema.json); nested summaries have none. */
const NATIVE_RESULT_SUMMARY_MAX_CHARS = 12_000;

/**
 * A copy of a native run's structured result (or its checkpoint) that people or models read, with its text masked as
 * run-event text is (sanitizeValue's string rule). The stored result, events and checkpoint stay as received: their
 * digests and replay comparisons are over those bytes. Only string leaves change; keys, numbers, booleans and every
 * subtree without a masked string are returned as they were, so an ordinary result is the same object. A masked string
 * keeps its whole text; only the result's own `summary` (a run result at the top of the value) that masking takes past
 * the protocol's 12,000-character limit is bounded there, its omitted middle marked (boundMaskedText).
 */
export function redactNativeResultText<T>(value: T): T {
  // A run result: it reports a work disposition beside its own summary.
  if (isPlainObject(value) && typeof value.reportedWorkDisposition === "string" && typeof value.summary === "string") {
    const masked = maskNativeResultValue(value) as Record<string, unknown>;
    const summary = masked.summary as string;
    return (summary !== value.summary && Array.from(summary).length > NATIVE_RESULT_SUMMARY_MAX_CHARS
      ? { ...masked, summary: boundMaskedText(value.summary, NATIVE_RESULT_SUMMARY_MAX_CHARS, "codePoint") }
      : masked) as T;
  }
  return maskNativeResultValue(value);
}

function maskNativeResultValue<T>(value: T): T {
  if (typeof value === "string") return redactNativeReplyText(value) as T;
  if (Array.isArray(value)) {
    const items = value.map((item) => maskNativeResultValue(item));
    return (items.some((item, index) => item !== value[index]) ? items : value) as T;
  }
  if (!isPlainObject(value)) return value;
  const entries = Object.entries(value).map(([key, item]) => [key, item, maskNativeResultValue(item)] as const);
  return (entries.some(([, item, masked]) => item !== masked)
    ? Object.fromEntries(entries.map(([key, , masked]) => [key, masked])) : value) as T;
}

/**
 * The key of a stored native event's held output: the text its streams held back, encrypted, which a restarted control
 * plane restores (paperclip-control-plane-port.ts). Never served.
 */
export const HELD_OUTPUT_KEY = "paperclipHeldOutput";
/**
 * The key of a stored native event's source digest: a keyed hash of the event as the runner sent it, so a restarted
 * control plane can tell a repeated delivery of the event from a changed one. Never served.
 */
export const SOURCE_DIGEST_KEY = "paperclipSourceDigest";
const RECOVERY_KEYS = new Set([HELD_OUTPUT_KEY, SOURCE_DIGEST_KEY]);

/** A value with every held output and source digest removed, at any depth (an event row, or one inside a wrapper). */
export function withoutHeldOutput<T>(value: T): T {
  if (Array.isArray(value)) return value.map(withoutHeldOutput) as T;
  if (!isPlainObject(value)) return value;
  return Object.fromEntries(Object.entries(value).filter(([key]) => !RECOVERY_KEYS.has(key))
    .map(([key, entry]) => [key, withoutHeldOutput(entry)])) as T;
}

export function redactEventPayload(
  payload: Record<string, unknown> | null,
  options?: RedactionOptions,
): Record<string, unknown> | null {
  if (!payload) return null;
  if (!isPlainObject(payload)) return payload;
  payload = withoutHeldOutput(payload);
  const sanitized = sanitizeRecord(payload, options);
  if (payload.schema !== NATIVE_RUN_SPAN_SCHEMA) return sanitized;

  // Native run span identities are controlled diagnostics emitted by
  // createNativeRunTrace, not provider data. Their dotted names overlap the
  // broad JWT-value heuristic, so restore only these two fields on the exact
  // run-performance schema. Hostnames and JWT-shaped values on every other
  // field and schema still fail closed through sanitizeRecord above.
  for (const field of NATIVE_RUN_SPAN_FIELDS) {
    const value = payload[field];
    if (typeof value === "string" && NATIVE_RUN_SPAN_NAMES.has(value)) {
      sanitized[field] = value;
    }
  }
  return sanitized;
}

function redactAgentEnvBinding(value: unknown): unknown {
  if (isSecretRefBinding(value) || isUserSecretRefBinding(value)) {
    return sanitizeValue(value);
  }
  if (typeof value === "string" || isPlainBinding(value)) {
    return { type: "plain", value: REDACTED_EVENT_VALUE };
  }
  if (value === null || value === undefined) return value;
  return REDACTED_EVENT_VALUE;
}

export function redactAgentAdapterConfig(
  adapterConfig: Record<string, unknown>,
): Record<string, unknown> {
  if (!isPlainObject(adapterConfig)) return adapterConfig;
  if (!isPlainObject(adapterConfig.env)) return redactEventPayload(adapterConfig) ?? {};

  // Redact `env` here and sanitize the remaining keys separately, so bindings
  // are never processed twice. `redactAgentEnvBinding` is authoritative for
  // `env`; keeping it out of `sanitizeRecord` means a future change there
  // cannot alter entries this function has already redacted.
  const { env, ...rest } = adapterConfig;
  const envEntries = Object.entries(env);
  let allocateRedactedKey: (() => string) | null = null;
  const redactedEnv: Record<string, unknown> = {};
  for (const [key, value] of envEntries) {
    let safeKey = key;
    if (isCredentialShapedObjectKey(key)) {
      if (!allocateRedactedKey) {
        allocateRedactedKey = createRedactedObjectKeyAllocator(
          REDACTED_EVENT_VALUE,
          new Set(envEntries.map(([k]) => k)),
        );
      }
      safeKey = allocateRedactedKey();
    }
    redactedEnv[safeKey] = redactAgentEnvBinding(value);
  }

  return { ...(redactEventPayload(rest) ?? {}), env: redactedEnv };
}

// Linear time: each pattern can start only where its first class does not continue a run (a lookbehind, or a quote),
// so a long run is entered once, and the name pattern's unbounded prefix class then backtracks only within that run.
// Credential shapes the rules above leave in clear: a secret-named assignment, the value after any other
// Authorization scheme, a URL password, a token-like line that continues a masked Authorization value, the value
// after a secret flag in a JSON argv, and a secret field's nested {"value": ...}.
// A bare value ends before a backslash run that ends in a quote, and at an escaped line break or tab of the layer it
// is in (decided by serializedDepthAt and encodedBreakAt), so it never takes the next line of a serialized command,
// and matching resumes there; a literal backslash and n one layer down stays in the value.
// No value spans a real line break: a quoted value closes on its line, or (a quote that does not close, with no other
// quote after it on the line and no JSON structure right after it: the first line of a multi-line shell value) is
// masked to the line end, so one line's value never takes the next record. The value opens with an escaped quote first (serialized JSON text: \"...\" at any depth). That opener is indivisible:
// its value is found by escapedValueEnd, never retried as bare text. Then a quoted value, then a bare one; a bare value
// never ends on the backslash of an escaped quote, so a serialized record keeps both delimiters and stays parseable.
// A name starts after a non-word character, or right after an escaped line break or tab (\n, \r, \t in serialized
// text: the next line of a multi-line command).
/** An upper-case environment name holding a secret word: its `NAME=value` assignment is masked. */
export const ENV_SECRET_NAME_SOURCE = String.raw`[A-Z0-9_]{0,64}(?:SECRET|TOKEN|PASSWORD|PASSWD|PASSPHRASE|API_?KEY|ACCESS_?KEY|PRIVATE_?KEY|CREDENTIALS?)[A-Z0-9_]{0,64}`;
const ENV_SECRET_ASSIGNMENT_RE = new RegExp(
  String.raw`(?:(?<![A-Za-z0-9_])|(?<=\\[nrt]))(${ENV_SECRET_NAME_SOURCE}[ \t]*=[ \t]*)(?:(\\+)(["'])|("[^"\r\n]*"|'[^'\r\n]*'|"[^"'\s{}[\],:][^"'\r\n]*(?=[\r\n]|$)|'[^"'\s{}[\],:][^"'\r\n]*(?=[\r\n]|$)|(?:[^\s"'` + "`" + String.raw`;&|)\\]|\\+(?![\\"']))+))`,
  "g",
);
// A value longer than this is masked whole without being classified as a public setting.
const SECRET_ASSIGNMENT_CLASSIFY_MAX = 4096;


// How many layers of serialized text escape a quote: each layer turns k backslashes before it into 2k + 1, so the
// odd run is halved until it is even. A quote with an even run (0 layers) ends a string of the outermost layer.
function escapeLayers(backslashes: number): number {
  let run = backslashes;
  let layers = 0;
  while (run % 2 === 1) {
    run = (run - 1) / 2;
    layers += 1;
  }
  return layers;
}

const QUOTE_CHAR_RE = /["']/g;
type EscapedValueEnd =
  | { kind: "close"; start: number; end: number } // the closing escaped quote
  | { kind: "boundary"; at: number } // the enclosing string ends first: a complete record, not this value's end
  | { kind: "truncated"; at: number }; // neither before the line end: a truncated record

// Where a value opened by an escaped quote `layers` deep ends, decoding each quote's layers on the line: the first
// quote of the opener's kind exactly that deep closes it (backslashes beyond its own delimiter are the value's data);
// a double quote fewer layers deep ends the enclosing string first.
function escapedValueEnd(input: string, from: number, lineEnd: number, layers: number, quote: string): EscapedValueEnd {
  const delimiterBackslashes = 2 ** layers - 1;
  QUOTE_CHAR_RE.lastIndex = from;
  for (let found = QUOTE_CHAR_RE.exec(input); found !== null && found.index < lineEnd; found = QUOTE_CHAR_RE.exec(input)) {
    const q = found.index;
    let start = q;
    while (start > from && input[start - 1] === "\\") start -= 1;
    const quoteLayers = escapeLayers(q - start);
    if (input[q] === '"' && quoteLayers < layers) return { kind: "boundary", at: start };
    if (input[q] === quote && quoteLayers === layers) {
      return { kind: "close", start: q - delimiterBackslashes, end: q + 1 };
    }
  }
  return { kind: "truncated", at: lineEnd };
}

// The serialized strings open at increasing positions of one text: a quote escaped through L layers closes the
// strings opened deeper (L below the depth) or opens one (L equal to it); a deeper quote is data. A real line break
// ends a record. Each quote and line break is read once, and the next one's position is kept between calls.
function serializedDepthAt(input: string): (index: number) => number {
  const marks = /["\r\n]/g;
  let next = -2; // the next unread mark: -2 not yet searched, -1 none left
  let depth = 0;
  return (index: number) => {
    for (;;) {
      if (next === -2) next = marks.exec(input)?.index ?? -1;
      if (next === -1 || next >= index) return depth;
      if (input[next] !== '"') {
        depth = 0;
      } else {
        let start = next;
        while (start > 0 && input[start - 1] === "\\") start -= 1;
        const layers = escapeLayers(next - start);
        if (layers < depth) depth = layers;
        else if (layers === depth) depth = layers + 1;
      }
      next = -2;
    }
  };
}

// Where a bare value inside a string `depth` layers deep reaches an escaped line break or tab of that layer: a
// backslash run before n, r or t whose length is an odd multiple of 2^(depth - 1). -1 if none (or outside a string).
function encodedBreakAt(value: string, depth: number): number {
  if (depth < 1) return -1;
  const unit = 2 ** (depth - 1);
  for (const run of value.matchAll(/\\+(?=[nrt])/g)) {
    const length = run[0].length;
    if (length % unit === 0 && (length / unit) % 2 === 1) return run.index;
  }
  return -1;
}

// Linear time: matching resumes after each consumed value; the line end is found once per line, and a search that
// found no close is reused (per depth and quote) by a later opener before the same end.
function redactSecretAssignments(input: string): string {
  const re = new RegExp(ENV_SECRET_ASSIGNMENT_RE.source, ENV_SECRET_ASSIGNMENT_RE.flags);
  const publicValue = (name: string, value: string) =>
    value.length === 0 || value.startsWith("$") || /^[0-9]+$/.test(value)
    || isOrdinaryDiagnosticEnvSetting(name.replace(/[ \t]*=[ \t]*$/, ""), value);
  let out = "";
  let copied = 0;
  let lineEnd = -1;
  const noClose = new Map<string, { from: number; result: EscapedValueEnd }>();
  const depthAt = serializedDepthAt(input);
  for (let match = re.exec(input); match !== null; match = re.exec(input)) {
    const [whole, name, slashes, quote, plain] = match as unknown as [string, string, string?, string?, string?];
    let replacement = whole;
    let end = match.index + whole.length;
    const depth = depthAt(match.index);
    if (slashes !== undefined && quote !== undefined) {
      const layers = escapeLayers(slashes.length);
      // An even run is no opener (the quote ends a string of the outermost layer), nor is a double quote shallower than
      // the string the assignment is in (it ends that string): the text is left as it is.
      if (layers > 0 && !(quote === '"' && layers < depth)) {
        if (end > lineEnd) lineEnd = lineEndFrom(input, end);
        const key = `${layers}${quote}`;
        const cached = noClose.get(key);
        const result = cached && cached.result.kind !== "close" && cached.from <= end && end < cached.result.at
          ? cached.result
          : escapedValueEnd(input, end, lineEnd, layers, quote);
        if (result.kind !== "close") noClose.set(key, { from: end, result });
        if (result.kind === "close") {
          const value = input.slice(end, result.start);
          const keep = value === REDACTED_EVENT_VALUE
            || (value.length <= SECRET_ASSIGNMENT_CLASSIFY_MAX && publicValue(name, value));
          replacement = `${whole}${keep ? value : REDACTED_EVENT_VALUE}${input.slice(result.start, result.end)}`;
          end = result.end;
        } else if (result.kind === "truncated") {
          // A value running to the end of a truncated record is masked to the line end, never left in clear.
          const value = input.slice(end, result.at);
          const keep = value === REDACTED_EVENT_VALUE
            || (value.length <= SECRET_ASSIGNMENT_CLASSIFY_MAX && publicValue(name, value));
          replacement = `${whole}${keep ? value : REDACTED_EVENT_VALUE}`;
          end = result.at;
        }
        // A boundary: the record closes before this value does, so the text is left as it is.
        re.lastIndex = end;
      }
    } else if (plain?.startsWith('"') && depth > 0) {
      // A plain double quote inside a serialized string ends that string: no value, and the text is left as it is.
      end = match.index + name.length;
      re.lastIndex = end;
      replacement = name;
    } else {
      let value = plain ?? "";
      const cut = /^["']/.test(value) ? -1 : encodedBreakAt(value, depth);
      if (cut !== -1) {
        value = value.slice(0, cut);
        end = match.index + name.length + cut;
        re.lastIndex = end;
      }
      const quoteChar = /^["']/.test(value) ? value[0] : "";
      const closed = quoteChar !== "" && value.length >= 2 && value.endsWith(quoteChar);
      const bare = quoteChar === "" ? value : value.slice(1, closed ? -1 : undefined);
      // Only a value that is exactly a marker was masked already; one that merely contains a marker is masked whole.
      replacement = value === REDACTED_EVENT_VALUE || bare === REDACTED_EVENT_VALUE || publicValue(name, bare)
        ? `${name}${value}` : `${name}${quoteChar}${REDACTED_EVENT_VALUE}${closed ? quoteChar : ""}`;
    }
    out += input.slice(copied, match.index) + replacement;
    copied = end;
  }
  return copied === 0 ? input : out + input.slice(copied);
}
const AUTHORIZATION_OTHER_SCHEME_RE =
  /((?<![A-Za-z0-9_-])[A-Za-z0-9_-]{0,64}authorization[A-Za-z0-9_-]{0,64}["']?[ \t]*[:=][ \t]*["']?[A-Za-z][A-Za-z0-9_-]{0,32}[ \t]+)([^\s"'`,;]{6,})/gi;
// A scheme starts only where no scheme character precedes it, and every part is bounded, so a long run of scheme
// characters is scanned once (linear time).
const URL_PASSWORD_RE = /((?<![a-z0-9+.-])[a-z][a-z0-9+.-]{0,31}:\/\/[^\s/@:'"]{1,256}:)([^\s@/'"]{1,512})(@)/gi;
const AUTHORIZATION_CONTINUATION_RE = new RegExp(
  String.raw`((?<![A-Za-z0-9_-])[A-Za-z0-9_-]{0,64}authorization[A-Za-z0-9_-]{0,64}["']?[ \t]*[:=][ \t]*["']?\*\*\*REDACTED\*\*\*)(\r?\n[ \t]*)([^\s"'` + "`" + String.raw`,;]{8,})(?=["']?[ \t]*(?:\r?\n|$))`,
  "gi",
);
// Only a value-taking flag, read as a whole option (no prefix backtracking): a negation (--no-password, --no_auth) takes
// no value, and an item that is itself an option is never one.
const JSON_ARGV_SECRET_FLAG_RE = new RegExp(
  String.raw`("--?(?!-|no[-_])${SECRET_FIELD_NAME_PATTERN}"\s*,\s*")((?!-)(?:[^"\\\r\n]|\\.)+)(")`,
  "gi",
);
const NESTED_SECRET_VALUE_RE = new RegExp(
  String.raw`((?:"|')${SECRET_FIELD_NAME_PATTERN}(?:"|')\s*:\s*\{\s*(?:"|')(?:value|secret|token|key|password|plain)(?:"|')\s*:\s*(?:"|'))([^"'\r\n]+)((?:"|'))`,
  "gi",
);

// An HTTP field line: a field-name token (RFC 9110), then a colon.
const HTTP_FIELD_LINE_RE = /^([!#$%&'*+.^_`|~0-9A-Za-z-]+):/;
const SECRET_HEADER_NAME_RE = new RegExp(String.raw`^${SECRET_FIELD_NAME_PATTERN}$`, "i");

const AUTH_SCHEME_RE =
  /^(?:basic|bearer|digest|token|negotiate|ntlm|hoba|mutual|vapid|scram-sha-\d+|aws4-hmac-sha256|api-?key|key|ssws|oauth|mac|hawk|signature|genie-?key|splunk|sso-key|sharedkey|dsn)$/i;

function characterClasses(text: string): number {
  return [/[a-z]/, /[A-Z]/, /[0-9]/, /[-_.+/=~]/].filter((re) => re.test(text)).length;
}

function redactCredentialShapes(input: string): string {
  const masked = (value: string) => value.includes(REDACTED_EVENT_VALUE);
  const plainWord = (value: string) => /^[A-Za-z]+[.!?,:;]?$/.test(value); // "denied", "Finished."
  return redactSecretAssignments(input)
    // After a real scheme any value is masked; after any other word, only a credential-shaped one ("access denied" stays).
    .replace(AUTHORIZATION_OTHER_SCHEME_RE, (whole, head: string, value: string) =>
      masked(value) || (!AUTH_SCHEME_RE.test(/([A-Za-z][A-Za-z0-9_-]*)[ \t]+$/.exec(head)?.[1] ?? "") && plainWord(value))
        ? whole : `${head}${REDACTED_EVENT_VALUE}`)
    .replace(URL_PASSWORD_RE, (whole, head: string, password: string, at: string) =>
      masked(password) ? whole : `${head}${REDACTED_EVENT_VALUE}${at}`)
    // A continuation is a token-shaped line, never a plain word or prose ("Finished."). The next HTTP header
    // ("Content-Type:application/json") is no continuation: it stays, and only a secret-named one's value is masked.
    .replace(AUTHORIZATION_CONTINUATION_RE, (whole, head: string, gap: string, value: string) => {
      if (masked(value) || plainWord(value)) return whole;
      const field = HTTP_FIELD_LINE_RE.exec(value);
      if (field) {
        const fieldValue = value.slice(field[0].length);
        return SECRET_HEADER_NAME_RE.test(field[1]!) && fieldValue.length > 0 && !masked(fieldValue)
          ? `${head}${gap}${field[0]}${REDACTED_EVENT_VALUE}` : whole;
      }
      return characterClasses(value) < 3 ? whole : `${head}${gap}${REDACTED_EVENT_VALUE}`;
    })
    .replace(JSON_ARGV_SECRET_FLAG_RE, (whole, head: string, value: string, tail: string) =>
      masked(value) ? whole : `${head}${REDACTED_EVENT_VALUE}${tail}`)
    .replace(NESTED_SECRET_VALUE_RE, (whole, head: string, value: string, tail: string) =>
      masked(value) ? whole : `${head}${REDACTED_EVENT_VALUE}${tail}`);
}

export function redactSensitiveText(
  input: string,
  options?: RedactionOptions,
): string {
  if (!maybeContainsSecretText(input)) return input;
  const preserveTransferCapabilities =
    options?.preserveTransferCapabilities === true;
  if (!preserveTransferCapabilities) {
    return redactCredentialShapes(redactCommandText(
      redactStandaloneBearerCredentials(redactAuthorizationCredentials(input))
        .replace(JSON_SECRET_FIELD_TEXT_RE, `$1${REDACTED_EVENT_VALUE}$2`)
        .replace(
          ESCAPED_JSON_SECRET_FIELD_TEXT_RE,
          `$1${REDACTED_EVENT_VALUE}$2`,
        ),
      REDACTED_EVENT_VALUE,
      { preserveTransferCapabilities: false },
    ));
  }
  const structured = protectStructuredTransferCapabilitiesInText(
    input,
    containsStandaloneSecretToken,
    { preserveNotionUploadGrant: options?.preserveNotionUploadGrant === true },
  );
  const urls = protectTransferCapabilityUrlParameters(
    structured.text,
    containsStandaloneSecretToken,
  );
  const redacted = redactCommandText(
    redactStandaloneBearerCredentials(redactAuthorizationCredentials(urls.text))
      .replace(JSON_SECRET_FIELD_TEXT_RE, `$1${REDACTED_EVENT_VALUE}$2`)
      .replace(
        ESCAPED_JSON_SECRET_FIELD_TEXT_RE,
        `$1${REDACTED_EVENT_VALUE}$2`,
      ),
    REDACTED_EVENT_VALUE,
    { preserveTransferCapabilities: false },
  );
  return structured.restore(urls.restore(redactCredentialShapes(redacted)));
}

/**
 * Sanitize a live native REST connector response while stripping the
 * connector's own long-lived auth credential first and preserving only
 * strictly validated short-lived transfer capabilities.
 */
export function redactConnectorResponseValue(
  value: unknown,
  connectorSecret: string,
  options?: { stripSecretFromKeys?: boolean; redactKeys?: boolean },
): unknown {
  if (typeof value === "string") {
    const stripped = connectorSecret
      ? value.split(connectorSecret).join("[REDACTED]")
      : value;
    return redactSensitiveText(stripped, { preserveTransferCapabilities: true });
  }
  if (Array.isArray(value)) {
    return value.map((item) =>
      redactConnectorResponseValue(item, connectorSecret, options),
    );
  }
  if (value && typeof value === "object") {
    const record = value as Record<string, unknown>;
    const sigV4PostKeys = getPreservedSigV4PostKeys(
      record,
      containsStandaloneSecretToken,
    );
    return Object.fromEntries(
      Object.entries(record).map(([key, item]) => {
        let safeKey = key;
        if (options?.stripSecretFromKeys && connectorSecret) {
          safeKey = safeKey.split(connectorSecret).join("[REDACTED]");
        }
        if (options?.redactKeys) {
          safeKey = redactSensitiveText(safeKey);
        }
        if (
          typeof item === "string" &&
          (!connectorSecret || !item.includes(connectorSecret)) &&
          sigV4PostKeys?.has(key)
        ) {
          return [safeKey, item];
        }
        return [
          safeKey,
          redactConnectorResponseValue(item, connectorSecret, options),
        ];
      }),
    );
  }
  return value;
}
