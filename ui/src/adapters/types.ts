import type { ComponentType } from "react";
import type { CreateConfigValues, TranscriptEntry as SharedTranscriptEntry } from "@paperclipai/adapter-utils";

// Content freshness is separate from placement and completion's clock.
export interface TranscriptContentVersion {
  at: string;
  /** Exact PRP completion event referenced by a saved presentation decision. */
  sourceEventId?: string;
  sequence?: number;
  scope?: string;
  completed: boolean;
}
// Placement keeps event order across session reads; completion owns the clock.
export type TranscriptEntry = SharedTranscriptEntry & {
  completedAt?: string;
  firstSeenAt?: string;
  /** A completed-only tool record supplied no durable call/start timestamp. */
  authoredAtUnknown?: boolean;
  providerEventId?: string;
  /** Turn named by the validated native PRP item completion, not its payload. */
  prpItemTurnId?: string;
  contentVersion?: TranscriptContentVersion;
  eventSeq?: number;
  steeringEvent?: { kind: "ack" | "input" | "end"; turnId: string | null; commentId?: string; inputId?: string; command?: boolean };
  providerPolicyRefusal?: true;
  /** A native tool result can be interrupted even when the turn succeeds. */
  toolInterrupted?: true;
};
export type { StdoutLineParser, CreateConfigValues } from "@paperclipai/adapter-utils";

export interface StatefulStdoutParser {
  parseLine: (line: string, ts: string) => import("@paperclipai/adapter-utils").TranscriptEntry[];
  reset: () => void;
}

export type StdoutParserFactory = () => StatefulStdoutParser;

export interface TranscriptParserSource {
  parseStdoutLine: (line: string, ts: string) => import("@paperclipai/adapter-utils").TranscriptEntry[];
  createStdoutParser?: StdoutParserFactory;
}

export type AdapterConfigSection = "adapter" | "configuration" | "advanced" | "runPolicy" | "environment";

export interface AdapterConfigFieldsProps {
  /** Render only fields belonging to this shared form section. Omit for all fields. */
  section?: AdapterConfigSection;
  /** The shared local-adapter model picker is already rendered by the form. */
  hideModel?: boolean;
  companyId?: string;
  agentId?: string;
  mode: "create" | "edit";
  isCreate: boolean;
  adapterType: string;
  /** Create mode: raw form values */
  values: CreateConfigValues | null;
  /** Create mode: setter for form values */
  set: ((patch: Partial<CreateConfigValues>) => void) | null;
  /** Edit mode: original adapterConfig from agent */
  config: Record<string, unknown>;
  /** Edit mode: read effective value */
  eff: <T>(group: "adapterConfig", field: string, original: T) => T;
  /** Edit mode: mark field dirty */
  mark: (group: "adapterConfig", field: string, value: unknown) => void;
  /** Available models for dropdowns */
  models: { id: string; label: string }[];
  /** When true, hides the instructions file path field (e.g. during import where it's set automatically) */
  hideInstructionsFile?: boolean;
  /**
   * When true, the adapter must hide every host filesystem path field and every
   * execution-engine choice. Non-path behavior toggles stay visible.
   *
   * The form sets this from the instance managed-sandbox-only policy
   * (`enableManagedSandboxOnly`), and also while that policy is still loading,
   * so a stored path never flashes before the policy resolves.
   */
  managedSandboxOnly?: boolean;
  /** The selected environment runs this harness one turn at a time, whatever lifecycle is saved. */
  perTurnOnly?: boolean;
  /** Operator-supplied selection policy; absent leaves existing choices intact. */
  availableHarnesses?: readonly string[];
  /** Show Dot for new selections only when its experimental prerequisites are enabled. */
  openAiDotEnabled?: boolean;
  /** Personal Muse is offered only with its own flag and the native Runner enabled. */
  museEnabled?: boolean;
  /** The instance's `enableWorkCosting` setting; its adapter settings are not shown while it is off or unknown. */
  workCostingEnabled?: boolean;
  /** The parent Harness control determines the profile; hide runner and ACP agent selectors. */
  hideRunnerHarness?: boolean;
  /** Whether the resolved execution target refuses OpenAI Dot workspace access. */
  dotWorkspaceAccessUnsupported?: boolean;
}

export interface UIAdapterModule extends TranscriptParserSource {
  type: string;
  label: string;
  ConfigFields: ComponentType<AdapterConfigFieldsProps>;
  buildAdapterConfig: (values: CreateConfigValues, context?: {
    candidateHarnesses?: readonly { agent: "antigravity"; model: string }[];
    allowIncompleteModel?: boolean;
  }) => Record<string, unknown>;
  /**
   * Optional issue-chat transcript presentation hints. Shared rendering code
   * resolves these through the registry and never branches on adapter
   * identities, so external/plugin adapters can declare them too. Omitted
   * fields fall back to the defaults every adapter has today.
   */
  transcriptPresentation?: {
    /**
     * Renderable transcript entries kept in the issue-chat window (default
     * 30). Verbose streaming backends emit hundreds of entries per heartbeat;
     * trimming those mid-run drops already-rendered content off the front and
     * the index shift can mangle retraction smoothing.
     */
    maxVisibleEntries?: number;
    /**
     * Live-run reasoning rendering (default "ticker", the one-line rolling
     * view). "scrollLog" renders the full reasoning in a scrollable box that
     * auto-follows the newest line — for backends whose delta volume
     * overwhelms the ticker.
     */
    liveReasoningView?: "ticker" | "scrollLog" | "inline";
  };
}
