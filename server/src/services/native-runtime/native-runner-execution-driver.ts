import { markReattachAuthenticated } from "../heartbeat/run-admission.js";
import { existsSync } from "node:fs";
import { AsyncLocalStorage } from "node:async_hooks";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { resolvePaperclipRunnerTransport, type PaperclipRunnerTransport } from "@paperclipai/adapter-utils/runner-connectivity";
import type { RunnerExecutionDriver } from "../../vendor/paperclip-runner/index.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { connectRunnerPrpIngress } from "../../realtime/runner-prp-outbound.js";
import type { NativeRunTrace } from "./native-run-trace.js";
import type { Db } from "@paperclipai/db";
import { nativeRunnerCheckpointRegistration, registeredNativeRunnerCheckpointOwner } from "./native-runner-checkpoint.js";
import { nativeRunnerIncarnation, retireNativeRunnerIncarnation } from "./native-runner-retirement.js";
import { readEnvironmentRunnerIngressFailure, type PluginEnvironmentRunnerIngressFailure } from "@paperclipai/plugin-sdk";

export class NativeRunnerIngressAcquisitionError extends Error {
  constructor(readonly failure: PluginEnvironmentRunnerIngressFailure) {
    super(`Runner connection endpoint could not be acquired (HTTP ${failure.httpStatus}).`);
    this.name = "NativeRunnerIngressAcquisitionError";
  }
}

type ConnectionRegistration = NonNullable<RunnerExecutionDriver["controlPlaneRegistration"]>;
type RunnerIdentity = Parameters<ConnectionRegistration>[1];

export interface NativeRunnerExecutionDriverInput {
  target: AdapterExecutionTarget;
  binding: Omit<Parameters<typeof registerRunnerPrpAuthority>[0], "authority">;
  runnerIngressAuthorized?: boolean;
  runnerPublicUrl?: string | null;
  runnerCaBundlePath?: string | null;
  /** Validate and stage environment resources before process dispatch. */
  prepareRemote?: (mode: "listen_ws" | "dial_wss") => Promise<void>;
  mapCaBundle?: (sourcePath: string) => string | Promise<string>;
  processStarted?: Promise<void>;
  processIdentityReady?: Promise<void>;
  beforeConnect?: (identity: RunnerIdentity, authority: Parameters<ConnectionRegistration>[0]) => Promise<void>;
  controllerPersistence?: { db: Db; bootId: string; authorityRunId?: string | (() => string); onFailure?: (runId: string, leaseOwner: string) => Promise<void> };
  checkpoint?: Awaited<ReturnType<ConnectionRegistration>>["checkpoint"];
  process?: Omit<RunnerExecutionDriver, "controlPlaneRegistration">;
  trace?: NativeRunTrace;
  onLog?: (stream: "stdout" | "stderr", chunk: string) => Promise<void>;
  /** The run's owner was refused a Runner stop: this controller lost the run. */
  onRunnerStopRefused?: () => void;
}

// A held Runner outlives the run that constructed its driver. Pass the calling
// run's trace across attach without changing Runner protocol or route ownership.
//
// The scope holds its trace WEAKLY. On Node 24 a socket, a timer or any other long-lived handle created while the scope is active keeps the
// scope for as long as the handle lives, and the database pool's sockets are created by whichever query first needs one. A strong reference
// would keep a finished run's trace, and what it reaches, for the life of those handles. The run itself holds its trace while it runs.
const nativeRunnerRegistrationTrace = new AsyncLocalStorage<{ runId: string; trace: WeakRef<NativeRunTrace> }>();

/** Runs `work` as the calling run: what it starts, and what it attaches, can write timings to that run's trace. */
export function runAsCallingRun<T>(runId: string, trace: NativeRunTrace, work: () => T): T {
  return nativeRunnerRegistrationTrace.run({ runId, trace: new WeakRef(trace) }, work);
}

/**
 * The run whose scope this is, with its trace while that run is running. A callback created in the run's scope runs in it after the run
 * finished (a warm session's idle close, a late acknowledgement); the finished trace takes no more rows, so such work is not routed to it, and
 * whether the trace has been collected by then does not change that.
 */
export function callingRun(): { runId: string; trace: NativeRunTrace } | undefined {
  const active = nativeRunnerRegistrationTrace.getStore();
  const trace = active?.trace.deref();
  return active && trace && !trace.finished ? { runId: active.runId, trace } : undefined;
}

// A late callback still belongs to its caller. Losing the trace must not
// redirect its registration timings to the run that created the driver.
function callingRunId(): string | undefined {
  return nativeRunnerRegistrationTrace.getStore()?.runId;
}

const deferredRegistrationRows = new Set([
  "runner.checkpoint.register", "runner.transport.connect", "runner.artifact.prepare", "runner.ingress.acquire",
  "runner.transport.selected", "runner.transport.activation", "runner.ingress.wait_for_process", "runner.transport.ready", "runner.prp.authenticate",
]);
function registrationTiming(input: NativeRunnerExecutionDriverInput, identity: RunnerIdentity) {
  const caller = callingRunId();
  const retained = caller !== undefined && caller === identity?.runId && caller !== input.binding.runId;
  const trace = retained ? callingRun()?.trace : input.trace;
  return { attachesHeldRunner: retained,
    measure<T>(name: string, work: () => Promise<T>, options: { parentName?: string } = {}) {
      return trace ? trace.measure(name, work, { ...options, deferRunLog: retained && deferredRegistrationRows.has(name) }) : work();
    },
    record(span: Parameters<NativeRunTrace["record"]>[0]) {
      return trace?.record(span, { deferRunLog: retained && (deferredRegistrationRows.has(span.name) || span.name.startsWith("runner.attach.")) });
    },
  };
}

/**
 * Select the remote runner transport before any artifact is staged or provider
 * endpoint is acquired. Sandbox ingress is available only to a run already
 * authorized by native runtime selection.
 */
export function resolveRemoteRunnerTransportMode(input: {
  target: AdapterExecutionTarget;
  runnerIngressAuthorized: boolean;
}): "listen_ws" | "dial_wss" {
  if (input.target.kind !== "remote") {
    throw new Error("runner_transport_ineligible: remote target is required");
  }
  const requiredMode =
    input.target.transport === "sandbox" &&
    input.target.effectiveCapabilities?.runnerWebSocketIngress === true
      ? "listen_ws"
      : "dial_wss";
  if (requiredMode === "listen_ws" && !input.runnerIngressAuthorized) {
    throw new Error("runner_ingress_unavailable");
  }
  return requiredMode;
}

type RemotePreparation = Pick<NativeRunnerExecutionDriverInput,
  "target" | "runnerIngressAuthorized" | "runnerPublicUrl" | "runnerCaBundlePath" | "prepareRemote"> & { runId: string };

async function resolveOutboundTransport(input: RemotePreparation): Promise<PaperclipRunnerTransport> {
  const transport = await resolvePaperclipRunnerTransport({ target: input.target, runId: input.runId,
    localConnectUrl: "ws://127.0.0.1/unused", runnerPublicUrl: input.runnerPublicUrl,
    runnerCaBundlePath: input.runnerCaBundlePath, runnerIngressAuthorized: input.runnerIngressAuthorized === true });
  if (transport.mode === "direct_outbound" && transport.caBundlePath && !existsSync(transport.caBundlePath)) {
    throw new Error("runner_direct_wss_failed: configured runner CA bundle is unavailable");
  }
  return transport;
}

/** Resolve artifacts before provider-profile binding. Endpoint acquisition stays
 * in connection registration; outbound eligibility is checked before staging.
 */
export async function prepareNativeRemoteRunner(input: RemotePreparation) {
  const mode = resolveRemoteRunnerTransportMode({ target: input.target,
    runnerIngressAuthorized: input.runnerIngressAuthorized === true });
  if (mode === "dial_wss") await resolveOutboundTransport(input);
  if (!input.prepareRemote) throw new Error("runner_remote_preparation_unavailable");
  await input.prepareRemote(mode);
}

/** Built-in environment lifecycle. PRP commands and authentication are shared;
 * only environment preparation, process ownership, and connection routing vary.
 */
export function createNativeRunnerExecutionDriver(input: NativeRunnerExecutionDriverInput): RunnerExecutionDriver {
  const acquireIngress = (timing: ReturnType<typeof registrationTiming>, runId: string) => timing.measure("runner.ingress.acquire",
    () => resolvePaperclipRunnerTransport({ target: input.target, runId, runnerIngressAuthorized: true, localConnectUrl: "ws://127.0.0.1/unused",
      runnerPublicUrl: input.runnerPublicUrl, runnerCaBundlePath: input.runnerCaBundlePath }))
    .catch(error => { const failure = readEnvironmentRunnerIngressFailure(error); throw failure ? new NativeRunnerIngressAcquisitionError(failure) : error; });
  let prefetched: { runId: string; transport: Promise<PaperclipRunnerTransport> } | undefined;
  return {
    ...input.process,
    // A held Runner attaching a later run requests its endpoint now; registration awaits it before run.attach.
    recordAttachTiming: (runId, spans) => { const timed = registrationTiming(input, { runId } as RunnerIdentity); for (const span of spans) void timed.record(span); },
    onRunAttachmentStart: runId => {
      const timing = registrationTiming(input, { runId } as RunnerIdentity);
      if (!timing.attachesHeldRunner || !input.runnerIngressAuthorized || input.target.kind !== "remote"
        || input.target.transport !== "sandbox" || input.target.effectiveCapabilities?.runnerWebSocketIngress !== true) return;
      prefetched = { runId, transport: acquireIngress(timing, runId) };
      void prefetched.transport.catch(() => undefined);
    },
    onStagedRunAttachment: input.controllerPersistence && input.binding.issueId
      ? async (authority, proof) => {
          // Both journals use the current business lease. Install persistence
          // before staging; endpoint acquisition still belongs to attachment.
          const register = nativeRunnerCheckpointRegistration({ ...input.controllerPersistence!,
            binding: { companyId: input.binding.companyId, issueId: input.binding.issueId!, runId: input.binding.runId },
          });
          // A restored stage already publishes under the target. Its writer
          // must exist before registration flushes that restored revision.
          const identities = authority.store?.state.stagedRunAttachment
            ? [proof.targetIdentity, proof.sourceIdentity] : [proof.sourceIdentity, proof.targetIdentity];
          for (const identity of identities) await register(authority, identity);
        }
      : undefined,
    controlPlaneRegistration: async (authority, attachmentIdentity) => {
      const timing = registrationTiming(input, attachmentIdentity);
      await timing.measure("runner.checkpoint.register", async () => {
        await input.beforeConnect?.(attachmentIdentity, authority);
        if (input.controllerPersistence && input.binding.issueId) {
          await nativeRunnerCheckpointRegistration({ ...input.controllerPersistence,
            binding: { companyId: input.binding.companyId, issueId: input.binding.issueId, runId: input.binding.runId },
          })(authority, attachmentIdentity);
        }
      }, { parentName: "runner.session.startup" });
      const persistence = input.controllerPersistence;
      const ownerRunId = attachmentIdentity?.runId ?? input.binding.runId;
      // Close stops the Runner only after the journal writer's exact owner has
      // committed the stop on the coordinator row (zero rows: the run is lost).
      const retireRunner = persistence && input.binding.issueId ? async () => {
        let retired = false;
        try {
          const owner = registeredNativeRunnerCheckpointOwner(authority, ownerRunId);
          retired = owner !== null && await retireNativeRunnerIncarnation(persistence.db, owner,
            authority.store.state.identity.runnerInstanceId, nativeRunnerIncarnation(input.target));
        } finally {
          if (!retired) input.onRunnerStopRefused?.();
        }
        return retired;
      } : undefined;
      const registration = await timing.measure(
        "runner.transport.connect",
        async () => {
          if (input.target.kind === "local") {
            const selectedAtMs = Date.now();
            await timing.record({
              name: "runner.transport.selected",
              parentName: "runner.transport.connect",
              startedAtMs: selectedAtMs,
              endedAtMs: selectedAtMs,
              attributes: {
                mode: "local_loopback",
                connectionOwner: "runnerd",
              },
            });
            await input.onLog?.(
              "stderr",
              "[paperclip-runner] transport mode=local_loopback state=connecting\n",
            );
            const registration = await timing.measure(
              "runner.prp.route.register",
              () =>
                registerRunnerPrpAuthority({
                  ...input.binding,
                  runId:
                    attachmentIdentity?.runId ??
                    input.binding.runId,
                  authority,
                }),
            );
            return {
              ...registration,
              startupFailureCode: "runner_local_connect_failed" as const,
            };
          }

          if (!input.prepareRemote) throw new Error("runner_remote_preparation_unavailable");
          const requiredMode = resolveRemoteRunnerTransportMode({
            target: input.target,
            runnerIngressAuthorized: input.runnerIngressAuthorized === true,
          });
          let transport: PaperclipRunnerTransport;
          if (requiredMode === "dial_wss") {
            // Validate eligibility before staging any artifact.
            transport = await timing.measure(
              "runner.transport.resolve",
              () => resolveOutboundTransport({ ...input, runId: attachmentIdentity?.runId ?? input.binding.runId }),
            );
            await timing.measure(
              "runner.artifact.prepare",
              () => input.prepareRemote!(requiredMode),
            );
          } else {
            await timing.measure(
              "runner.artifact.prepare",
              () => input.prepareRemote!(requiredMode),
            );
            // The endpoint is acquired after staging and before run.attach; a warm attach requested it at its start.
            const runId = attachmentIdentity?.runId ?? input.binding.runId;
            const early = prefetched?.runId === runId ? prefetched.transport : undefined; prefetched = undefined;
            transport = await (early ?? acquireIngress(timing, runId));
          }

          const selectedAtMs = Date.now();
          await timing.record({
            name: "runner.transport.selected",
            parentName: "runner.transport.connect",
            startedAtMs: selectedAtMs,
            endedAtMs: selectedAtMs,
            attributes: {
              mode: transport.mode,
              connectionOwner:
                transport.mode === "provider_ingress"
                  ? "paperclip"
                  : "runnerd",
            },
          });

          await input.onLog?.(
            "stderr",
            `[paperclip-runner] transport mode=${transport.mode} state=connecting\n`,
          );

          if (transport.mode === "direct_outbound") {
            const caBundlePath = transport.caBundlePath && input.mapCaBundle
              ? await input.mapCaBundle(transport.caBundlePath)
              : transport.caBundlePath;
            const inbound = await timing.measure(
              "runner.prp.route.register",
              () =>
                registerRunnerPrpAuthority({
                  ...input.binding,
                  runId:
                    attachmentIdentity?.runId ??
                    input.binding.runId,
                  authority,
                }),
              { parentName: "runner.transport.connect" },
            );
            return {
              connection: {
                mode: "connect" as const,
                connectUrl: transport.connectUrl,
                ...(caBundlePath ? { caBundlePath } : {}),
              },
              startupFailureCode: "runner_direct_wss_failed" as const,
              checkpoint: input.checkpoint,
              ready: input.processStarted || input.processIdentityReady
                ? async () => {
                    if (input.processStarted) await input.processStarted;
                    if (input.processIdentityReady) await input.processIdentityReady;
                  }
                : undefined,
              release: () => inbound.release(),
            };
          }

          if (transport.mode !== "provider_ingress") {
            throw new Error("runner_transport_mode_changed_after_dispatch");
          }
          if (!input.processStarted) {
            await transport.ingress.close();
            throw new Error("runner_process_start_barrier_unavailable");
          }
          let outbound: ReturnType<typeof connectRunnerPrpIngress> | null =
            null;
          let activation: Promise<void> | null = null, released = false;
          return {
            connection: {
              mode: "listen" as const,
              listenAddress: transport.listenAddress,
              listenPort: transport.listenPort,
              listenPath: transport.listenPath,
            },
            activate: () => {
              activation = timing.measure(
                "runner.transport.activation",
                async () => {
                  await timing.measure(
                    "runner.ingress.wait_for_process",
                    () => input.processStarted!,
                  );
                  if (released) throw new Error("runner_ingress_unavailable"); // released while waiting: never dial
                  outbound = connectRunnerPrpIngress({
                    authority,
                    endpoint: transport.ingress,
                    onStateChange: (state, failureCode) => {
                      void input.onLog?.(
                        "stderr",
                        `[paperclip-runner] transport mode=provider_ingress state=${state}${failureCode ? ` failure=${failureCode}` : ""}\n`,
                      );
                    },
                  });
                },
                { parentName: "runner.session.startup" },
              );
              // Cancellation can release the sandbox while activation is
              // still waiting for the remote runner process. Attach a
              // rejection observer immediately; `ready()` still awaits the
              // original promise and reports the same startup failure, but
              // an early teardown can no longer crash the controller with
              // an unhandled plugin RPC rejection.
              void activation.catch(() => undefined);
            },
            ready: async () => {
              await timing.measure(
                "runner.transport.ready",
                async () => {
                  await activation;
                  if (!outbound)
                    throw new Error("runner_ingress_unavailable");
                  await timing.measure(
                    "runner.prp.authenticate",
                    () => outbound!.ready,
                  );
                  markReattachAuthenticated(input.binding.runId);
                  await input.processIdentityReady;
                },
                { parentName: "runner.session.startup" },
              );
            },
            get failure() {
              return outbound?.failure;
            },
            startupFailureCode: "runner_ingress_unavailable" as const,
            checkpoint: input.checkpoint,
            quiesce: () => { outbound?.quiesce(); },
            release: async () => { released = true;
              if (outbound) await outbound.close();
              else await transport.ingress.close();
            },
          };
        },
      );
      return retireRunner ? Object.assign(registration, { retireRunner }) : registration;
    },
  };
}
