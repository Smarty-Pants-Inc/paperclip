import { markReattachAuthenticated } from "../heartbeat/run-admission.js";
import { existsSync } from "node:fs";
import { AsyncLocalStorage } from "node:async_hooks";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import {
  hasSshTunnelSpec,
  parseLoopbackListenerPort,
  resolvePaperclipRunnerTransport,
  type PaperclipRunnerTransport,
} from "@paperclipai/adapter-utils/runner-connectivity";
import { acquireSshRunnerIngress } from "@paperclipai/adapter-utils/ssh-runner-tunnel";
import type { RunnerExecutionDriver } from "../../vendor/paperclip-runner/index.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { connectRunnerPrpIngress } from "../../realtime/runner-prp-outbound.js";
import type { NativeRunTrace } from "./native-run-trace.js";
import type { Db } from "@paperclipai/db";
import { nativeRunnerCheckpointRegistration, registeredNativeRunnerCheckpointOwner } from "./native-runner-checkpoint.js";
import { nativeRunnerIncarnation, retireNativeRunnerIncarnation } from "./native-runner-retirement.js";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES, readEnvironmentRunnerIngressFailure, type PluginEnvironmentRunnerIngressFailure } from "@paperclipai/plugin-sdk";
import { logger } from "../../middleware/logger.js";

export class NativeRunnerIngressAcquisitionError extends Error {
  constructor(readonly failure: PluginEnvironmentRunnerIngressFailure) {
    super(`Runner connection endpoint could not be acquired (HTTP ${failure.httpStatus}).`);
    this.name = "NativeRunnerIngressAcquisitionError";
  }
}

/** Fork: a sandbox provider can refuse the way to a Runner once: a file it could not lay in the sandbox, a 502. The start then falls after
 * the last Runner's state was put aside, its own retries fall too, and the person's next message begins a new conversation. No order goes to
 * a Runner before its registration has the way, and each renewal of a line asks the same question, so it is asked again. A refused sign-in,
 * another refusal of this request and a call without an answer in time are final. One asking can take 20 s: none begins after ASK_WITHIN_MS. */
const ASK_AGAIN_AFTER_MS = [2_000, 5_000], ASK_WITHIN_MS = 30_000;
async function askForTheWay<T>(ask: () => Promise<T>, runId: string): Promise<T> {
  const from = Date.now();
  for (let asked = 0; ; asked++) {
    try { return await ask(); }
    catch (error) {
      const wait = ASK_AGAIN_AFTER_MS[asked], status = readEnvironmentRunnerIngressFailure(error)?.httpStatus;
      const mayPass = error instanceof JsonRpcCallError && error.code === PLUGIN_RPC_ERROR_CODES.WORKER_ERROR
        && (status === undefined || status === 429 || status >= 500);
      if (!mayPass || wait === undefined || Date.now() + wait - from > ASK_WITHIN_MS) throw error;
      logger.warn({ runId, asked: asked + 1, httpStatus: status ?? null, waitMs: wait }, "the sandbox provider refused the way to the Runner; asking again");
      await new Promise(resolve => setTimeout(resolve, wait));
    }
  }
}

type ConnectionRegistration = NonNullable<RunnerExecutionDriver["controlPlaneRegistration"]>;
type RunnerIdentity = Parameters<ConnectionRegistration>[1];

export type RemoteRunnerTransportMode = "listen_ws" | "listen_ws_loopback" | "dial_wss";

export interface NativeRunnerAttachmentContext {
  checkpoint?: Awaited<ReturnType<ConnectionRegistration>>["checkpoint"];
  trace?: NativeRunTrace;
  onLog?: (stream: "stdout" | "stderr", chunk: string) => Promise<void>;
}

export interface NativeRunnerExecutionDriverInput {
  target: AdapterExecutionTarget;
  binding: Omit<Parameters<typeof registerRunnerPrpAuthority>[0], "authority">;
  runnerIngressAuthorized?: boolean;
  runnerPublicUrl?: string | null;
  runnerCaBundlePath?: string | null;
  acquireSshRunnerIngress?: Parameters<typeof resolvePaperclipRunnerTransport>[0]["acquireSshRunnerIngress"];
  sshRunnerRemotePort?: number | null;
  /** Only opt in when BOTH the staged files and the ingress are isolated to this run. */
  prepareRemote?: ((mode: RemoteRunnerTransportMode) => Promise<void>) & { scope?: "shared" | "scoped" };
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
  /** The runner connection's state as the person should learn it: reconnecting, restored, or failed with its code. */
  onTransportState?: (state: "authenticated" | "reconnecting" | "failed", failureCode?: string) => void;
  resolveAttachmentRegistrationContext?: (runId: string) => NativeRunnerAttachmentContext | undefined;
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
 * Return the caller's trace while it accepts deferred rows. Callbacks can run in this scope after finish,
 * so late timings must not depend on when the garbage collector releases the trace.
 */
export function callingRun(): { runId: string; trace: NativeRunTrace } | undefined {
  const active = nativeRunnerRegistrationTrace.getStore();
  const trace = active?.trace.deref();
  return active && trace && !trace.finished ? { runId: active.runId, trace } : undefined;
}

// A late callback still belongs to its caller, not the session's next owner.
// Keep routing by identity even when the caller's trace is no longer available.
export function callingRunId(): string | undefined {
  return nativeRunnerRegistrationTrace.getStore()?.runId;
}

const deferredRegistrationRows = new Set([
  "runner.checkpoint.register", "runner.transport.connect", "runner.artifact.prepare", "runner.ingress.acquire",
  "runner.transport.selected", "runner.transport.activation", "runner.ingress.wait_for_process", "runner.transport.ready", "runner.prp.authenticate",
]);
function registrationTiming(input: NativeRunnerExecutionDriverInput, identity: RunnerIdentity, fallbackTrace = input.trace) {
  const caller = callingRunId();
  const retained = caller !== undefined && caller === identity?.runId && caller !== input.binding.runId;
  const trace = retained ? callingRun()?.trace : fallbackTrace;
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
  runnerPublicUrl?: string | null;
}): RemoteRunnerTransportMode {
  if (input.target.kind !== "remote") {
    throw new Error("runner_transport_ineligible: remote target is required");
  }
  if (
    input.target.transport === "sandbox" &&
    input.target.effectiveCapabilities?.runnerWebSocketIngress === true
  ) {
    if (!input.runnerIngressAuthorized) {
      throw new Error("runner_ingress_unavailable");
    }
    return "listen_ws";
  }
  if (
    input.target.transport === "ssh" &&
    !input.runnerPublicUrl?.trim() &&
    hasSshTunnelSpec(input.target.spec)
  ) {
    return "listen_ws_loopback";
  }
  return "dial_wss";
}

type RemotePreparation = Pick<NativeRunnerExecutionDriverInput,
  "target" | "runnerIngressAuthorized" | "runnerPublicUrl" | "runnerCaBundlePath" | "acquireSshRunnerIngress" | "prepareRemote"> & { runId: string };

async function resolveOutboundTransport(input: RemotePreparation): Promise<PaperclipRunnerTransport> {
  const transport = await resolvePaperclipRunnerTransport({ target: input.target, runId: input.runId,
    localConnectUrl: "ws://127.0.0.1/unused", runnerPublicUrl: input.runnerPublicUrl,
    runnerCaBundlePath: input.runnerCaBundlePath, runnerIngressAuthorized: input.runnerIngressAuthorized === true,
    acquireSshRunnerIngress: input.acquireSshRunnerIngress ?? acquireSshRunnerIngress });
  if (transport.mode === "direct_outbound" && transport.caBundlePath && !existsSync(transport.caBundlePath)) {
    throw new Error("runner_direct_wss_failed: configured runner CA bundle is unavailable");
  }
  return transport;
}

export async function prepareNativeRemoteRunner(input: RemotePreparation) {
  const mode = resolveRemoteRunnerTransportMode({ target: input.target,
    runnerIngressAuthorized: input.runnerIngressAuthorized === true,
    runnerPublicUrl: input.runnerPublicUrl });
  if (mode === "dial_wss") await resolveOutboundTransport(input);
  if (!input.prepareRemote) throw new Error("runner_remote_preparation_unavailable");
  await input.prepareRemote(mode);
}

/** Built-in environment lifecycle. PRP commands and authentication are shared;
 * only environment preparation, process ownership, and connection routing vary.
 */
export function createNativeRunnerExecutionDriver(input: NativeRunnerExecutionDriverInput): RunnerExecutionDriver {
  const acquireIngress = (timing: ReturnType<typeof registrationTiming>, runId: string, sshRunnerRemotePort?: number | null) => timing.measure("runner.ingress.acquire",
    () => askForTheWay(() => resolvePaperclipRunnerTransport({ target: input.target, runId, runnerIngressAuthorized: true, localConnectUrl: "ws://127.0.0.1/unused",
      runnerPublicUrl: input.runnerPublicUrl, runnerCaBundlePath: input.runnerCaBundlePath,
      acquireSshRunnerIngress: input.acquireSshRunnerIngress ?? acquireSshRunnerIngress, sshRunnerRemotePort }), runId))
    .catch(error => { const failure = readEnvironmentRunnerIngressFailure(error); throw failure ? new NativeRunnerIngressAcquisitionError(failure) : error; });
  let prefetched: { runId: string; transport: Promise<PaperclipRunnerTransport> } | undefined;
  // The newest control-plane registration of this driver. A warm attach registers the next run while the previous
  // registration stays open until it is released; that retired connection closing is not this run's outage.
  let latestRegistration = 0;
  let activeSshRemotePort: number | null = input.sshRunnerRemotePort ?? null;
  let activeSshRegistrations = 0;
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
      const registrationGeneration = ++latestRegistration;
      const effectiveRunId = attachmentIdentity?.runId ?? input.binding.runId;
      const attachmentContext = input.resolveAttachmentRegistrationContext?.(effectiveRunId);
      if (input.resolveAttachmentRegistrationContext && effectiveRunId !== input.binding.runId && !attachmentContext) {
        logger.warn(
          {
            initialRunId: input.binding.runId,
            attachedRunId: effectiveRunId,
            sessionId: attachmentIdentity?.normalizedSessionId ?? null,
          },
          "native runner attachment registration context missing; falling back to initial run registration context",
        );
      }
      const effectiveTrace = attachmentContext?.trace ?? input.trace;
      const effectiveOnLog = attachmentContext?.onLog ?? input.onLog;
      const effectiveCheckpoint = attachmentContext?.checkpoint ?? input.checkpoint;
      // A held Runner's registration timing (fork) wins; otherwise the attached run's own trace.
      const timing = registrationTiming(input, attachmentIdentity, effectiveTrace);
      // Claim this run's prefetch before any await. Until registration succeeds,
      // the attempt owns cleanup even if beforeConnect or staging refuses it.
      let ingress = prefetched?.runId === effectiveRunId ? prefetched.transport : undefined;
      if (ingress) prefetched = undefined;
      const failRegistration = async (error: unknown): Promise<never> => {
        const acquired = await ingress?.catch(() => undefined);
        if (acquired?.mode === "provider_ingress" || acquired?.mode === "ssh_tunnel") {
          try { await acquired.ingress.close(); }
          catch { logger.warn({ runId: effectiveRunId, mode: acquired.mode }, "failed to close runner ingress after registration failure"); }
        }
        throw error;
      };
      const registerCheckpoint = async () => timing.measure("runner.checkpoint.register", async () => {
        if (input.controllerPersistence && input.binding.issueId) {
          await nativeRunnerCheckpointRegistration({ ...input.controllerPersistence,
            binding: { companyId: input.binding.companyId, issueId: input.binding.issueId, runId: input.binding.runId },
          })(authority, attachmentIdentity);
        }
      }, { parentName: "runner.session.startup" });
      let requiredMode: RemoteRunnerTransportMode | null;
      let overlapListenWs: boolean;
      try {
        await input.beforeConnect?.(attachmentIdentity, authority);
        requiredMode = input.target.kind === "remote" && input.prepareRemote
          ? resolveRemoteRunnerTransportMode({ target: input.target,
              runnerIngressAuthorized: input.runnerIngressAuthorized === true, runnerPublicUrl: input.runnerPublicUrl })
          : null;
        overlapListenWs = requiredMode === "listen_ws" && input.prepareRemote?.scope === "scoped";
        if (!overlapListenWs) await registerCheckpoint();
      } catch (error) {
        return failRegistration(error);
      }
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
            await effectiveOnLog?.(
              "stderr",
              "[paperclip-runner] transport mode=local_loopback state=connecting\n",
            );
            const registration = await timing.measure(
              "runner.prp.route.register",
              () =>
                registerRunnerPrpAuthority({
                  ...input.binding,
                  runId: effectiveRunId,
                  authority,
                }),
            );
            return {
              ...registration,
              startupFailureCode: "runner_local_connect_failed" as const,
            };
          }

          if (!input.prepareRemote || !requiredMode) throw new Error("runner_remote_preparation_unavailable");
          let transport: PaperclipRunnerTransport;
          if (requiredMode === "dial_wss") {
            // Validate eligibility before staging any artifact.
            transport = await timing.measure(
              "runner.transport.resolve",
              () => resolveOutboundTransport({ ...input, runId: effectiveRunId }),
            );
            await timing.measure(
              "runner.artifact.prepare",
              () => input.prepareRemote!(requiredMode),
            );
          } else {
            const prepareAndAcquireIngress = async () => {
              await timing.measure("runner.artifact.prepare", () => input.prepareRemote!(requiredMode));
              if (requiredMode === "listen_ws_loopback" && activeSshRemotePort === null && input.process?.adoptExistingRunner) {
                const state = await input.process.readRunnerState?.();
                const savedPort = parseLoopbackListenerPort(state?.listenerAddress);
                if (savedPort === null) {
                  throw new Error("runner_ingress_unavailable: adopted SSH runner listener port is unavailable");
                }
                activeSshRemotePort = savedPort;
              }
              return ingress ??= acquireIngress(timing, effectiveRunId,
                requiredMode === "listen_ws_loopback" ? activeSshRemotePort : undefined);
            };
            if (overlapListenWs) {
              const [checkpoint, prepared] = await Promise.allSettled([registerCheckpoint(), prepareAndAcquireIngress()]);
              if (checkpoint.status === "rejected") throw checkpoint.reason;
              if (prepared.status === "rejected") throw prepared.reason;
              transport = prepared.value;
            } else {
              transport = await prepareAndAcquireIngress();
            }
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
                transport.mode === "provider_ingress" || transport.mode === "ssh_tunnel"
                  ? "paperclip"
                  : "runnerd",
            },
          });

          await effectiveOnLog?.(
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
                  runId: effectiveRunId,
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
              checkpoint: effectiveCheckpoint,
              ready: input.processStarted || input.processIdentityReady
                ? async () => {
                    if (input.processStarted) await input.processStarted;
                    if (input.processIdentityReady) await input.processIdentityReady;
                  }
                : undefined,
              release: () => inbound.release(),
            };
          }

          if (transport.mode !== "provider_ingress" && transport.mode !== "ssh_tunnel") {
            throw new Error("runner_transport_mode_changed_after_dispatch");
          }
          if (!input.processStarted) {
            throw new Error("runner_process_start_barrier_unavailable");
          }
          const ingressTransport = transport;
          if (ingressTransport.mode === "ssh_tunnel") {
            activeSshRemotePort = ingressTransport.listenPort;
            activeSshRegistrations += 1;
          }
          let released = false;
          let outbound: ReturnType<typeof connectRunnerPrpIngress> | null =
            null;
          let activation: Promise<void> | null = null;
          // Fork: the transport reads `failure` once, right after `activate`, but the connection is only opened when the process has
          // started. So this promise is there from the beginning. A connection that never came about is `ready`'s to report.
          let connectionLost!: (error: unknown) => void;
          const failure = new Promise<never>((_resolve, reject) => { connectionLost = reject; });
          void failure.catch(() => undefined);
          return {
            connection: {
              mode: "listen" as const,
              listenAddress: ingressTransport.listenAddress,
              listenPort: ingressTransport.listenPort,
              listenPath: ingressTransport.listenPath,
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
                  let registrationAuthenticated = false;
                  outbound = connectRunnerPrpIngress({
                    authority,
                    endpoint: ingressTransport.ingress,
                    onStateChange: (state, failureCode) => {
                      void effectiveOnLog?.(
                        "stderr",
                        `[paperclip-runner] transport mode=${ingressTransport.mode} state=${state}${failureCode ? ` failure=${failureCode}` : ""}\n`,
                      );
                      // A loss belongs to THIS connection only after it authenticated: a replacement registration's
                      // startup retries never borrow an earlier connection's state.
                      if (state === "authenticated") registrationAuthenticated = true;
                      if (registrationGeneration !== latestRegistration) return; // retired by a newer registration
                      if (state === "authenticated" || ((state === "reconnecting" || state === "failed") && registrationAuthenticated))
                        input.onTransportState?.(state, failureCode);
                    },
                    // Fork: name a shut-out in the run log, so a slow start is not mistaken for a slow sandbox.
                    onDialRefused: ({ httpStatus, refusals, redialInMs }) => {
                      void effectiveOnLog?.(
                        "stderr",
                        `[paperclip-runner] transport mode=${ingressTransport.mode} dial_refused http_status=${httpStatus ?? "none"} refusals=${refusals} redial_in_ms=${redialInMs ?? "none"}\n`,
                      );
                    },
                    // The episode starts at the authenticated loss itself, before any redial.
                    onConnectionLost: failureCode => {
                      if (registrationGeneration === latestRegistration && registrationAuthenticated)
                        input.onTransportState?.("reconnecting", failureCode);
                    },
                  });
                  const { ready, failure: lost } = outbound;
                  void ready.then(() => Promise.resolve(lost).catch(connectionLost), () => undefined);
                },
                { parentName: "runner.session.startup" },
              );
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
                  markReattachAuthenticated(effectiveRunId);
                  await input.processIdentityReady;
                },
                { parentName: "runner.session.startup" },
              );
            },
            failure,
            startupFailureCode: "runner_ingress_unavailable" as const,
            checkpoint: effectiveCheckpoint,
            quiesce: () => { outbound?.quiesce(); },
            // The fork wraps this return in timing.measure (to attach retireRunner), so it is not contextually typed.
            release: async (reason?: "detach") => {
              if (!released) {
                released = true;
                if (ingressTransport.mode === "ssh_tunnel") {
                  activeSshRegistrations = Math.max(0, activeSshRegistrations - 1);
                  if (activeSshRegistrations === 0 && reason !== "detach") {
                    activeSshRemotePort = input.sshRunnerRemotePort ?? null;
                  }
                }
              }
              if (outbound) await outbound.close();
              else await transport.ingress.close();
            },
          };
        },
      ).catch(failRegistration);
      return retireRunner ? Object.assign(registration, { retireRunner }) : registration;
    },
  };
}
