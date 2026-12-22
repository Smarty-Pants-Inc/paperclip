import { createHash, randomBytes, randomUUID, timingSafeEqual } from "node:crypto";
import { createServer } from "node:http";
import { setTimeout as delay } from "node:timers/promises";
import {
  cleanupGitHubOperationLaunchers,
  adapterExecutionTargetEnablesSandboxDuplexBridge,
  adapterExecutionTargetDuplexObservabilityRecorder,
  githubOperationLauncherDirectory,
  prepareGitHubOperationLaunchers,
  runAdapterExecutionTargetProcess,
  startAdapterExecutionTargetPaperclipBridge,
} from "@paperclipai/adapter-utils/execution-target";
import { githubBrokerEnvironment } from "@paperclipai/adapter-utils/github-launcher";
import { gitHubRepositoryHint } from "../git-credentials.js";
// Fork: re-evaluate lazy GitHub transport when a run identity or grant changes.
import { subscribeGitHubGrantActivated, subscribeRunIdentityAccepted } from "../github-access-identity-events.js";

type Binding = { companyId: string; agentId: string; issueId: string; runId: string };
type LauncherInput = Parameters<typeof prepareGitHubOperationLaunchers>[0];
/** The parts of the setup, timed one by one (bridge start, its check, launcher files). */
export type NativeGitHubAccessStep = "github_access_bridge" | "github_access_probe" | "github_access_launchers";
export type NativeGitHubAccess = Awaited<ReturnType<typeof createNativeGitHubAccess>>;

const launcherOwners = new Map<string, symbol>();

// A deferred check that fails is repeated while the session lives, so one slow
// check does not cost the rest of the run its GitHub access. After a server
// restart every live run is adopted at once and each command a controller sends
// to a box is slow: the file bridge's round trip can pass the first check's
// 10 s. Repeated checks wait longer. Until a check passes, launchers wait (503);
// after RECHECKS_BEFORE_ANONYMOUS failed checks they run without managed access
// until one passes, and then the broker is published again.
const RECHECK_DELAYS_MS = [5_000, 10_000, 20_000, 30_000, 60_000];
const RECHECKS_BEFORE_ANONYMOUS = 3;
const FIRST_CHECK_TIMEOUT_MS = 10_000;
const RECHECK_TIMEOUT_MS = 25_000;

/** A process-lifetime transport, with authority only while its controller owns a run.
 * No run token or GitHub credential is stored in the provider's environment/files.
 * The resolver still checks the active run and current identity/grants per operation.
 */
export async function createNativeGitHubAccess(input: {
  scope: Omit<Binding, "runId"> & { runId?: string };
  target: LauncherInput["target"];
  cwd: string;
  env: NodeJS.ProcessEnv;
  resolveCredentials: (binding: Binding & { repository?: string }) => Promise<unknown>;
  /** Presence check for starting the bridge transport: any live managed grant counts. */
  hasLiveGitHubGrant?: (binding: Binding, responsibleUserId?: string | null) => Promise<boolean>;
  onLog?: (stream: "stdout" | "stderr", chunk: string) => Promise<void>;
  launcherKey?: string;
  /** Times one part of the setup. Diagnostic only: it must return what the work returns. */
  time?: <T>(step: NativeGitHubAccessStep, work: () => Promise<T>) => Promise<T>;
  /** Return once the bridge has started and the launchers are staged, and check
   * the bridge behind the caller. Until that check passes, the listener serves
   * no credential: a launcher is told to retry (503). A failed check ends as it
   * does when awaited: the launchers are published without a broker. */
  deferTransportCheck?: boolean;
}, startBridge = startAdapterExecutionTargetPaperclipBridge, deps: {
  prepareLaunchers?: typeof prepareGitHubOperationLaunchers;
  runProcess?: typeof runAdapterExecutionTargetProcess;
} = {}) {
  const prepareLaunchers = deps.prepareLaunchers ?? prepareGitHubOperationLaunchers;
  const runProcess = deps.runProcess ?? runAdapterExecutionTargetProcess;
  const time = input.time ?? (<T>(_step: NativeGitHubAccessStep, work: () => Promise<T>) => work());
  const duplexRequested = adapterExecutionTargetEnablesSandboxDuplexBridge(input.target);
  const token = randomBytes(32).toString("hex");
  const location = { runId: `native-session-${randomUUID()}`, target: input.target };
  const launcherLocation = input.launcherKey === undefined ? location : {
    runId: `native-github-${createHash("sha256").update(input.launcherKey).digest("hex").slice(0, 32)}`,
    target: input.target,
  };
  const launcherDirectory = githubOperationLauncherDirectory(launcherLocation);
  const launcherOwner = Symbol("GitHub launcher owner");
  let active: Binding | null = null;
  let stopped = false;
  let ready = true;
  // False only while a deferred transport check has not passed.
  let verified = true;
  let verification: Promise<void> | undefined;
  // Ends a wait between deferred checks when the session stops.
  const stopWaits = new AbortController();
  let stopping: Promise<void> | undefined;
  let bridge: Awaited<ReturnType<typeof startAdapterExecutionTargetPaperclipBridge>> = null;
  let unsubscribeIdentityAccepted: (() => void) | undefined;
  let unsubscribeGrantActivated: (() => void) | undefined;
  let reconcileTransport: ((responsibleUserId?: string | null) => Promise<void>) | undefined;
  let lazyTransport: Promise<void> | undefined;
  const stopBridge = async () => {
    bridge?.markOrderlyCompletion?.();
    await bridge?.stop();
    bridge = null;
  };
  const server = createServer(async (req, res) => {
    res.setHeader("Cache-Control", "no-store");
    res.setHeader("Content-Type", "application/json");
    req.resume();
    const reply = (status: number, body: unknown) => {
      res.writeHead(status);
      res.end(JSON.stringify(body));
    };
    const bearer = req.headers.authorization ?? "";
    const expected = `Bearer ${token}`;
    if (req.headers.origin || req.headers.cookie || req.headers["sec-fetch-site"] ||
        Buffer.byteLength(bearer) !== Buffer.byteLength(expected) ||
        !timingSafeEqual(Buffer.from(bearer), Buffer.from(expected))) {
      reply(403, { error: "GitHub session authentication required" });
      return;
    }
    if (req.method !== "POST" || req.url !== "/runtime-tools/github/credentials") {
      reply(404, { error: "Unknown GitHub session operation" });
      return;
    }
    if (!verified) {
      // The transport check is still running, or it failed. Only launchers send
      // the capability header, and they retry a 503 and read broker.json again.
      // The check itself must see the answer of a session with no active run.
      if (req.headers["x-paperclip-github-capability"] !== undefined) reply(503, { error: "GitHub session transport is not verified" });
      else reply(403, { error: "No active GitHub run" });
      return;
    }
    const binding = active;
    if (!binding || stopped) {
      reply(403, { error: "No active GitHub run" });
      return;
    }
    try {
      // Bind at receipt; body/headers cannot select a run or responsible user.
      const requested = req.headers["x-paperclip-github-repository"];
      const repository = typeof requested === "string" ? gitHubRepositoryHint(requested, true) : undefined;
      if (requested !== undefined && !repository) {
        reply(403, { error: "Invalid GitHub repository hint" });
        return;
      }
      const result = await input.resolveCredentials({ ...binding, ...(repository ? { repository } : {}) });
      if (active !== binding || stopped) {
        reply(403, { error: "GitHub run ended during credential acquisition" });
        return;
      }
      reply(200, result);
    } catch (error) {
      const status = (error as { status?: number })?.status;
      // Never leak secret-store/provider errors. Preserve steering's retry signal.
      reply(status === 409 ? 409 : status === 403 ? 403 : 503,
        { error: "GitHub credentials unavailable" });
    }
  });
  server.requestTimeout = 15_000;
  server.headersTimeout = 10_000;
  const stop = (options: { preserveLaunchers?: boolean } = {}) => stopping ??= (async () => {
    stopped = true;
    active = null;
    unsubscribeIdentityAccepted?.();
    unsubscribeIdentityAccepted = undefined;
    unsubscribeGrantActivated?.();
    unsubscribeGrantActivated = undefined;
    stopWaits.abort();
    server.closeAllConnections();
    // A deferred check or lazy start may still own the bridge; let it settle before cleanup.
    await verification?.catch(() => undefined);
    await lazyTransport?.catch(() => undefined);
    const removeLaunchers = !options.preserveLaunchers && launcherOwners.get(launcherDirectory) === launcherOwner;
    if (removeLaunchers) launcherOwners.delete(launcherDirectory);
    const results = await Promise.allSettled([
      stopBridge(),
      new Promise<void>(resolve => server.close(() => resolve())),
      ...(launcherLocation !== location ? [cleanupGitHubOperationLaunchers(location)] : []),
      ...(removeLaunchers ? [cleanupGitHubOperationLaunchers(launcherLocation)] : []),
    ]);
    if (results.some(result => result.status === "rejected")) {
      await input.onLog?.("stderr", "[paperclip] GitHub session cleanup incomplete.\n").catch(() => undefined);
    }
  })();
  try {
    await new Promise<void>((resolve, reject) => {
      server.once("error", reject);
      server.listen(0, "127.0.0.1", () => { server.off("error", reject); resolve(); });
    });
    const address = server.address();
    if (!address || typeof address === "string") throw new Error("GitHub broker did not listen");
    const url = `http://127.0.0.1:${address.port}`;
    const startTransport = async (enableSandboxDuplexBridge: boolean) => {
      bridge = await time("github_access_bridge", () => startBridge({
        ...location,
        runtimeRootDir: input.target?.kind === "remote"
          ? githubOperationLauncherDirectory(location)
          : null,
        adapterKey: "native-github",
        hostApiToken: token,
        hostApiUrl: url,
        enableSandboxDuplexBridge,
        duplexObservabilityRecorder: adapterExecutionTargetDuplexObservabilityRecorder(input.target),
        onLog: input.onLog,
      }));
      if (input.target?.kind === "remote" && !bridge) {
        throw new Error("GitHub session requires a remote callback bridge");
      }
      return bridge;
    };
    const checkTransport = async (started: NonNullable<typeof bridge>, timeoutMs = FIRST_CHECK_TIMEOUT_MS) => {
      // A gateway greeting does not prove that HTTP/2 can carry a request.
      // Probe from the execution target before publishing its endpoint. No run
      // is active yet, so this checks transport/authentication without acquiring
      // a GitHub credential or performing any provider operation.
      // The file bridge answers from a queue the host polls: say that a request
      // is coming, so this check does not wait out the poll interval.
      const probeAnswered = started.expectRequest?.();
      const probe = await time("github_access_probe", () => runProcess(location.runId, input.target, "node", ["-e", `
        (async () => {
          const response = await fetch(process.env.PAPERCLIP_API_URL + '/runtime-tools/github/credentials', {
            method: 'POST', redirect: 'error', signal: AbortSignal.timeout(${timeoutMs}),
            headers: { authorization: 'Bearer ' + process.env.PAPERCLIP_API_KEY, 'content-type': 'application/json' },
            body: '{}',
          });
          const body = await response.json();
          if (response.status !== 403 || body.error !== 'No active GitHub run') process.exitCode = 1;
        })().catch(() => { process.exitCode = 1; });
      `], { cwd: input.cwd, env: started.env, timeoutSec: Math.ceil(timeoutMs / 1000) + 5, graceSec: 1, onLog: async () => {} })
        .finally(() => probeAnswered?.()));
      if (probe.exitCode !== 0 || probe.timedOut || started.readRunDisposition?.().failed) {
        throw new Error("GitHub session transport verification failed");
      }
    };
    const stageLaunchers = (broker: { url: string; token: string }) => {
      launcherOwners.set(launcherDirectory, launcherOwner);
      return time("github_access_launchers", () => prepareLaunchers({
        ...launcherLocation, cwd: input.cwd, ...(input.target?.kind === "remote" ? { broker } : {}),
        env: {
          ...githubBrokerEnvironment({ PATH: input.env.PATH }, broker),
          // Never retain an old run's bridge authentication override.
          PAPERCLIP_GITHUB_BRIDGE_TOKEN: broker.token,
        },
      }));
    };
    const currentBroker = () => ({
      url: ready ? bridge?.env.PAPERCLIP_API_URL ?? url : "",
      token: ready ? bridge?.env.PAPERCLIP_API_KEY ?? token : "",
    });
    const handle = (env: Awaited<ReturnType<typeof stageLaunchers>>) => ({
      env,
      get ready() { return ready && !stopped && bridge?.readRunDisposition?.().failed !== true; },
      duplexRequested,
      activate(binding: Binding) {
        if (stopped || active) throw new Error("GitHub session is closed or busy");
        if (binding.companyId !== input.scope.companyId || binding.agentId !== input.scope.agentId ||
            binding.issueId !== input.scope.issueId) throw new Error("GitHub session scope mismatch");
        const owner = { ...binding };
        active = owner;
        if (input.target?.kind === "remote" && input.hasLiveGitHubGrant) {
          unsubscribeIdentityAccepted?.();
          unsubscribeIdentityAccepted = subscribeRunIdentityAccepted(binding.runId, (event) => {
            void reconcileTransport?.(event.responsibleUserId).catch(() => undefined);
          });
          unsubscribeGrantActivated?.();
          if (reconcileTransport) {
            unsubscribeGrantActivated = subscribeGitHubGrantActivated(input.scope.companyId, () => {
              void reconcileTransport?.().catch(() => undefined);
            });
          }
          // A reused session may move to a run whose grant appeared since session creation.
          void reconcileTransport?.().catch(() => undefined);
        }
        return () => {
          if (active === owner) active = null;
          unsubscribeIdentityAccepted?.();
          unsubscribeIdentityAccepted = undefined;
          unsubscribeGrantActivated?.();
          unsubscribeGrantActivated = undefined;
        };
      },
      stop,
    });
    const giveUpTransport = async () => {
      // GitHub remains optional. Stage anonymous wrappers for this session;
      // the supervisor retries transport setup on the next run.
      ready = false;
      // Stop an unverified transport now, including its remote queue polling.
      // Retain ownership if cleanup throws so the outer teardown can retry it.
      await stopBridge();
      await new Promise<void>(resolve => server.close(() => resolve()));
      await input.onLog?.("stderr", "[paperclip] GitHub runtime transport unavailable; continuing without managed GitHub access.\n").catch(() => undefined);
    };

    const initialBinding = { ...input.scope, runId: input.scope.runId ?? "" } as Binding;
    let grantLive = true;
    let stagedWhileCheckingPresence: Promise<Awaited<ReturnType<typeof stageLaunchers>>> | undefined;
    if (input.target?.kind === "remote" && input.hasLiveGitHubGrant) {
      // Fork: overlap the presence query with launcher staging instead of adding its latency to transport setup.
      const presence = input.hasLiveGitHubGrant(initialBinding).catch(() => true);
      stagedWhileCheckingPresence = stageLaunchers({ url: "", token: "" });
      stagedWhileCheckingPresence.catch(() => undefined);
      grantLive = await presence;
    }
    if (!grantLive) {
      // No live grant: keep the host listener and staged launcher isolation, but do not start
      // the sandbox bridge transport or poll its queue. A credential request or an accepted
      // steering identity or grant activation that brings a live grant starts the transport.
      const staged = await stagedWhileCheckingPresence!;
      reconcileTransport = async (responsibleUserId) => {
        if (stopped || bridge) return;
        if (lazyTransport) return lazyTransport;
        lazyTransport = (async () => {
          const binding = active ?? initialBinding;
          const live = await input.hasLiveGitHubGrant!(binding, responsibleUserId).catch(() => false);
          if (!live || stopped || bridge) return;
          // Until the lazy transport passes its check, the listener serves no credential.
          verified = false;
          let started: Awaited<ReturnType<typeof startTransport>> = null;
          // Fork: read the bridge startTransport just set through a getter, as the eager path does (currentBridge), so its
          // mode decides the file-bridge fallback; the guard above narrows the variable itself to null.
          const startedBridge = () => bridge;
          try {
            started = await (async () => {
              const next = await startTransport(duplexRequested);
              if (next) await checkTransport(next);
              return next;
            })();
          } catch (error) {
            if (stopped || !duplexRequested || startedBridge()?.env.PAPERCLIP_API_BRIDGE_MODE !== "http2_v1") throw error;
            await stopBridge();
            started = await (async () => {
              const next = await startTransport(false);
              if (next) await checkTransport(next);
              return next;
            })();
          }
          if (!started || stopped) {
            await stopBridge();
            return;
          }
          if (!ready) {
            await stopBridge();
            return;
          }
          verified = true;
          await stageLaunchers({
            url: started.env.PAPERCLIP_API_URL ?? url,
            token: started.env.PAPERCLIP_API_KEY ?? token,
          });
        })().catch(async (error) => {
          verified = false;
          await input.onLog?.("stderr", "[paperclip] GitHub runtime transport unavailable; continuing without managed GitHub access.\n").catch(() => undefined);
          await stopBridge().catch(() => undefined);
          throw error;
        }).finally(() => { lazyTransport = undefined; });
        return lazyTransport;
      };
      return handle(staged);
    }
    // A granted run may stage the winning broker while it is still starting,
    // after the anonymous staging overlapped the presence check has drained.
    const stageAfterPresence = async (broker: { url: string; token: string }) => {
      if (stagedWhileCheckingPresence) await stagedWhileCheckingPresence.catch(() => undefined);
      return stageLaunchers(broker);
    };
    if (!input.deferTransportCheck) {
      // Awaited check (upstream): probe the bridge in parallel with launcher
      // staging before publishing the endpoint. Promise.allSettled ensures
      // launcher staging drains before any retry or anonymous overwrite.
      const startVerifiedBridge = async (enableSandboxDuplexBridge: boolean): Promise<{
        bridge: Awaited<ReturnType<typeof startAdapterExecutionTargetPaperclipBridge>>;
        env: Awaited<ReturnType<typeof stageLaunchers>> | null;
        launcherError?: unknown;
      }> => {
        const started = await startTransport(enableSandboxDuplexBridge);
        if (!started) return { bridge: null, env: null };
        const candidateBroker = {
          url: started.env.PAPERCLIP_API_URL ?? url,
          token: started.env.PAPERCLIP_API_KEY ?? token,
        };
        const [probeResult, launchersResult] = await Promise.allSettled([
          checkTransport(started),
          stageAfterPresence(candidateBroker),
        ]);
        if (probeResult.status === "rejected") throw probeResult.reason;
        if (launchersResult.status === "rejected") {
          return { bridge: started, env: null, launcherError: launchersResult.reason };
        }
        return { bridge: started, env: launchersResult.value };
      };
      let stagedEnv: Awaited<ReturnType<typeof stageLaunchers>> | null = null;
      let launcherError: unknown = undefined;
      const currentBridge = () => bridge;
      try {
        let checked: Awaited<ReturnType<typeof startVerifiedBridge>>;
        try {
          checked = await startVerifiedBridge(duplexRequested);
        } catch (error) {
          if (stopped || !duplexRequested || currentBridge()?.env.PAPERCLIP_API_BRIDGE_MODE !== "http2_v1") throw error;
          // Only the inactive readiness probe can have crossed this bridge.
          // Replacing it cannot replay an agent command or change its identity.
          await stopBridge();
          await input.onLog?.("stderr", "[paperclip] GitHub HTTP/2 startup check failed; retrying with the file bridge.\n").catch(() => undefined);
          checked = await startVerifiedBridge(false);
        }
        bridge = checked.bridge;
        stagedEnv = checked.env;
        launcherError = checked.launcherError;
      } catch {
        stagedEnv = null;
        await giveUpTransport();
      }
      if (launcherError !== undefined) throw launcherError;
      return handle(stagedEnv ?? await stageLaunchers(currentBroker()));
    }

    // Deferred check (fork): return once the bridge has started and the
    // launchers are staged, and check the bridge behind the caller.
    const startCheckedBridge = async (enableSandboxDuplexBridge: boolean) => {
      const started = await startTransport(enableSandboxDuplexBridge);
      if (started) await checkTransport(started);
      return started;
    };
    // One attempt, then the file bridge for a failed HTTP/2 one, then no managed access.
    const settleTransport = async (attempt: () => Promise<unknown>) => {
      try {
        try {
          await attempt();
        } catch (error) {
          if (stopped || !duplexRequested || bridge?.env.PAPERCLIP_API_BRIDGE_MODE !== "http2_v1") throw error;
          // Only the inactive readiness probe can have crossed this bridge.
          // Replacing it cannot replay an agent command or change its identity.
          await stopBridge();
          await input.onLog?.("stderr", "[paperclip] GitHub HTTP/2 startup check failed; retrying with the file bridge.\n").catch(() => undefined);
          bridge = await startCheckedBridge(false);
        }
      } catch {
        await giveUpTransport();
      }
    };
    const deferred: { check?: () => Promise<void> } = {};
    await settleTransport(async () => {
      const started = await startTransport(duplexRequested);
      if (started) deferred.check = () => checkTransport(started);
    });
    const broker = currentBroker();
    const check = deferred.check;
    // Refuse credentials before the launchers can name this unchecked bridge.
    if (check) verified = false;
    const staging = stageAfterPresence(broker);
    // One check of the current bridge. A failed HTTP/2 check moves to the file
    // bridge, which is checked at once; any other failure keeps the bridge for
    // the next check. False when the check failed or no bridge is left.
    const checkPasses = async (attempt: () => Promise<void>) => {
      try {
        await attempt();
        return true;
      } catch {
        if (stopped || !duplexRequested || bridge?.env.PAPERCLIP_API_BRIDGE_MODE !== "http2_v1") return false;
        // Only the inactive readiness probe can have crossed this bridge.
        // Replacing it cannot replay an agent command or change its identity.
        await stopBridge();
        await input.onLog?.("stderr", "[paperclip] GitHub HTTP/2 startup check failed; retrying with the file bridge.\n").catch(() => undefined);
        try {
          await startCheckedBridge(false);
          return bridge !== null;
        } catch {
          return false;
        }
      }
    };
    if (check) {
      verification = (async () => {
        let passed = await checkPasses(check);
        // Never publish a settled broker under the first staging.
        await staging.catch(() => undefined);
        let published = broker;
        const owned = () => launcherOwners.get(launcherDirectory) === launcherOwner;
        let anonymous = false;
        for (let failed = 1; !passed; failed++) {
          if (stopped) return;
          if (!bridge) {
            // No bridge is left to check: the session has no managed access.
            await giveUpTransport();
            if (owned()) await stageLaunchers(currentBroker());
            return;
          }
          if (failed === RECHECKS_BEFORE_ANONYMOUS && !anonymous) {
            // Let commands run without managed access instead of waiting, and keep checking.
            anonymous = true;
            ready = false;
            published = currentBroker();
            if (owned()) await stageLaunchers(published);
            await input.onLog?.("stderr", "[paperclip] GitHub runtime transport unavailable; continuing without managed GitHub access until a new check passes.\n").catch(() => undefined);
          }
          const waited = await delay(RECHECK_DELAYS_MS[Math.min(failed - 1, RECHECK_DELAYS_MS.length - 1)], true, { signal: stopWaits.signal })
            .catch(() => false);
          if (!waited || stopped || !bridge) continue;
          const current = bridge;
          passed = await checkPasses(() => checkTransport(current, RECHECK_TIMEOUT_MS));
        }
        if (stopped) return;
        ready = true;
        const settled = currentBroker();
        // A replacement bridge, or a broker withheld while unchecked: remote launchers
        // read broker.json on every request, so publish the settled broker before serving.
        if ((settled.url !== published.url || settled.token !== published.token) && owned()) {
          await stageLaunchers(settled);
        }
        if (stopped) return;
        verified = true;
        if (anonymous) {
          await input.onLog?.("stderr", "[paperclip] GitHub runtime transport check passed; managed GitHub access is back.\n").catch(() => undefined);
        }
      })().catch(async () => {
        ready = false;
        await input.onLog?.("stderr", "[paperclip] GitHub runtime transport unavailable; continuing without managed GitHub access.\n").catch(() => undefined);
      });
    }
    return handle(await staging);
  } catch (error) {
    await stop().catch(() => undefined);
    throw error;
  }
}
