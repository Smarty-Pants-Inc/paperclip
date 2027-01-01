import { createHash, randomBytes, randomUUID, timingSafeEqual } from "node:crypto";
import { createServer } from "node:http";
import { setTimeout as delay } from "node:timers/promises";
import {
  cleanupGitHubOperationLaunchers,
  adapterExecutionTargetEnablesSandboxDuplexBridge,
  adapterExecutionTargetDuplexObservabilityRecorder,
  fenceAdapterExecutionTarget,
  githubOperationLauncherDirectory,
  prepareGitHubOperationLaunchers,
  removeFailedPaperclipBridgeStarts,
  runAdapterExecutionTargetProcess,
  startAdapterExecutionTargetPaperclipBridge,
} from "@paperclipai/adapter-utils/execution-target";
import { githubBrokerEnvironment } from "@paperclipai/adapter-utils/github-launcher";
import { gitHubRepositoryHint } from "../git-credentials.js";
import { logger } from "../../middleware/logger.js"; // Fork: the count of credential requests.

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
// until one passes, and then the broker is published again. A bridge that does
// not start is started again with the same delays; until then launchers run
// without managed access.
const RECHECK_DELAYS_MS = [5_000, 10_000, 20_000, 30_000, 60_000];
const RECHECKS_BEFORE_ANONYMOUS = 3;
const FIRST_CHECK_TIMEOUT_MS = 10_000;
const RECHECK_TIMEOUT_MS = 25_000;
/** Fork: how long a run's start waits for the queue its session's last run left. A request in it is given up by then. */
const QUEUE_CLEAR_MAX_MS = 35_000;

/** One bounded line of an error for the run log, without a word long enough to be a token. */
function errorLine(error: unknown): string {
  const text = (error instanceof Error ? error.message : String(error)).replace(/\s+/g, " ").trim().replace(/[A-Za-z0-9_-]{32,}/g, "[…]");
  return text.length > 400 ? `${text.slice(0, 200)} … ${text.slice(-200)}` : text;
}

/** A process-lifetime transport, with authority only while its controller owns a run.
 * No run token or GitHub credential is stored in the provider's environment/files.
 * The resolver still checks the active run and current identity/grants per operation.
 */
export async function createNativeGitHubAccess(input: {
  scope: Omit<Binding, "runId">;
  target: LauncherInput["target"];
  cwd: string;
  env: NodeJS.ProcessEnv;
  resolveCredentials: (binding: Binding & { repository?: string }) => Promise<unknown>;
  onLog?: (stream: "stdout" | "stderr", chunk: string) => Promise<void>;
  launcherKey?: string;
  /** Times one part of the setup. Diagnostic only: it must return what the work returns. */
  time?: <T>(step: NativeGitHubAccessStep, work: () => Promise<T>) => Promise<T>;
  /** Return once the bridge has started and the launchers are staged, and check
   * the bridge behind the caller. Until that check passes, the listener serves
   * no credential: a launcher is told to retry (503). A bridge that does not
   * start or does not pass is tried again until the session stops; meanwhile the
   * launchers are published without a broker. */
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
  let credentialRequests = 0; // Fork: of the active run.
  let stopped = false;
  let ready = true;
  // False only while a deferred transport check has not passed.
  let verified = true;
  let verification: Promise<void> | undefined;
  // Ends a wait between deferred checks when the session stops.
  const stopWaits = new AbortController();
  let stopping: Promise<void> | undefined;
  // Fork: a session whose run has ended does not ask its sandbox for requests: each call wakes the sandbox and undoes
  // its stop. Nothing is torn down, so the session's next run takes the same bridge up again.
  let paused = false;
  let endPause: (() => void) | undefined;
  const pauseEnds = async () => {
    while (paused && !stopped) await new Promise<void>(resolve => { endPause = resolve; });
  };
  // What works on the bridge behind the session sends the sandbox nothing while the session is paused, closed or lost to
  // another controller. A bridge that has started has its own pause and stop.
  const quiet = () => paused || stopped;
  const fencedTarget = fenceAdapterExecutionTarget(input.target, quiet);
  const pause = () => { paused = true; bridge?.pause?.(); };
  const resume = async (options?: { refuseQueued?: boolean }) => {
    paused = false;
    endPause?.();
    await bridge?.resume?.(options);
  };
  // What the run before left in the queue after its end was asked for that run's person. It is refused before the next run begins.
  let queueCleared: Promise<void> = Promise.resolve();
  let bridge: Awaited<ReturnType<typeof startAdapterExecutionTargetPaperclipBridge>> = null;
  // Each start after a failed one has its own directory in the box, numbered: a command of
  // the failed start can still run there after the host stopped waiting for it.
  let failedStarts = 0;
  let startFailure = "";
  /** No bridge of this session may be in use. */
  const removeFailedStarts = (target: typeof input.target) =>
    removeFailedPaperclipBridgeStarts({ target, runtimeRootDir: githubOperationLauncherDirectory(location), numbered: true });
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
    credentialRequests += 1; // Fork: see `activate`.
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
    stopWaits.abort();
    endPause?.();
    server.closeAllConnections();
    // A deferred check may still own the bridge; let it settle before cleanup.
    await verification?.catch(() => undefined);
    const removeLaunchers = !options.preserveLaunchers && launcherOwners.get(launcherDirectory) === launcherOwner;
    if (removeLaunchers) launcherOwners.delete(launcherDirectory);
    const results = await Promise.allSettled([
      stopBridge(),
      new Promise<void>(resolve => server.close(() => resolve())),
      ...(launcherLocation !== location ? [cleanupGitHubOperationLaunchers(location)] : []),
      ...(removeLaunchers ? [cleanupGitHubOperationLaunchers(launcherLocation)] : []),
    ]);
    // Fork: with the bridge stopped, its own numbered directory goes too, and what a failed start's command wrote late.
    const startsRemoved = failedStarts === 0 || await removeFailedStarts(input.target).then(() => true, () => false);
    if (!startsRemoved || results.some(result => result.status === "rejected")) {
      await input.onLog?.("stderr", "[paperclip] GitHub session cleanup incomplete.\n").catch(() => undefined);
    }
  })();
  let abandoned = false;
  const abandonBridge = () => bridge?.abandon ? bridge.abandon() : stopBridge();
  /** Another controller has the run, and with it the sandbox: end on this side only. A later `stop` adds nothing. */
  const abandon = () => stopping ??= (async () => {
    abandoned = true;
    stopped = true;
    active = null;
    stopWaits.abort();
    endPause?.();
    server.closeAllConnections();
    if (launcherOwners.get(launcherDirectory) === launcherOwner) launcherOwners.delete(launcherDirectory);
    await Promise.allSettled([
      abandonBridge(),
      new Promise<void>(resolve => server.close(() => resolve())),
    ]);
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
      const startedAt = Date.now();
      const bridgeRunId = failedStarts === 0 ? location.runId : `${location.runId}-${failedStarts}`;
      let step = "prepare the start", started = false;
      try {
        bridge = await time("github_access_bridge", () => startBridge({
          runId: bridgeRunId,
          target: fenceAdapterExecutionTarget(input.target, () => !started && quiet()),
          runtimeRootDir: input.target?.kind === "remote"
            ? githubOperationLauncherDirectory({ runId: bridgeRunId, target: input.target })
            : null,
          adapterKey: "native-github",
          hostApiToken: token,
          hostApiUrl: url,
          enableSandboxDuplexBridge,
          duplexObservabilityRecorder: adapterExecutionTargetDuplexObservabilityRecorder(input.target),
          onLog: input.onLog,
          beforeStep: next => { step = next; },
        }));
        started = true;
      } catch (error) {
        if (input.target?.kind === "remote") failedStarts += 1;
        // Name the cause once: nothing else records why a start failed.
        const failure = `"${step}": ${errorLine(error)}`;
        if (!quiet() && failure !== startFailure) {
          startFailure = failure;
          await input.onLog?.("stderr", `[paperclip] GitHub bridge did not start, after ${Date.now() - startedAt} ms at ${failure}\n`).catch(() => undefined);
        }
        throw error;
      }
      if (input.target?.kind === "remote" && !bridge) {
        throw new Error("GitHub session requires a remote callback bridge");
      }
      if (paused) bridge?.pause?.();
      if (abandoned) await abandonBridge();
      return bridge;
    };
    const checkTransport = async (started: NonNullable<typeof bridge>, timeoutMs = FIRST_CHECK_TIMEOUT_MS) => {
      if (quiet()) throw new Error("GitHub session is paused or closed");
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
        ...launcherLocation, target: fencedTarget, cwd: input.cwd, ...(input.target?.kind === "remote" ? { broker } : {}),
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
        credentialRequests = 0;
        if (paused) queueCleared = Promise.race([resume({ refuseQueued: true }),
          delay(QUEUE_CLEAR_MAX_MS, undefined, { ref: false })]);
        return () => {
          if (active !== owner) return;
          active = null;
          // Fork: each request of a `gh` or `git` command is several calls to the sandbox provider, so a script that asks in a loop shows here.
          if (credentialRequests > 0) logger.info({ runId: owner.runId, agentId: owner.agentId, credentialRequests }, "GitHub credentials that a run's commands asked for");
        };
      },
      /** Resolves when a request of the run just activated is served. Await it before that run's agent works. */
      get queueCleared() { return queueCleared; },
      pause,
      resume,
      stop,
      abandon,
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
          stageLaunchers(candidateBroker),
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
    let startFailed = false;
    try {
      await startTransport(duplexRequested);
    } catch {
      // GitHub remains optional: the session starts now, and the bridge is started again behind it.
      startFailed = true;
      ready = false;
      await input.onLog?.("stderr", "[paperclip] GitHub runtime transport unavailable; continuing without managed GitHub access until the bridge starts.\n").catch(() => undefined);
    }
    const broker = currentBroker();
    const first = bridge;
    // Refuse credentials before the launchers can name this unchecked bridge.
    if (first || startFailed) verified = false;
    const staging = stageLaunchers(broker);
    let duplexFailed = false;
    // One check of the current bridge. A failed HTTP/2 check moves to the file
    // bridge, which is checked at once; any other failure keeps the bridge for
    // the next check. False when the check failed.
    const checkPasses = async (attempt: () => Promise<void>) => {
      try {
        await attempt();
        return true;
      } catch {
        if (quiet() || !duplexRequested || bridge?.env.PAPERCLIP_API_BRIDGE_MODE !== "http2_v1") return false;
        // Only the inactive readiness probe can have crossed this bridge.
        // Replacing it cannot replay an agent command or change its identity.
        duplexFailed = true;
        try {
          await stopBridge();
          await input.onLog?.("stderr", "[paperclip] GitHub HTTP/2 startup check failed; retrying with the file bridge.\n").catch(() => undefined);
          await startCheckedBridge(false);
          return bridge !== null;
        } catch {
          return false;
        }
      }
    };
    // A later attempt: start a bridge when none is left, then check it.
    const transportPasses = async () => {
      if (!bridge) {
        try {
          if (failedStarts > 0) await removeFailedStarts(fencedTarget);
          await startTransport(duplexRequested && !duplexFailed);
        } catch {
          return false;
        }
      }
      const current = bridge;
      if (!current || stopped) return false;
      return await checkPasses(() => checkTransport(current, RECHECK_TIMEOUT_MS));
    };
    if (first || startFailed) {
      verification = (async () => {
        let passed = first !== null && await checkPasses(() => checkTransport(first));
        // Never publish a settled broker under the first staging.
        await staging.catch(() => undefined);
        let published: typeof broker | null = broker;
        // Remote launchers read broker.json on every request, so a replacement bridge, or a broker withheld while
        // unchecked, is published before it serves. False when the sandbox did not take it: what it has then is unknown.
        const publish = async () => {
          const next = currentBroker();
          if (launcherOwners.get(launcherDirectory) !== launcherOwner) return true;
          if (published?.url === next.url && published.token === next.token) return true;
          published = null;
          try { await stageLaunchers(next); } catch { return false; }
          published = next;
          return true;
        };
        let anonymous = startFailed;
        for (let failed = 1; ; failed++) {
          // Fork: a paused bridge answers no check, and a check is a call too.
          await pauseEnds();
          if (stopped) return;
          if (passed) {
            ready = true;
            if (await publish()) break;
          }
          if ((failed >= RECHECKS_BEFORE_ANONYMOUS || !bridge) && !anonymous) {
            // Let commands run without managed access instead of waiting, and keep checking.
            ready = false;
            anonymous = await publish();
            if (anonymous) await input.onLog?.("stderr", "[paperclip] GitHub runtime transport unavailable; continuing without managed GitHub access until a new check passes.\n").catch(() => undefined);
          }
          if (anonymous) ready = false;
          const waited = await delay(RECHECK_DELAYS_MS[Math.min(failed - 1, RECHECK_DELAYS_MS.length - 1)], true, { signal: stopWaits.signal })
            .catch(() => false);
          await pauseEnds();
          if (!waited || stopped) continue;
          passed = await transportPasses();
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
