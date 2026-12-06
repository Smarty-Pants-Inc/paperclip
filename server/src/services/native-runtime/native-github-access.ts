import { createHash, randomBytes, randomUUID, timingSafeEqual } from "node:crypto";
import { createServer } from "node:http";
import {
  cleanupGitHubOperationLaunchers,
  clearRemoteGitHubOperationBroker,
  DUPLEX_CHANNEL_LOST_ERROR_CODE,
  DUPLEX_CHANNEL_UNAVAILABLE_ERROR_CODE,
  duplexChannelFailureCode,
  adapterExecutionTargetEnablesSandboxDuplexBridge,
  adapterExecutionTargetDuplexObservabilityRecorder,
  githubOperationLauncherDirectory,
  prepareGitHubOperationLaunchers,
  runAdapterExecutionTargetProcess,
  startAdapterExecutionTargetPaperclipBridge,
} from "@paperclipai/adapter-utils/execution-target";
import { githubBrokerEnvironment } from "@paperclipai/adapter-utils/github-launcher";
import { gitHubRepositoryHint } from "../git-credentials.js";

type Binding = { companyId: string; agentId: string; issueId: string; runId: string };
type LauncherInput = Parameters<typeof prepareGitHubOperationLaunchers>[0];
/** The parts of the setup, timed one by one (bridge start, its check, launcher files). */
export type NativeGitHubAccessStep = "github_access_bridge" | "github_access_probe" | "github_access_launchers";
export type NativeGitHubAccess = Awaited<ReturnType<typeof createNativeGitHubAccess>>;

const launcherOwners = new Map<string, symbol>();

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
   * no credential: a launcher is told to retry (503). A failed check ends as it
   * does when awaited: the launchers are published without a broker. Strict
   * duplex startup must verify before returning launchers. */
  deferTransportCheck?: boolean;
}, startBridge = startAdapterExecutionTargetPaperclipBridge) {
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
  let withdrawal: Promise<void> | undefined;
  let stopping: Promise<void> | undefined;
  const failure = duplexRequested ? new AbortController() : undefined;
  let removeLossListener: (() => void) | undefined;
  let bridge: Awaited<ReturnType<typeof startAdapterExecutionTargetPaperclipBridge>> = null;
  const stopBridge = async () => {
    removeLossListener?.();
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
    const rejectLost = () => {
      if (!failure?.signal.aborted) return false;
      reply(503, { error: DUPLEX_CHANNEL_LOST_ERROR_CODE });
      return true;
    };
    if (rejectLost()) return;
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
      if (rejectLost()) return;
      if (active !== binding || stopped) {
        reply(403, { error: "GitHub run ended during credential acquisition" });
        return;
      }
      reply(200, result);
    } catch (error) {
      if (rejectLost()) return;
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
    server.closeAllConnections();
    // A deferred check may still own the bridge; let it settle before cleanup.
    await verification?.catch(() => undefined);
    const removeLaunchers = !options.preserveLaunchers && launcherOwners.get(launcherDirectory) === launcherOwner;
    if (removeLaunchers) launcherOwners.delete(launcherDirectory);
    const results = await Promise.allSettled([
      stopBridge(),
      new Promise<void>(resolve => server.close(() => resolve())),
      ...(launcherLocation !== location ? [cleanupGitHubOperationLaunchers(location)] : []),
      // Keep fail-closed shims if a lost bridge's runner is still being reaped.
      // A successor stages its own broker under the same file lock.
      ...(withdrawal ? [withdrawal] : []),
      ...(removeLaunchers && !failure?.signal.aborted ? [cleanupGitHubOperationLaunchers(launcherLocation)] : []),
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
    const startTransport = async () => {
      bridge = await time("github_access_bridge", () => startBridge({
        ...location,
        runtimeRootDir: input.target?.kind === "remote"
          ? githubOperationLauncherDirectory(location)
          : null,
        adapterKey: "native-github",
        hostApiToken: token,
        hostApiUrl: url,
        enableSandboxDuplexBridge: duplexRequested,
        requireSandboxDuplexBridge: duplexRequested,
        duplexObservabilityRecorder: adapterExecutionTargetDuplexObservabilityRecorder(input.target),
        onLog: input.onLog,
      }));
      if (duplexRequested && bridge?.env.PAPERCLIP_API_BRIDGE_MODE !== "http2_v1") {
        throw new Error(DUPLEX_CHANNEL_UNAVAILABLE_ERROR_CODE);
      }
      if (input.target?.kind === "remote" && !bridge) {
        throw new Error("GitHub session requires a remote callback bridge");
      }
      return bridge;
    };
    const checkTransport = async (started: NonNullable<typeof bridge>) => {
      // A gateway greeting does not prove that HTTP/2 can carry a request.
      // Probe from the execution target before publishing its endpoint. No run
      // is active yet, so this checks transport/authentication without acquiring
      // a GitHub credential or performing any provider operation.
      // The file bridge answers from a queue the host polls: say that a request
      // is coming, so this check does not wait out the poll interval.
      const probeAnswered = started.expectRequest?.();
      const probe = await time("github_access_probe", () => runAdapterExecutionTargetProcess(location.runId, input.target, "node", ["-e", `
        (async () => {
          const response = await fetch(process.env.PAPERCLIP_API_URL + '/runtime-tools/github/credentials', {
            method: 'POST', redirect: 'error', signal: AbortSignal.timeout(10000),
            headers: { authorization: 'Bearer ' + process.env.PAPERCLIP_API_KEY, 'content-type': 'application/json' },
            body: '{}',
          });
          const body = await response.json();
          if (response.status !== 403 || body.error !== 'No active GitHub run') process.exitCode = 1;
        })().catch(() => { process.exitCode = 1; });
      `], { cwd: input.cwd, env: started.env, timeoutSec: 15, graceSec: 1, onLog: async () => {} })
        .finally(() => probeAnswered?.()));
      if (probe.exitCode !== 0 || probe.timedOut || started.readRunDisposition?.().failed) {
        throw new Error("GitHub session transport verification failed");
      }
    };
    const settleTransport = async <T>(attempt: () => Promise<T>) => {
      try {
        return await attempt();
      } catch (error) {
        if (duplexRequested) {
          if (duplexChannelFailureCode(error) === DUPLEX_CHANNEL_UNAVAILABLE_ERROR_CODE) throw error;
          throw new Error(`${DUPLEX_CHANNEL_UNAVAILABLE_ERROR_CODE}: managed GitHub startup verification failed`);
        }
        // With duplex off, GitHub remains optional. Stage anonymous wrappers;
        // the supervisor retries transport setup on the next run.
        ready = false;
        // Stop an unverified transport now, including its remote queue polling.
        // Retain ownership if cleanup throws so the outer teardown can retry it.
        await stopBridge();
        await new Promise<void>(resolve => server.close(() => resolve()));
        await input.onLog?.("stderr", "[paperclip] GitHub runtime transport unavailable; continuing without managed GitHub access.\n").catch(() => undefined);
      }
    };
    const deferred: { check?: () => Promise<void> } = {};
    const started = await settleTransport(async () => {
      const started = await startTransport();
      if (!started) return;
      // A required bridge must verify before native admission can use it.
      if (input.deferTransportCheck && !duplexRequested) deferred.check = () => checkTransport(started);
      else await checkTransport(started);
      return started;
    });
    const currentBroker = () => ({
      url: ready ? bridge?.env.PAPERCLIP_API_URL ?? url : "",
      token: ready ? bridge?.env.PAPERCLIP_API_KEY ?? token : "",
    });
    const stageLaunchers = (broker: { url: string; token: string }) => time("github_access_launchers", () => prepareGitHubOperationLaunchers({
      ...launcherLocation, cwd: input.cwd, ...(input.target?.kind === "remote" ? { broker } : {}),
      requireDuplexBroker: duplexRequested,
      env: {
        ...githubBrokerEnvironment({ PATH: input.env.PATH }, broker),
        // Never retain an old run's bridge authentication override.
        PAPERCLIP_GITHUB_BRIDGE_TOKEN: broker.token,
      },
    }));
    if (failure && started?.readRunDisposition?.().failed) {
      throw new Error(`${DUPLEX_CHANNEL_UNAVAILABLE_ERROR_CODE}: channel lost during managed GitHub startup`);
    }
    const broker = currentBroker();
    launcherOwners.set(launcherDirectory, launcherOwner);
    const check = deferred.check;
    // Refuse credentials before the launchers can name this unchecked bridge.
    if (check) verified = false;
    const staging = stageLaunchers(broker);
    if (failure) {
      const onLoss = () => {
        if (stopped || failure.signal.aborted) return;
        ready = false;
        active = null;
        withdrawal = staging.catch(() => undefined)
          .then(() => clearRemoteGitHubOperationBroker({ ...launcherLocation, broker }))
          .catch(() => input.onLog?.("stderr", "[paperclip] Could not clear the lost GitHub broker descriptor.\n").catch(() => undefined));
        failure.abort(new Error(`${DUPLEX_CHANNEL_LOST_ERROR_CODE}: managed GitHub duplex channel lost`));
      };
      // onLoss does not replay. Install the listener, then read the latch.
      removeLossListener = started?.onLoss?.(onLoss);
      if (started?.readRunDisposition?.().failed) onLoss();
    }
    if (check) {
      verification = (async () => {
        await settleTransport(check);
        // Never publish a settled broker under the first staging.
        await staging.catch(() => undefined);
        if (stopped) return;
        const settled = currentBroker();
        // Remote launchers read broker.json on each request; publish the empty
        // broker if the optional FILE transport check failed.
        if ((settled.url !== broker.url || settled.token !== broker.token) && launcherOwners.get(launcherDirectory) === launcherOwner) {
          await stageLaunchers(settled);
        }
        if (ready && !stopped) verified = true;
      })().catch(async () => {
        ready = false;
        await input.onLog?.("stderr", "[paperclip] GitHub runtime transport unavailable; continuing without managed GitHub access.\n").catch(() => undefined);
      });
    }
    const env = await staging;
    return {
      env,
      get ready() { return ready && !stopped && bridge?.readRunDisposition?.().failed !== true; },
      duplexRequested,
      failureSignal: failure?.signal,
      activate(binding: Binding) {
        failure?.signal.throwIfAborted();
        if (stopped || active) throw new Error("GitHub session is closed or busy");
        if (binding.companyId !== input.scope.companyId || binding.agentId !== input.scope.agentId ||
            binding.issueId !== input.scope.issueId) throw new Error("GitHub session scope mismatch");
        const owner = { ...binding };
        active = owner;
        return () => { if (active === owner) active = null; };
      },
      stop,
    };
  } catch (error) {
    await stop().catch(() => undefined);
    throw error;
  }
}
