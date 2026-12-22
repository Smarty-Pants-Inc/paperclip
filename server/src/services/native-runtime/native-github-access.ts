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

type Binding = { companyId: string; agentId: string; issueId: string; runId: string };
type LauncherInput = Parameters<typeof prepareGitHubOperationLaunchers>[0];
/** The parts of the setup, timed one by one (bridge start, its check, launcher files). */
export type NativeGitHubAccessStep = "github_access_bridge" | "github_access_probe" | "github_access_launchers";
export type NativeGitHubAccess = Awaited<ReturnType<typeof createNativeGitHubAccess>>;

const launcherOwners = new Map<string, symbol>();
// Fork: the last write into each launcher directory. One at a time: a slow one must not end after its successor's.
const launcherWrites = new Map<string, Promise<unknown>>();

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
// Fork: the session start waits at most this long to learn whether the run has a
// live grant. Without an answer it starts idle and the read is repeated behind it.
const PRESENCE_START_WAIT_MS = 2_000;
const PRESENCE_RETRY_DELAYS_MS = [250, 1_000, 5_000, 30_000];
// Fork: the run's end waits at most this long for a bridge that is starting or ending behind it. Its commands
// have their own time limits; a start that still outlives this wait ends its own bridge.
const TRANSITION_STOP_WAIT_MS = 30_000;

/** A process-lifetime transport, with authority only while its controller owns a run.
 * No run token or GitHub credential is stored in the provider's environment/files.
 * The resolver still checks the active run and current identity/grants per operation.
 */
export async function createNativeGitHubAccess(input: {
  /** Fork: with the run that opens the session, whose grant decides whether a remote bridge starts with it. */
  scope: Omit<Binding, "runId"> & { runId?: string };
  target: LauncherInput["target"];
  cwd: string;
  env: NodeJS.ProcessEnv;
  resolveCredentials: (binding: Binding & { repository?: string }) => Promise<unknown>;
  /** Fork: whether any request of this run could be served now. It only decides if a remote bridge runs, never
   * what a request gets: resolveCredentials reads the grant again for each one. Absent: the bridge always runs. */
  hasLiveGitHubGrant?: (binding: Binding) => Promise<boolean>;
  /** Fork: calls back after a write that can change hasLiveGitHubGrant's answer. A hint: a missed one is safe. */
  onGitHubAccessChange?: (binding: Binding, listener: () => void) => () => void;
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
  // Ends a wait between deferred checks when the session stops or its bridge is withdrawn.
  let stopWaits = new AbortController();
  let stopping: Promise<void> | undefined;
  let bridge: Awaited<ReturnType<typeof startAdapterExecutionTargetPaperclipBridge>> = null;
  // Fork: reads again whether the run has a live grant, then starts or withdraws the bridge.
  let recheckPresence: (() => void) | undefined;
  let endPresenceWait: (() => void) | undefined;
  let unsubscribeAccessChange: (() => void) | undefined;
  // The start or withdrawal of the bridge in progress, if any.
  let transition: Promise<void> | undefined;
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
      // Fork: a refused request means the bridge may have outlived its grant, whoever ended it and in whichever
      // process. Look once this answer is written.
      if ((result as { status?: unknown } | null)?.status !== "available") res.once("finish", () => recheckPresence?.());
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
    unsubscribeAccessChange?.();
    endPresenceWait?.();
    stopWaits.abort();
    server.closeAllConnections();
    // Fork: a start or withdrawal behind a grant change may still own the bridge, and it can begin a check. A
    // presence read that is still running owns nothing, so it is not waited for.
    if (transition) {
      const waited = new AbortController();
      await Promise.race([transition, delay(TRANSITION_STOP_WAIT_MS, undefined, { signal: waited.signal })]).catch(() => undefined);
      waited.abort();
    }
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
      if (stopped) throw new Error("GitHub session is closed"); // Fork: a check can still be replacing the bridge.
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
    const writeLaunchers = (broker: { url: string; token: string }) => prepareLaunchers({
      ...launcherLocation, cwd: input.cwd, ...(input.target?.kind === "remote" ? { broker } : {}),
      env: {
        ...githubBrokerEnvironment({ PATH: input.env.PATH }, broker),
        // Never retain an old run's bridge authentication override.
        PAPERCLIP_GITHUB_BRIDGE_TOKEN: broker.token,
      },
    });
    // Fork: starts after the directory's write in progress, whichever session made it. Each has its own time limits.
    const inTurn = <T>(write: () => Promise<T>) => {
      const before = launcherWrites.get(launcherDirectory);
      const writing = before ? before.catch(() => undefined).then(write) : write();
      launcherWrites.set(launcherDirectory, writing);
      const done = () => { if (launcherWrites.get(launcherDirectory) === writing) launcherWrites.delete(launcherDirectory); };
      writing.then(done, done);
      return writing;
    };
    const stageLaunchers = (broker: { url: string; token: string }) => {
      launcherOwners.set(launcherDirectory, launcherOwner);
      return time("github_access_launchers", () => inTurn(() => writeLaunchers(broker)));
    };
    // Fork: a successor session can take the launchers over; from then on this session stages nothing behind its run.
    const owned = () => launcherOwners.get(launcherDirectory) === launcherOwner;
    // Asked when its turn to write comes: the successor may have come while it waited.
    const restageLaunchers = (broker: { url: string; token: string }) =>
      time("github_access_launchers", () => inTurn(async () => owned() ? writeLaunchers(broker) : undefined));
    const presence = input.target?.kind === "remote" ? input.hasLiveGitHubGrant : undefined;
    // Undefined when there is no answer: nothing starts or ends on a failed read, and it is repeated.
    const readPresence = (binding: Binding) => presence!(binding).catch(() => undefined);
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
        if (!presence) return () => { if (active === owner) active = null; };
        // Fork: subscribe, then read. The start's own read came before the subscription, so a change could have
        // fallen between them unseen, and an idle bridge gets no refused request to find it by.
        unsubscribeAccessChange?.();
        const unsubscribe = unsubscribeAccessChange = input.onGitHubAccessChange?.(owner, () => recheckPresence?.());
        recheckPresence?.();
        return () => {
          unsubscribe?.();
          if (active !== owner) return;
          active = null;
          endPresenceWait?.();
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

    // Fork: whether a remote bridge runs is a cache of "this run has a live grant". It is filled here and read
    // again after a change notice, for a new run and after a refused request. It never decides a request.
    let grantLive = true;
    let idleStaging: Promise<Awaited<ReturnType<typeof stageLaunchers>>> | undefined;
    if (presence) {
      // Overlap the read with launcher staging instead of adding its latency to the session start.
      idleStaging = stageLaunchers({ url: "", token: "" });
      idleStaging.catch(() => undefined);
      const waited = new AbortController();
      // Only a clear "no grant" keeps the bridge from starting. Without an answer in time it starts as it always did,
      // or the run's first command would go without GitHub; the read behind activation withdraws it if there is none.
      // A steered identity that is not accepted yet (409) is clear: no operation gets a grant until it is.
      grantLive = await Promise.race([
        presence({ ...input.scope, runId: input.scope.runId ?? "" }).catch((error: { status?: number }) => error?.status === 409 ? false : undefined),
        delay(PRESENCE_START_WAIT_MS, undefined, { signal: waited.signal }).catch(() => undefined),
      ]) !== false;
      waited.abort();
      let wanted = false;
      let running = false;
      const settlePresence = async () => {
        for (let failed = 0; wanted && active && !stopped;) {
          wanted = false;
          const binding = active;
          const live = await readPresence(binding);
          if (stopped || active !== binding) continue;
          if (live === undefined) {
            // Unknown (for example a steered identity not yet accepted): keep the bridge as it is and ask again.
            wanted = true;
            await new Promise<void>(resolve => {
              const timer = setTimeout(resolve, PRESENCE_RETRY_DELAYS_MS[Math.min(failed++, PRESENCE_RETRY_DELAYS_MS.length - 1)]);
              timer.unref();
              endPresenceWait = () => { clearTimeout(timer); resolve(); };
            });
            endPresenceWait = undefined;
            continue;
          }
          failed = 0;
          // A superseded session starts nothing: its successor owns the launchers. While a check runs it owns the
          // transport: it may be between its HTTP/2 bridge and the file bridge, and a second start would leak one.
          if (live ? bridge || verification || !ready || !owned() : !bridge && !verification) continue;
          await (transition = live ? startBehindRun() : withdrawBridge());
        }
      };
      recheckPresence = () => {
        wanted = true;
        endPresenceWait?.();
        if (running) return;
        running = true;
        void settlePresence().catch(async () => {
          // The bridge did not end cleanly: retire this session before the next run, as for a failed check.
          ready = false;
          await input.onLog?.("stderr", "[paperclip] GitHub runtime transport unavailable; continuing without managed GitHub access.\n").catch(() => undefined);
        }).finally(() => {
          running = false;
          if (wanted && active && !stopped) recheckPresence?.();
        });
      };
    }
    const startBehindRun = async () => {
      // No request is served until the new bridge passes its check and its broker is published.
      verified = false;
      try {
        await startDeferredTransport(async broker => (stopped ? undefined : await restageLaunchers(broker)) ?? await idleStaging!);
      } catch {
        await verification?.catch(() => undefined);
        await giveUpTransport();
      }
      if (stopped) await stopBridge();
    };
    const withdrawBridge = async () => {
      // A check that is still being repeated gives the bridge up first.
      stopWaits.abort();
      await verification?.catch(() => undefined);
      stopWaits = new AbortController();
      if (stopped) return;
      verified = false;
      try {
        // Name no broker before its bridge ends, so a command does not wait for an endpoint that is gone.
        await restageLaunchers({ url: "", token: "" });
      } finally {
        await stopBridge();
      }
      ready = true;
    };
    if (!grantLive) return handle(await idleStaging!);
    // Fork: a granted run may stage the winning broker while it is still starting,
    // after the staging that overlapped the presence read has drained.
    const stageAfterPresence = async (broker: { url: string; token: string }) => {
      await idleStaging?.catch(() => undefined);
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
          stageAfterPresence(candidateBroker), // Fork: never under the staging that overlapped the presence read.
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
    async function startDeferredTransport(stage: typeof stageLaunchers) {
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
      const staging = stage(broker);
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
        const checking = verification = (async () => {
          let passed = await checkPasses(check);
          // Never publish a settled broker under the first staging.
          await staging.catch(() => undefined);
          let published = broker;
          let anonymous = false;
          for (let failed = 1; !passed; failed++) {
            if (stopped || stopWaits.signal.aborted) return;
            if (!bridge) {
              // No bridge is left to check: the session has no managed access.
              await giveUpTransport();
              await restageLaunchers(currentBroker());
              return;
            }
            if (failed === RECHECKS_BEFORE_ANONYMOUS && !anonymous) {
              // Let commands run without managed access instead of waiting, and keep checking.
              anonymous = true;
              ready = false;
              published = currentBroker();
              await restageLaunchers(published);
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
          if (settled.url !== published.url || settled.token !== published.token) await restageLaunchers(settled);
          if (stopped) return;
          verified = true;
          if (anonymous) {
            await input.onLog?.("stderr", "[paperclip] GitHub runtime transport check passed; managed GitHub access is back.\n").catch(() => undefined);
          }
        })().catch(async () => {
          ready = false;
          await input.onLog?.("stderr", "[paperclip] GitHub runtime transport unavailable; continuing without managed GitHub access.\n").catch(() => undefined);
        }).finally(() => { if (verification === checking) verification = undefined; });
      }
      return staging;
    }
    return handle(await startDeferredTransport(stageAfterPresence));
  } catch (error) {
    await stop().catch(() => undefined);
    throw error;
  }
}
