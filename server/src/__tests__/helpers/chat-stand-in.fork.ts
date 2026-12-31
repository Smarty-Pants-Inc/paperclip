// Fork: the routes start runs with a run service of their own. It gets the same stand-in for the provider session as the test's own service; without it,
// a turn that the routes start first would ask the real Runner for a session that was never there. Call it in `vi.mock` of the heartbeat service.
import type { heartbeatService, HeartbeatServiceOptions } from "../../services/heartbeat.js";

type Backend = NonNullable<HeartbeatServiceOptions["nativeSessionBackendFactory"]>;
type Service = { heartbeatService: typeof heartbeatService };
export const stand: { backend: Backend | null } = { backend: null };
export const withStandIn = <Real extends Service>(real: Real): Real => ({ ...real,
  heartbeatService: (db: Parameters<Service["heartbeatService"]>[0], options: HeartbeatServiceOptions = {}) =>
    real.heartbeatService(db, { ...options, nativeSessionBackendFactory: (...input) => stand.backend!(...input) }) });
