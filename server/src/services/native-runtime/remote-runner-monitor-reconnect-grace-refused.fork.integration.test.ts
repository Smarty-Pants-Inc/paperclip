import { realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { runMonitorReconnectScenario } from "./__tests__/helpers/remote-runner-monitor-reconnect.fork.test-support.js";

realProcessIt.each(["archived", "different lease", "reassigned"] as const)(
  "a live Runner loses its connection and monitor reply at tool return: %s", async scenario => {
  await runMonitorReconnectScenario(scenario);
}, 170_000);
