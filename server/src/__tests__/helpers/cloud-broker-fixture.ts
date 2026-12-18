import { createPaperclipCloudConnector } from "../../services/paperclip-cloud-connector.js";
import { cloudBrokerFixture as coreFixture } from "./cloud-broker-fixture.core.js";

export type { CloudBrokerCall } from "./cloud-broker-fixture.core.js";

/** The Cloud broker boundary fixture (see cloud-broker-fixture.core.ts) with the REAL connector client wired to it. */
export function cloudBrokerFixture(options: Parameters<typeof coreFixture>[0] = {}) {
  const broker = coreFixture(options);
  return { ...broker, connector: () => createPaperclipCloudConnector({ config: broker.config, request: broker.request as typeof fetch }) };
}
