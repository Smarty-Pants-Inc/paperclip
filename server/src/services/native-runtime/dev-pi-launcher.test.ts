import { describe, expect, it } from "vitest";
import { assertDevPiLauncherAllowed } from "./dev-pi-launcher.js";

describe("development Pi launcher boot guard", () => {
  it("refuses to start a deployment not marked development when the launcher is set", () => {
    expect(() => assertDevPiLauncherAllowed({ PAPERCLIP_DEV_PI_LAUNCHER_PATH: "/home/user/dev-pi/pi-rpc-command.sh" }))
      .toThrow(/not marked PAPERCLIP_DEPLOYMENT_PURPOSE=development/);
    expect(() => assertDevPiLauncherAllowed({ PAPERCLIP_DEV_PI_LAUNCHER_PATH: "/x/pi-rpc-command.sh", PAPERCLIP_DEPLOYMENT_PURPOSE: "production" }))
      .toThrow(/refusing to start/);
  });
  it("allows a development deployment, and every deployment when the launcher is unset", () => {
    expect(() => assertDevPiLauncherAllowed({ PAPERCLIP_DEV_PI_LAUNCHER_PATH: "/x/pi-rpc-command.sh", PAPERCLIP_DEPLOYMENT_PURPOSE: "development" })).not.toThrow();
    expect(() => assertDevPiLauncherAllowed({})).not.toThrow();
    expect(() => assertDevPiLauncherAllowed({ PAPERCLIP_DEV_PI_LAUNCHER_PATH: "" })).not.toThrow();
  });
});
