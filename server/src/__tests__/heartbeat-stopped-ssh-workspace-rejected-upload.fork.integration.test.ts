// test-budget:allow-standalone-db: the API and controller are separate processes sharing real leases.
import { describeStoppedSshWorkspace } from "./helpers/stopped-ssh-workspace-scenarios.js";

describeStoppedSshWorkspace(["rejected upload retry", "busy finalizer"]);
