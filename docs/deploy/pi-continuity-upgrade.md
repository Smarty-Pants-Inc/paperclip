---
title: Upgrade after removing continuous Pi mode
summary: Drain outstanding Pi work on the previous fork build before upgrading
---

This applies only to upgrades from a fork build that ran our continuous Pi mode. It is not part of normal server startup. The [drain query](./pi-continuity-drain.sql) reports work that still needs the old server to finish or return. It does not migrate records or prove that session history will resume.

1. **Stop new admissions.** Hold user/API submissions, external triggers and schedules for the instance. Let the old server and its runners finish work they already accepted, including existing retries and pending deliveries.
2. **Run the gate on the primary.** Use a read-only database login and run from the repository root:
   ```sh
   psql "$DATABASE_URL" -X --set=ON_ERROR_STOP=1 --single-transaction \
     -c 'SET TRANSACTION READ ONLY' -f docs/deploy/pi-continuity-drain.sql
   ```
   Every returned row blocks the upgrade. Use the old build's normal completion, retry, Stop/return or visible failed-delivery path. If work cannot settle, coordinate with its owner and do not upgrade in place. Do not delete data or edit a receipt to make the query return zero.
3. **Rerun to zero with writers stopped.** When work has settled, stop the old server, its runners and any other writers. Run the query again on the primary. Require zero rows and keep writes and admissions stopped through the swap. An empty snapshot does not lock the database. If a row remains, stay on the old build and settle it before trying again.

### Rows that are easy to miss

| `kind` | Why it blocks |
| --- | --- |
| `failed_run_future_retry` | A failed run with a resultless `retryable_failure` finalization, no lease, and a future attempt still owns work. [Restart claim conditions](https://github.com/Smarty-Pants-Inc/paperclip/blob/93221f91/server/src/services/native-runtime/native-restart-recovery.ts#L1207-L1227). |
| `cancelled_wake_steering_ack` | A cancelled wake can leave a saved steering acknowledgement. It records acceptance, not an answer. `input_id` is the acknowledged comment. [Wake and ACK writes](https://github.com/Smarty-Pants-Inc/paperclip/blob/93221f91/server/src/modules/wake-queue/adapters/queued-comment-board-postgres.ts#L509-L530). |
| `sealed_card_only` | A first-turn receipt can seal an interaction ID with no comment IDs. The new build's replay path reads comments, not those card IDs. `input_id` is the interaction. [Replay path](https://github.com/Smarty-Pants-Inc/paperclip/blob/93221f91/server/src/services/native-runtime/first-turn-queued-input.ts#L286-L298). |
| `recovery_delivery` | A resolved recovery action with `continuationDelivery: pending` still owes delivery. It blocks even if its source run ended or the next attempt is not due. `input_id` is the action. [Pending-delivery query](https://github.com/Smarty-Pants-Inc/paperclip/blob/93221f91/server/src/services/execution-recovery-resolution.ts#L423-L433). |

### If startup refuses the database

Separately from the drain, the new server refuses to start before migrations if it finds `sessionContinuity: "continuous"` in an agent's adapter config or in a saved run's native provider input, including a finished run. The error names example row IDs. A missing stamp does not trigger this refusal. Do not rewrite old run stamps: if an explicit run stamp remains, keep the old database intact and use a fresh database for the new build. Do not point standalone migration tools at a database you intend to keep on the old build; those tools do not use the server's startup check.
