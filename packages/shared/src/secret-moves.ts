import { z } from "zod";

/** The provider a move switches a secret to. */
export const SECRET_MOVE_PROVIDER = "onepassword" as const;

/**
 * One place that reads a moved secret, as it is saved on the move: a place the secret is bound to, or one that read it
 * in the days before the move. A person can confirm it by hand for the version the secret had at that moment.
 */
export interface SecretMoveConsumer {
  kind: "binding" | "recent_reader";
  consumerType: string;
  consumerId: string;
  configPath: string | null;
  confirmed?: { version: number; at: string; userId: string } | null;
}

/** The same place, with its first recorded read of the version the move has put in use. */
export interface SecretMoveConsumerState extends Omit<SecretMoveConsumer, "confirmed"> {
  readAt: Date | string | null;
  confirmedAt: string | null;
  confirmedByUserId: string | null;
}

/**
 * A company secret that was switched, in place and with its id, from Paperclip's own store to a 1Password field.
 * `localVersion` is the old value's version, which stays stored and switched off, `pointerVersion` the one that reads
 * the field, and `rollbackVersion` the copy of the old one that the way back put in use.
 */
export interface SecretMove {
  id: string;
  companyId: string;
  secretId: string;
  status: "switched" | "rolled_back";
  providerConfigId: string | null;
  externalRef: string;
  localVersion: number;
  pointerVersion: number;
  rollbackVersion: number | null;
  /** The version the move has put in use: the pointer's, or after the way back the old value's copy. */
  versionInUse: number;
  consumers: SecretMoveConsumerState[];
  /** Every saved place has read the version in use, or a person confirmed it. */
  allConsumersChecked: boolean;
  startedByUserId: string;
  createdAt: Date | string;
  rolledBackAt: Date | string | null;
  rolledBackByUserId: string | null;
  rollbackReason: string | null;
}

export const startSecretMoveSchema = z.object({
  providerConfigId: z.string().guid(),
  /** The field by its ids: `op://<vaultId>/<itemId>/[<sectionId>/]<fieldId>`. */
  externalRef: z.string().trim().min(1).max(2048),
}).strict();

export const confirmSecretMoveConsumerSchema = z.object({
  consumerType: z.string().min(1).max(64),
  consumerId: z.string().min(1).max(256),
  configPath: z.string().min(1).max(512).nullable(),
}).strict();

export const rollBackSecretMoveSchema = z.object({
  reason: z.string().trim().min(1).max(500).optional().nullable(),
}).strict();
