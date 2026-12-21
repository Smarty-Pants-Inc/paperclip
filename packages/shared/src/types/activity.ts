export interface ActivityEvent {
  id: string;
  companyId: string;
  actorType: "agent" | "user" | "system" | "plugin";
  actorId: string;
  /** Person-facing name of the actor, such as an agent's or member's name, or "Board". */
  actorName?: string;
  action: string;
  entityType: string;
  entityId: string;
  agentId: string | null;
  runId: string | null;
  responsibleUserId?: string | null;
  details: Record<string, unknown> | null;
  /**
   * How a person's change reached the server (one of their API keys, or an assistant they connected), set only by the
   * server. Null when unknown, and on rows written before the server recorded it. A `details.actedVia` is never this.
   */
  actedVia?: Record<string, unknown> | null;
  createdAt: Date;
}
