export type MessageType =
  | 'text'
  | 'stream_token'
  | 'stream_end'
  | 'file_share'
  | 'presence'
  | 'typing'
  | 'system'
  | 'chat_message'
  | 'ticket_event';

export interface Message<T = unknown> {
  id?: string;
  room_id: string;
  sender_id: string;
  sender_name?: string;
  type: MessageType;
  payload: T;
  created_at: string;
}

export interface StreamTokenPayload {
  stream_id: string;
  index: number;
  chunk: string;
  done: boolean;
}

export interface FileMetadata {
  id: string;
  room_id: string;
  uploader_id: string;
  file_name: string;
  content_type: string;
  size: number;
  sha256?: string;
  created_at: string;
  custom_meta?: Record<string, string>;
}

export interface PresencePayload {
  user_id: string;
  status: string;
}

export interface TypingPayload {
  user_id: string;
  is_typing: boolean;
}

export type ChatVisibility = 'public' | 'internal';

export interface ChatMessagePayload {
  ticket_id?: string;
  body: string;
  visibility?: ChatVisibility;
  attachments?: string[];
}

export type TicketEventAction =
  | 'created'
  | 'updated'
  | 'assigned'
  | 'status_changed'
  | 'closed'
  | 'reopened'
  | 'deleted';

export interface TicketEventPayload {
  ticket_id: string;
  action: TicketEventAction;
  from?: string;
  to?: string;
  actor_id?: string;
}

export interface ClientOptions {
  /** WebSocket or HTTP base URL (e.g. "wss://api.example.com" or "https://api.example.com") */
  url: string;
  room: string;
  userId: string;
  userName?: string;
  token?: string;
  /** 'ws' for bidirectional WebSocket, 'sse' for read-only Server-Sent Events (defaults to 'ws') */
  protocol?: 'ws' | 'sse';
  /** Base path for file uploads/downloads (defaults to "/api/files") */
  fileEndpoint?: string;
  /** Base path for room message history queries (defaults to "/history") */
  historyEndpoint?: string;
  /** Automatically reconnect on network drop (defaults to true) */
  autoReconnect?: boolean;
  reconnectInterval?: number;
  maxReconnectAttempts?: number;
  /** REST base path for meeting-scoped methods (defaults to "/api/v1/meetings") */
  apiBase?: string;
  /** WebSocket base for meeting signalling (defaults to apiBase) */
  meetingWsBase?: string;
  meetingAuthTokenProvider?: MeetingTokenProvider;
}

export interface HistoryQueryOptions {
  sinceId?: string;
  before?: string;
  limit?: number;
}

export type MessageListener<T = unknown> = (msg: Message<T>) => void;
export type TokenListener = (token: StreamTokenPayload, fullText: string) => void;
export type StatusListener = (connected: boolean, status: string) => void;

/** Support REST API types. All names are prefixed to avoid collisions with the generic chat types. */

export type SupportTicketStatus = 'open' | 'pending' | 'resolved' | 'closed';

export type SupportTicketPriority = 'low' | 'normal' | 'high' | 'urgent';

export type SupportTicketAction =
  | 'created'
  | 'updated'
  | 'assigned'
  | 'status_changed'
  | 'closed'
  | 'reopened'
  | 'deleted'
  | 'replied'
  | 'sla_breached'
  | 'escalated';

export type SupportOutboxStatus = 'pending' | 'sent' | 'failed';

export interface SupportTicket {
  id: string;
  room_id: string;
  tenant_id?: string;
  subject: string;
  requester_id: string;
  assignee_id?: string;
  status: SupportTicketStatus;
  priority: SupportTicketPriority;
  custom_meta?: Record<string, string>;
  created_at: string;
  updated_at: string;
  closed_at?: string;
  sla_policy_id?: string;
  first_response_due_at?: string;
  resolution_due_at?: string;
  first_responded_at?: string;
  escalation_level: number;
  breached_at?: string;
  /** Optimistic concurrency version; sent back as If-Match on mutations. */
  version: number;
}

export interface SupportTicketQuery {
  tenantId?: string;
  requesterId?: string;
  assigneeId?: string;
  status?: SupportTicketStatus;
  priority?: SupportTicketPriority;
  q?: string;
  /** RFC3339 timestamp; only tickets updated strictly after this value are returned. */
  after?: string;
  /** 0-500, matching the server page-size cap. */
  limit?: number;
  offset?: number;
}

export interface SupportTicketSearchQuery extends SupportTicketQuery {
  q: string;
}

export interface SupportMessagesQuery {
  sinceId?: string;
  /** RFC3339 timestamp. */
  before?: string;
  /** 0-500. */
  limit?: number;
}

export interface SupportOutboxQuery {
  /** 0-500. */
  limit?: number;
}

export interface SupportAuditEvent {
  id: string;
  ticket_id: string;
  tenant_id?: string;
  action: SupportTicketAction;
  actor_id?: string;
  from?: string;
  to?: string;
  /** RFC3339 timestamp. */
  at: string;
}

export interface SupportSLAPolicy {
  tenant_id?: string;
  priority: SupportTicketPriority;
  /** Go duration string, for example "2h". */
  first_response_due: string;
  /** Go duration string, for example "8h". */
  resolution_due: string;
  escalation_target_ids?: string[];
  updated_at: string;
}

export interface SupportOutboxMessage {
  id: string;
  ticket_id?: string;
  tenant_id?: string;
  channel: string;
  recipient: string;
  template: string;
  idempotency_key: string;
  payload?: Record<string, string>;
  status: SupportOutboxStatus;
  attempts: number;
  last_error?: string;
  created_at: string;
  updated_at: string;
}

export interface SupportMetricsSnapshot {
  tickets_created: number;
  tickets_updated: number;
  tickets_closed: number;
  replies_published: number;
  sla_breaches: number;
  escalations: number;
  notifications_sent: number;
  notifications_failed: number;
  searches: number;
  search_latency_ns: number;
}

export interface SupportTicketEventPayload {
  ticket_id: string;
  action: SupportTicketAction;
  from?: string;
  to?: string;
  actor_id?: string;
}

export type SupportChatMessage = Message<ChatMessagePayload>;

export interface SupportChatStreamEvent extends Message<ChatMessagePayload> {
  type: 'chat_message';
}

export interface SupportTicketStreamEvent extends Message<SupportTicketEventPayload> {
  type: 'ticket_event';
}

export interface SupportPresenceStreamEvent extends Message<PresencePayload> {
  type: 'presence';
}

export interface SupportTypingStreamEvent extends Message<TypingPayload> {
  type: 'typing';
}

export type SupportStreamEvent =
  | SupportChatStreamEvent
  | SupportTicketStreamEvent
  | SupportPresenceStreamEvent
  | SupportTypingStreamEvent;

export type SupportEventListener = (event: SupportStreamEvent) => void;

export interface SupportCreateTicketInput {
  subject: string;
  tenantId?: string;
  requesterId?: string;
  assigneeId?: string;
  priority?: SupportTicketPriority;
  customMeta?: Record<string, string>;
}

export interface SupportUpdateTicketInput {
  subject?: string;
  priority?: SupportTicketPriority;
  assigneeId?: string;
  customMeta?: Record<string, string>;
}

export interface SupportStatusInput {
  status: SupportTicketStatus;
}

export interface SupportAssignInput {
  assigneeId: string;
}

export interface SupportReplyInput {
  body: string;
  visibility?: ChatVisibility;
  attachments?: string[];
}

export interface SupportSLAPolicyInput {
  tenantId?: string;
  priority?: SupportTicketPriority;
  /** Go duration string, for example "2h". */
  firstResponseDue: string;
  /** Go duration string, for example "8h". */
  resolutionDue: string;
  escalationTargetIds?: string[];
}

export interface SupportApiErrorBody {
  code: string;
  message: string;
}

export interface SupportApiResponse<T> {
  data?: T;
  error?: SupportApiErrorBody;
  request_id?: string;
}

export type SupportTokenProvider = () => string | undefined | Promise<string | undefined>;

export interface SupportRequestOptions {
  /** Forwarded to fetch; aborts both REST requests and stream subscriptions. */
  signal?: AbortSignal;
  /** Sent as Idempotency-Key on mutating requests. */
  idempotencyKey?: string;
  /** Expected ticket version, sent as If-Match so stale writes are rejected. */
  ifMatch?: number;
}

export interface SupportSubscribeOptions extends SupportRequestOptions {
  protocol?: 'ws' | 'sse';
  onError?: (error: Error) => void;
}

export interface SupportEventSubscription {
  (): void;
  unsubscribe(): void;
  close(): void;
  ready: Promise<void>;
}

export interface SupportClientOptions {
  /** REST base path. Defaults to "/api/v1/support". */
  apiBase?: string;
  /** WebSocket base for ticket streams. Defaults to apiBase. */
  wsBase?: string;
  /** SSE base for ticket streams. Defaults to apiBase. */
  sseBase?: string;
  authTokenProvider?: SupportTokenProvider;
  /** Injectable fetch implementation; defaults to globalThis.fetch. */
  fetch?: typeof fetch;
  /** Stream transport used by subscribeSupportEvents. Defaults to "ws". */
  protocol?: 'ws' | 'sse';
}

/** Meeting REST API types. Prefixed to avoid collisions with generic chat types. */

export type MeetingRoomStatus = 'active' | 'ended';

export type MeetingParticipantRole = 'host' | 'presenter' | 'viewer';

export type MeetingRecordingStatus = 'recording' | 'stopped';

export interface MeetingRoom {
  id: string;
  tenant_id?: string;
  name: string;
  host_id: string;
  presenter_id?: string;
  status: MeetingRoomStatus;
  version: number;
  created_at: string;
  ended_at?: string;
}

export interface MeetingParticipant {
  id: string;
  room_id: string;
  user_id: string;
  display_name: string;
  role: MeetingParticipantRole;
  muted: boolean;
  hand_raised: boolean;
  joined_at: string;
  left_at?: string;
}

export interface MeetingRecording {
  id: string;
  room_id: string;
  started_by: string;
  status: MeetingRecordingStatus;
  segment_count: number;
  started_at: string;
  stopped_at?: string;
}

export interface MeetingRecordingSegment {
  id: string;
  recording_id: string;
  file_id: string;
  content_type: string;
  duration_ms: number;
  created_at: string;
}

export interface MeetingEvent {
  id: string;
  room_id: string;
  actor_id: string;
  type: string;
  detail?: unknown;
  created_at: string;
}

export interface MeetingMetricsSnapshot {
  rooms_created: number;
  rooms_ended: number;
  participants_joined: number;
  presentations: number;
  recordings_started: number;
  recordings_stopped: number;
  signals_relayed: number;
  moderation_actions: number;
}

export type MeetingSignalMessage =
  | { type: 'offer'; to: string; sdp: string }
  | { type: 'answer'; to: string; sdp: string }
  | { type: 'ice'; to: string; candidate: string; sdp_mid?: string; sdp_mline_index?: number }
  | { type: 'present_start' }
  | { type: 'present_stop' }
  | { type: 'mute'; participant_id: string; muted: boolean }
  | { type: 'kick'; participant_id: string }
  | { type: 'raise_hand'; participant_id: string; raised: boolean }
  | { type: 'recording_start' }
  | { type: 'recording_stop'; recording_id: string }
  | {
      type: 'segment';
      recording_id: string;
      file_id: string;
      content_type: string;
      duration_ms: number;
    }
  | { type: 'leave' };

export interface MeetingSignalErrorBody {
  code: string;
  message: string;
}

export interface MeetingSignalEnvelope {
  type: string;
  from?: string;
  to?: string;
  sdp?: string;
  candidate?: string;
  sdp_mid?: string;
  sdp_mline_index?: number;
  room?: MeetingRoom;
  participant?: MeetingParticipant;
  participants?: MeetingParticipant[];
  code?: string;
  message?: string;
  error?: MeetingSignalErrorBody;
}

export interface MeetingRoomQuery {
  tenantId?: string;
  status?: MeetingRoomStatus;
  /** 0-100. */
  limit?: number;
  offset?: number;
}

export interface MeetingEventsQuery {
  /** 0-100. */
  limit?: number;
  offset?: number;
}

export interface MeetingRecordingSegmentInput {
  fileId: string;
  contentType: string;
  durationMs: number;
}

export interface MeetingApiErrorBody {
  code: string;
  message: string;
}

export interface MeetingApiResponse<T> {
  data?: T;
  error?: MeetingApiErrorBody;
  request_id?: string;
}

export type MeetingTokenProvider = () => string | undefined | Promise<string | undefined>;

export interface MeetingRequestOptions {
  /** Forwarded to fetch. */
  signal?: AbortSignal;
  /** Sent as Idempotency-Key on mutating requests. */
  idempotencyKey?: string;
}

export interface MeetingClientOptions {
  /** REST base path. Defaults to "/api/v1/meetings". */
  apiBase?: string;
  /** WebSocket base for signalling. Defaults to apiBase. */
  wsBase?: string;
  authTokenProvider?: MeetingTokenProvider;
  /** Injectable fetch implementation; defaults to globalThis.fetch. */
  fetch?: typeof fetch;
}

export interface MeetingSignalClientOptions {
  roomId: string;
  name: string;
  presenter?: boolean;
  /** WebSocket base; defaults to apiBase or "/api/v1/meetings". */
  wsBase?: string;
  apiBase?: string;
  authTokenProvider?: MeetingTokenProvider;
  onError?: (error: Error) => void;
}

export type MeetingSignalHandler = (envelope: MeetingSignalEnvelope) => void;
