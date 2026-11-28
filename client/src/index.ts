import {
  ChatMessagePayload,
  ClientOptions,
  FileMetadata,
  HistoryQueryOptions,
  Message,
  MessageListener,
  StatusListener,
  StreamTokenPayload,
  TokenListener
} from './types';

export * from './types';

import type {
  SupportApiResponse,
  SupportAssignInput,
  SupportAuditEvent,
  SupportClientOptions,
  SupportCreateTicketInput,
  SupportEventListener,
  SupportEventSubscription,
  SupportMessagesQuery,
  SupportMetricsSnapshot,
  SupportOutboxMessage,
  SupportOutboxQuery,
  SupportReplyInput,
  SupportRequestOptions,
  SupportSLAPolicy,
  SupportSLAPolicyInput,
  SupportStatusInput,
  SupportStreamEvent,
  SupportSubscribeOptions,
  SupportTicket,
  SupportTicketPriority,
  SupportTicketQuery,
  SupportTicketSearchQuery,
  SupportTicketStatus,
  SupportTokenProvider,
  SupportUpdateTicketInput,
  MeetingApiResponse,
  MeetingClientOptions,
  MeetingEvent,
  MeetingEventsQuery,
  MeetingSignalClientOptions,
  MeetingSignalEnvelope,
  MeetingSignalErrorBody,
  MeetingSignalHandler,
  MeetingSignalMessage,
  MeetingTokenProvider,
  MeetingMetricsSnapshot,
  MeetingParticipant,
  MeetingRecording,
  MeetingRecordingSegment,
  MeetingRecordingSegmentInput,
  MeetingRequestOptions,
  MeetingRoom,
  MeetingRoomQuery,
  MeetingRoomStatus
} from './types';

const DEFAULT_SUPPORT_API_BASE = '/api/v1/support';
const SUPPORT_TICKET_STATUSES: readonly SupportTicketStatus[] = ['open', 'pending', 'resolved', 'closed'];
const SUPPORT_TICKET_PRIORITIES: readonly SupportTicketPriority[] = ['low', 'normal', 'high', 'urgent'];
const SUPPORT_PAGE_SIZE_MAX = 500;
const SUPPORT_CHAT_BODY_MAX = 8192;
const SUPPORT_ATTACHMENTS_MAX = 16;

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function toError(value: unknown): Error {
  return value instanceof Error ? value : new Error(String(value));
}

function isAbortError(value: unknown): boolean {
  return value instanceof Error && value.name === 'AbortError';
}

function textLength(value: string): number {
  return Array.from(value).length;
}

function requireSupportId(value: string, label: string): string {
  const trimmed = value.trim();
  if (!trimmed) {
    throw new SupportApiError(`${label} is required`, { status: 0, code: 'INVALID_REQUEST' });
  }
  return trimmed;
}

function requireSupportText(value: string, label: string, max: number): string {
  const trimmed = value.trim();
  if (!trimmed) {
    throw new SupportApiError(`${label} is required`, { status: 0, code: 'INVALID_REQUEST' });
  }
  if (textLength(trimmed) > max) {
    throw new SupportApiError(`${label} exceeds ${max} characters`, { status: 0, code: 'INVALID_REQUEST' });
  }
  return trimmed;
}

function requireSupportStatus(value: string): SupportTicketStatus {
  if (!SUPPORT_TICKET_STATUSES.includes(value as SupportTicketStatus)) {
    throw new SupportApiError(`invalid status "${value}"`, { status: 0, code: 'INVALID_REQUEST' });
  }
  return value as SupportTicketStatus;
}

function requireSupportPriority(value: string): SupportTicketPriority {
  if (!SUPPORT_TICKET_PRIORITIES.includes(value as SupportTicketPriority)) {
    throw new SupportApiError(`invalid priority "${value}"`, { status: 0, code: 'INVALID_REQUEST' });
  }
  return value as SupportTicketPriority;
}

function requireSupportPageSize(value: number | undefined, label: string): number | undefined {
  if (value === undefined) return undefined;
  if (!Number.isInteger(value) || value < 0 || value > SUPPORT_PAGE_SIZE_MAX) {
    throw new SupportApiError(`${label} must be an integer between 0 and ${SUPPORT_PAGE_SIZE_MAX}`, {
      status: 0,
      code: 'INVALID_REQUEST'
    });
  }
  return value;
}

function supportIfMatch(options: SupportRequestOptions): string | undefined {
  const version = options.ifMatch;
  if (version === undefined) return undefined;
  if (!Number.isSafeInteger(version) || version < 0) {
    throw new SupportApiError('ifMatch must be a non-negative integer', { status: 0, code: 'INVALID_REQUEST' });
  }
  return String(version);
}

function querySuffix(params: Record<string, string | number | undefined>): string {
  const query = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value !== undefined && value !== '') query.set(key, String(value));
  }
  const encoded = query.toString();
  return encoded ? `?${encoded}` : '';
}

function supportQuery(params: Record<string, string | number | undefined>): string {
  return querySuffix(params);
}

function toWebSocketUrl(base: string): string {
  let value = base;
  if (value.startsWith('http://')) value = value.replace('http://', 'ws://');
  if (value.startsWith('https://')) value = value.replace('https://', 'wss://');
  if (!value.startsWith('ws://') && !value.startsWith('wss://')) {
    const secure = typeof location !== 'undefined' && location.protocol === 'https:';
    value = `${secure ? 'wss://' : 'ws://'}${typeof location !== 'undefined' ? location.host : ''}${value.startsWith('/') ? '' : '/'}${value}`;
  }
  return value.replace(/\/+$/, '');
}

function toHttpUrl(base: string): string {
  let value = base;
  if (value.startsWith('ws://')) value = value.replace('ws://', 'http://');
  if (value.startsWith('wss://')) value = value.replace('wss://', 'https://');
  return value.replace(/\/+$/, '');
}

function supportCustomMeta(meta: Record<string, string> | undefined): Record<string, string> | undefined {
  if (!meta) return undefined;
  const entries = Object.entries(meta);
  if (entries.length > 32) {
    throw new SupportApiError('customMeta exceeds 32 entries', { status: 0, code: 'INVALID_REQUEST' });
  }
  for (const [key, value] of entries) {
    if (!key.trim() || textLength(key) > 128 || textLength(value) > 512) {
      throw new SupportApiError('invalid customMeta entry', { status: 0, code: 'INVALID_REQUEST' });
    }
  }
  return meta;
}

function isSupportStreamEvent(value: unknown): value is SupportStreamEvent {
  if (!isRecord(value)) return false;
  return (
    typeof value.room_id === 'string' &&
    typeof value.sender_id === 'string' &&
    typeof value.created_at === 'string' &&
    isRecord(value.payload) &&
    typeof value.type === 'string'
  );
}

function parseSupportStreamEvent(raw: string): SupportStreamEvent {
  let decoded: unknown;
  try {
    decoded = JSON.parse(raw);
  } catch {
    throw new SupportApiError('invalid support stream event', { status: 0, code: 'INVALID_RESPONSE' });
  }
  if (!isSupportStreamEvent(decoded)) {
    throw new SupportApiError('invalid support stream event', { status: 0, code: 'INVALID_RESPONSE' });
  }
  return decoded;
}

/** Error returned for non-2xx support responses, invalid envelopes, and failed streams. */
export class SupportApiError extends Error {
  readonly status: number;
  readonly code: string;
  readonly requestId?: string;

  constructor(message: string, options: { status: number; code: string; requestId?: string }) {
    super(message);
    this.name = 'SupportApiError';
    this.status = options.status;
    this.code = options.code;
    this.requestId = options.requestId;
  }
}

/** Namespaced client for the mountable /api/v1/support REST and stream surface. */
export class SupportClient {
  private readonly apiBase: string;
  private readonly wsBase: string;
  private readonly sseBase: string;
  private readonly tokenProvider?: SupportTokenProvider;
  private readonly fetchImpl?: typeof fetch;
  private readonly protocol: 'ws' | 'sse';

  constructor(options: SupportClientOptions = {}) {
    const base = (options.apiBase || DEFAULT_SUPPORT_API_BASE).replace(/\/+$/, '');
    this.apiBase = base;
    this.wsBase = (options.wsBase || base).replace(/\/+$/, '');
    this.sseBase = (options.sseBase || base).replace(/\/+$/, '');
    this.tokenProvider = options.authTokenProvider;
    this.fetchImpl = options.fetch;
    this.protocol = options.protocol ?? 'ws';
  }

  private async headers(extra: Record<string, string> = {}): Promise<Record<string, string>> {
    const headers: Record<string, string> = { Accept: 'application/json', ...extra };
    if (this.tokenProvider) {
      const token = await this.tokenProvider();
      if (token) headers.Authorization = `Bearer ${token}`;
    }
    return headers;
  }

  private getFetch(): typeof fetch {
    const impl = this.fetchImpl ?? globalThis.fetch;
    if (typeof impl !== 'function') {
      throw new SupportApiError('fetch is unavailable', { status: 0, code: 'FETCH_UNAVAILABLE' });
    }
    return impl;
  }

  private async request<T>(
    method: string,
    path: string,
    body: Record<string, unknown> | undefined,
    options: SupportRequestOptions
  ): Promise<SupportApiResponse<T>> {
    const headers = await this.headers(body === undefined ? {} : { 'Content-Type': 'application/json' });
    if (options.idempotencyKey) headers['Idempotency-Key'] = options.idempotencyKey;
    const ifMatch = supportIfMatch(options);
    if (ifMatch !== undefined) headers['If-Match'] = ifMatch;

    let response: Response;
    try {
      response = await this.getFetch()(this.apiBase + path, {
        method,
        headers,
        body: body === undefined ? undefined : JSON.stringify(body),
        signal: options.signal
      });
    } catch (error) {
      if (isAbortError(error)) throw error;
      throw new SupportApiError(toError(error).message, { status: 0, code: 'NETWORK_ERROR' });
    }

    let payload: SupportApiResponse<T>;
    try {
      const decoded: unknown = await response.json();
      if (!isRecord(decoded)) {
        throw new Error('response is not an object');
      }
      payload = decoded as SupportApiResponse<T>;
    } catch (error) {
      if (isAbortError(error)) throw error;
      throw new SupportApiError('invalid support response', {
        status: response.status,
        code: 'INVALID_RESPONSE'
      });
    }

    if (payload.error) {
      throw new SupportApiError(payload.error.message || 'support request failed', {
        status: response.status,
        code: payload.error.code || 'UNKNOWN',
        requestId: payload.request_id
      });
    }
    if (!response.ok) {
      throw new SupportApiError(`support request failed with status ${response.status}`, {
        status: response.status,
        code: 'HTTP_ERROR',
        requestId: payload.request_id
      });
    }
    if (payload.data === undefined) {
      throw new SupportApiError('support response is missing data', {
        status: response.status,
        code: 'INVALID_RESPONSE',
        requestId: payload.request_id
      });
    }
    return payload;
  }

  public async createSupportTicket(
    input: SupportCreateTicketInput,
    options: SupportRequestOptions = {}
  ): Promise<SupportApiResponse<SupportTicket>> {
    const body: Record<string, unknown> = {
      subject: requireSupportText(input.subject, 'subject', 512)
    };
    if (input.tenantId !== undefined) body.tenant_id = input.tenantId;
    if (input.requesterId !== undefined) body.requester_id = input.requesterId;
    if (input.assigneeId !== undefined) body.assignee_id = input.assigneeId;
    if (input.priority !== undefined) body.priority = requireSupportPriority(input.priority);
    const meta = supportCustomMeta(input.customMeta);
    if (meta !== undefined) body.custom_meta = meta;
    return this.request<SupportTicket>('POST', '/tickets', body, options);
  }

  public async listSupportTickets(
    query: SupportTicketQuery = {},
    options: SupportRequestOptions = {}
  ): Promise<SupportApiResponse<SupportTicket[]>> {
    if (query.status !== undefined) requireSupportStatus(query.status);
    if (query.priority !== undefined) requireSupportPriority(query.priority);
    requireSupportPageSize(query.limit, 'limit');
    requireSupportPageSize(query.offset, 'offset');
    const suffix = supportQuery({
      tenant_id: query.tenantId,
      requester_id: query.requesterId,
      assignee_id: query.assigneeId,
      status: query.status,
      priority: query.priority,
      q: query.q,
      after: query.after,
      limit: query.limit,
      offset: query.offset
    });
    return this.request<SupportTicket[]>('GET', `/tickets${suffix}`, undefined, options);
  }

  public async searchSupportTickets(
    query: SupportTicketSearchQuery,
    options: SupportRequestOptions = {}
  ): Promise<SupportApiResponse<SupportTicket[]>> {
    const term = requireSupportText(query.q, 'q', 256);
    const suffix = supportQuery({
      q: term,
      tenant_id: query.tenantId,
      requester_id: query.requesterId,
      assignee_id: query.assigneeId,
      status: query.status,
      priority: query.priority,
      after: query.after,
      limit: requireSupportPageSize(query.limit, 'limit'),
      offset: requireSupportPageSize(query.offset, 'offset')
    });
    if (query.status !== undefined) requireSupportStatus(query.status);
    if (query.priority !== undefined) requireSupportPriority(query.priority);
    return this.request<SupportTicket[]>('GET', `/tickets/search${suffix}`, undefined, options);
  }

  public async getSupportTicket(
    id: string,
    options: SupportRequestOptions = {}
  ): Promise<SupportApiResponse<SupportTicket>> {
    return this.request<SupportTicket>('GET', `/tickets/${encodeURIComponent(requireSupportId(id, 'ticketId'))}`, undefined, options);
  }

  public async updateSupportTicket(
    id: string,
    input: SupportUpdateTicketInput,
    options: SupportRequestOptions = {}
  ): Promise<SupportApiResponse<SupportTicket>> {
    const body: Record<string, unknown> = {};
    if (input.subject !== undefined) body.subject = requireSupportText(input.subject, 'subject', 512);
    if (input.priority !== undefined) body.priority = requireSupportPriority(input.priority);
    if (input.assigneeId !== undefined) body.assignee_id = input.assigneeId;
    const meta = supportCustomMeta(input.customMeta);
    if (meta !== undefined) body.custom_meta = meta;
    return this.request<SupportTicket>('PATCH', `/tickets/${encodeURIComponent(requireSupportId(id, 'ticketId'))}`, body, options);
  }

  public async setSupportTicketStatus(
    id: string,
    status: SupportTicketStatus | SupportStatusInput,
    options: SupportRequestOptions = {}
  ): Promise<SupportApiResponse<SupportTicket>> {
    const raw = typeof status === 'string' ? status : status.status;
    const body = { status: requireSupportStatus(raw) };
    return this.request<SupportTicket>(
      'POST',
      `/tickets/${encodeURIComponent(requireSupportId(id, 'ticketId'))}/status`,
      body,
      options
    );
  }

  public async assignSupportTicket(
    id: string,
    assignee: string | SupportAssignInput,
    options: SupportRequestOptions = {}
  ): Promise<SupportApiResponse<SupportTicket>> {
    const assigneeId = typeof assignee === 'string' ? assignee : assignee.assigneeId;
    const body = { assignee_id: requireSupportId(assigneeId, 'assigneeId') };
    return this.request<SupportTicket>(
      'POST',
      `/tickets/${encodeURIComponent(requireSupportId(id, 'ticketId'))}/assign`,
      body,
      options
    );
  }

  public async sendSupportReply(
    id: string,
    input: SupportReplyInput | string,
    options: SupportRequestOptions = {}
  ): Promise<SupportApiResponse<{ status: string }>> {
    const reply: SupportReplyInput = typeof input === 'string' ? { body: input } : input;
    const body: Record<string, unknown> = { body: requireSupportText(reply.body, 'body', SUPPORT_CHAT_BODY_MAX) };
    if (reply.visibility !== undefined) {
      if (reply.visibility !== 'public' && reply.visibility !== 'internal') {
        throw new SupportApiError('invalid visibility', { status: 0, code: 'INVALID_REQUEST' });
      }
      body.visibility = reply.visibility;
    }
    if (reply.attachments !== undefined) {
      if (reply.attachments.length > SUPPORT_ATTACHMENTS_MAX) {
        throw new SupportApiError(`attachments exceeds ${SUPPORT_ATTACHMENTS_MAX} entries`, {
          status: 0,
          code: 'INVALID_REQUEST'
        });
      }
      body.attachments = reply.attachments.map((item) => requireSupportId(item, 'attachment'));
    }
    return this.request<{ status: string }>(
      'POST',
      `/tickets/${encodeURIComponent(requireSupportId(id, 'ticketId'))}/replies`,
      body,
      options
    );
  }

  public async getSupportMessages(
    id: string,
    query: SupportMessagesQuery = {},
    options: SupportRequestOptions = {}
  ): Promise<SupportApiResponse<Message<ChatMessagePayload>[]>> {
    requireSupportPageSize(query.limit, 'limit');
    const suffix = supportQuery({ since_id: query.sinceId, before: query.before, limit: query.limit });
    return this.request<Message<ChatMessagePayload>[]>(
      'GET',
      `/tickets/${encodeURIComponent(requireSupportId(id, 'ticketId'))}/messages${suffix}`,
      undefined,
      options
    );
  }

  public async getSupportEvents(
    id: string,
    options: SupportRequestOptions = {}
  ): Promise<SupportApiResponse<SupportAuditEvent[]>> {
    return this.request<SupportAuditEvent[]>(
      'GET',
      `/tickets/${encodeURIComponent(requireSupportId(id, 'ticketId'))}/events`,
      undefined,
      options
    );
  }

  public async getSupportMetrics(
    options: SupportRequestOptions = {}
  ): Promise<SupportApiResponse<SupportMetricsSnapshot>> {
    return this.request<SupportMetricsSnapshot>('GET', '/metrics', undefined, options);
  }

  public async listSupportSLAPolicies(
    options: SupportRequestOptions = {}
  ): Promise<SupportApiResponse<SupportSLAPolicy[]>> {
    return this.request<SupportSLAPolicy[]>('GET', '/sla/policies', undefined, options);
  }

  public async upsertSupportSLAPolicy(
    input: SupportSLAPolicyInput,
    options: SupportRequestOptions = {}
  ): Promise<SupportApiResponse<SupportSLAPolicy>> {
    const body: Record<string, unknown> = {
      first_response_due: requireSupportText(input.firstResponseDue, 'firstResponseDue', 128),
      resolution_due: requireSupportText(input.resolutionDue, 'resolutionDue', 128)
    };
    if (input.tenantId !== undefined) body.tenant_id = input.tenantId;
    if (input.priority !== undefined) body.priority = requireSupportPriority(input.priority);
    if (input.escalationTargetIds !== undefined) {
      body.escalation_target_ids = input.escalationTargetIds.map((item) => requireSupportId(item, 'escalationTargetId'));
    }
    return this.request<SupportSLAPolicy>('POST', '/sla/policies', body, options);
  }

  public async listSupportOutbox(
    query: SupportOutboxQuery = {},
    options: SupportRequestOptions = {}
  ): Promise<SupportApiResponse<SupportOutboxMessage[]>> {
    const suffix = supportQuery({ limit: requireSupportPageSize(query.limit, 'limit') });
    return this.request<SupportOutboxMessage[]>('GET', `/notifications/outbox${suffix}`, undefined, options);
  }

  /** Uploads a file to a ticket room using the mounted FileServer attachment route. */
  public async uploadSupportAttachment(
    id: string,
    file: Blob,
    options: SupportRequestOptions = {}
  ): Promise<FileMetadata> {
    const ticketId = encodeURIComponent(requireSupportId(id, 'ticketId'));
    const headers = await this.headers();
    if (options.idempotencyKey) headers['Idempotency-Key'] = options.idempotencyKey;
    const ifMatch = supportIfMatch(options);
    if (ifMatch !== undefined) headers['If-Match'] = ifMatch;
    const form = new FormData();
    const name = typeof File !== 'undefined' && file instanceof File ? file.name : 'attachment';
    form.append('file', file, name);

    let response: Response;
    try {
      response = await this.getFetch()(
        `${this.apiBase}/tickets/${ticketId}/attachments`,
        { method: 'POST', headers, body: form, signal: options.signal }
      );
    } catch (error) {
      if (isAbortError(error)) throw error;
      throw new SupportApiError(toError(error).message, { status: 0, code: 'NETWORK_ERROR' });
    }

    let decoded: unknown;
    try {
      decoded = await response.json();
    } catch {
      throw new SupportApiError('invalid attachment response', {
        status: response.status,
        code: 'INVALID_RESPONSE'
      });
    }
    if (!response.ok) {
      const message = isRecord(decoded) && typeof decoded.error === 'string' ? decoded.error : `upload failed with status ${response.status}`;
      const code = isRecord(decoded) && isRecord(decoded.error) && typeof decoded.error.code === 'string' ? decoded.error.code : 'HTTP_ERROR';
      throw new SupportApiError(message, { status: response.status, code });
    }
    const metadata = isRecord(decoded) && isRecord(decoded.data) ? decoded.data : decoded;
    if (
      !isRecord(metadata) ||
      typeof metadata.id !== 'string' ||
      typeof metadata.room_id !== 'string' ||
      typeof metadata.file_name !== 'string'
    ) {
      throw new SupportApiError('invalid attachment response', {
        status: response.status,
        code: 'INVALID_RESPONSE'
      });
    }
    return metadata as unknown as FileMetadata;
  }

  private streamBase(base: string, target: 'ws' | 'http'): string {
    return target === 'ws' ? toWebSocketUrl(base) : toHttpUrl(base);
  }

  /** Subscribes to a ticket room. Returns a callable subscription with unsubscribe() and ready. */
  public subscribeSupportEvents(
    ticketId: string,
    listener: SupportEventListener,
    options: SupportSubscribeOptions = {}
  ): SupportEventSubscription {
    const id = requireSupportId(ticketId, 'ticketId');
    const protocol = options.protocol ?? this.protocol;
    const query = new URLSearchParams({ room: `ticket:${id}` });
    let websocket: WebSocket | null = null;
    let eventsource: EventSource | null = null;
    let closed = false;

    const unsubscribe = (): void => {
      if (closed) return;
      closed = true;
      if (options.signal) options.signal.removeEventListener('abort', unsubscribe);
      if (websocket) websocket.close();
      if (eventsource) eventsource.close();
      websocket = null;
      eventsource = null;
    };

    const ready = (async (): Promise<void> => {
      if (this.tokenProvider) {
        const token = await this.tokenProvider();
        if (token) query.set('token', token);
      }
      if (closed) return;

      const reportError = (message: string, code: string): void => {
        if (!closed) options.onError?.(new SupportApiError(message, { status: 0, code }));
      };

      if (protocol === 'ws') {
        const url = `${this.streamBase(this.wsBase, 'ws')}/ws?${query.toString()}`;
        websocket = new WebSocket(url);
        websocket.onmessage = (event: MessageEvent<string>) => {
          if (closed) return;
          try {
            listener(parseSupportStreamEvent(event.data));
          } catch (error) {
            reportError(toError(error).message, 'INVALID_RESPONSE');
          }
        };
        websocket.onerror = () => reportError('support stream error', 'STREAM_ERROR');
        websocket.onclose = () => reportError('support stream closed', 'STREAM_CLOSED');
        return;
      }

      const url = `${this.streamBase(this.sseBase, 'http')}/sse?${query.toString()}`;
      eventsource = new EventSource(url);
      const types = ['chat_message', 'ticket_event', 'presence', 'typing'];
      for (const type of types) {
        eventsource.addEventListener(type, (event: Event) => {
          if (closed) return;
          try {
            listener(parseSupportStreamEvent((event as MessageEvent<string>).data));
          } catch (error) {
            reportError(toError(error).message, 'INVALID_RESPONSE');
          }
        });
      }
      eventsource.onerror = () => reportError('support stream error', 'STREAM_ERROR');
    })();

    ready.catch((error: unknown) => {
      if (!closed) options.onError?.(toError(error));
    });

    if (options.signal) {
      if (options.signal.aborted) unsubscribe();
      else options.signal.addEventListener('abort', unsubscribe, { once: true });
    }

    return Object.assign(unsubscribe, { unsubscribe, close: unsubscribe, ready });
  }
}

/** Creates a namespaced SupportClient for the support REST API. */
export function createSupportClient(options: SupportClientOptions = {}): SupportClient {
  return new SupportClient(options);
}

/** Default REST base path for the namespaced meeting API. */
export const DEFAULT_MEETING_API_BASE = '/api/v1/meetings';

const MEETING_ID_MAX = 128;
const MEETING_NAME_MAX = 200;
const MEETING_DISPLAY_NAME_MAX = 120;
const MEETING_SDP_MAX = 64 << 10;
const MEETING_CANDIDATE_MAX = 4096;
const MEETING_CONTENT_TYPE_MAX = 128;
const MEETING_PAGE_SIZE_MAX = 100;
const MEETING_ID_PATTERN = /^[A-Za-z0-9_.:-]+$/;
const MEETING_ROOM_STATUSES: readonly MeetingRoomStatus[] = ['active', 'ended'];

/** Error returned for non-2xx meeting responses, invalid envelopes, and invalid signals. */
export class MeetingApiError extends Error {
  readonly status: number;
  readonly code: string;
  readonly requestId?: string;

  constructor(message: string, options: { status: number; code: string; requestId?: string }) {
    super(message);
    this.name = 'MeetingApiError';
    this.status = options.status;
    this.code = options.code;
    this.requestId = options.requestId;
  }
}

function meetingInvalid(message: string, code = 'INVALID_REQUEST'): MeetingApiError {
  return new MeetingApiError(message, { status: 0, code });
}

function requireMeetingId(value: string, label: string): string {
  const trimmed = typeof value === 'string' ? value.trim() : '';
  if (!trimmed || trimmed.length > MEETING_ID_MAX || !MEETING_ID_PATTERN.test(trimmed)) {
    throw meetingInvalid(`${label} is invalid`);
  }
  return trimmed;
}

function requireMeetingName(value: string, label: string, max: number): string {
  const trimmed = typeof value === 'string' ? value.trim() : '';
  if (!trimmed) throw meetingInvalid(`${label} is required`);
  if (textLength(trimmed) > max) throw meetingInvalid(`${label} exceeds ${max} characters`);
  return trimmed;
}

function requireMeetingStatus(value: string): MeetingRoomStatus {
  if (!MEETING_ROOM_STATUSES.includes(value as MeetingRoomStatus)) {
    throw meetingInvalid(`invalid status "${value}"`);
  }
  return value as MeetingRoomStatus;
}

function requireMeetingPageSize(value: number | undefined, label: string): number | undefined {
  if (value === undefined) return undefined;
  if (!Number.isSafeInteger(value) || value < 0 || value > MEETING_PAGE_SIZE_MAX) {
    throw meetingInvalid(`${label} must be an integer between 0 and ${MEETING_PAGE_SIZE_MAX}`);
  }
  return value;
}

function meetingRoomPath(roomId: string): string {
  return `/rooms/${encodeURIComponent(requireMeetingId(roomId, 'roomId'))}`;
}

function meetingRecordingPath(roomId: string, recordingId: string): string {
  return `${meetingRoomPath(roomId)}/recordings/${encodeURIComponent(requireMeetingId(recordingId, 'recordingId'))}`;
}

function isMeetingRoom(value: unknown): value is MeetingRoom {
  if (!isRecord(value)) return false;
  return (
    typeof value.id === 'string' &&
    typeof value.name === 'string' &&
    typeof value.host_id === 'string' &&
    (value.status === 'active' || value.status === 'ended') &&
    Number.isSafeInteger(value.version) &&
    typeof value.created_at === 'string' &&
    (value.tenant_id === undefined || typeof value.tenant_id === 'string') &&
    (value.presenter_id === undefined || typeof value.presenter_id === 'string') &&
    (value.ended_at === undefined || typeof value.ended_at === 'string')
  );
}

function isMeetingParticipant(value: unknown): value is MeetingParticipant {
  if (!isRecord(value)) return false;
  return (
    typeof value.id === 'string' &&
    typeof value.room_id === 'string' &&
    typeof value.user_id === 'string' &&
    typeof value.display_name === 'string' &&
    (value.role === 'host' || value.role === 'presenter' || value.role === 'viewer') &&
    typeof value.muted === 'boolean' &&
    typeof value.hand_raised === 'boolean' &&
    typeof value.joined_at === 'string' &&
    (value.left_at === undefined || typeof value.left_at === 'string')
  );
}

/** Decodes and validates a signalling frame received from the meeting server. */
export function parseMeetingSignalEnvelope(raw: string): MeetingSignalEnvelope {
  let decoded: unknown;
  try {
    decoded = JSON.parse(raw);
  } catch {
    throw meetingInvalid('invalid meeting signal envelope', 'INVALID_RESPONSE');
  }
  if (!isRecord(decoded) || typeof decoded.type !== 'string' || !decoded.type) {
    throw meetingInvalid('invalid meeting signal envelope', 'INVALID_RESPONSE');
  }

  const envelope = decoded as unknown as MeetingSignalEnvelope;
  for (const key of ['from', 'to', 'sdp', 'candidate', 'sdp_mid', 'code', 'message'] as const) {
    const value = envelope[key];
    if (value !== undefined && typeof value !== 'string') {
      throw meetingInvalid(`invalid meeting signal field "${key}"`, 'INVALID_RESPONSE');
    }
  }
  if (
    envelope.sdp_mline_index !== undefined &&
    (!Number.isSafeInteger(envelope.sdp_mline_index) || envelope.sdp_mline_index < 0)
  ) {
    throw meetingInvalid('invalid meeting signal field "sdp_mline_index"', 'INVALID_RESPONSE');
  }
  if (envelope.room !== undefined && !isMeetingRoom(envelope.room)) {
    throw meetingInvalid('invalid meeting room in signal envelope', 'INVALID_RESPONSE');
  }
  if (envelope.participant !== undefined && !isMeetingParticipant(envelope.participant)) {
    throw meetingInvalid('invalid meeting participant in signal envelope', 'INVALID_RESPONSE');
  }
  if (
    envelope.participants !== undefined &&
    (!Array.isArray(envelope.participants) || !envelope.participants.every(isMeetingParticipant))
  ) {
    throw meetingInvalid('invalid meeting participants in signal envelope', 'INVALID_RESPONSE');
  }
  if (envelope.error !== undefined) {
    if (
      !isRecord(envelope.error) ||
      typeof envelope.error.code !== 'string' ||
      typeof envelope.error.message !== 'string'
    ) {
      throw meetingInvalid('invalid meeting signal error', 'INVALID_RESPONSE');
    }
  }
  return envelope;
}

/** Validates a client-side signalling message before it is sent. */
export function validateMeetingSignalMessage(value: unknown): MeetingSignalMessage {
  if (!isRecord(value) || typeof value.type !== 'string') {
    throw meetingInvalid('meeting signal message must be an object with a type');
  }
  const message = value as Record<string, unknown> & { type: string };
  const fields = (allowed: readonly string[]): void => {
    const permitted = new Set<string>(['type', ...allowed]);
    for (const key of Object.keys(message)) {
      if (!permitted.has(key)) throw meetingInvalid(`unexpected meeting signal field "${key}"`);
    }
  };
  const id = (key: string): string => {
    const raw = message[key];
    if (typeof raw !== 'string') throw meetingInvalid(`${key} is required`);
    return requireMeetingId(raw, key);
  };
  const text = (key: string, label: string, max: number): string => {
    const raw = message[key];
    if (typeof raw !== 'string' || !raw.trim() || textLength(raw.trim()) > max) {
      throw meetingInvalid(`${label} is invalid`);
    }
    return raw.trim();
  };
  const flag = (key: string): boolean => {
    const raw = message[key];
    if (typeof raw !== 'boolean') throw meetingInvalid(`${key} must be a boolean`);
    return raw;
  };

  switch (message.type) {
    case 'offer':
    case 'answer':
      fields(['to', 'sdp']);
      id('to');
      text('sdp', 'sdp', MEETING_SDP_MAX);
      break;
    case 'ice':
      fields(['to', 'candidate', 'sdp_mid', 'sdp_mline_index']);
      id('to');
      {
        const candidate = message.candidate;
        const sdpMid = message.sdp_mid;
        if (candidate !== undefined && typeof candidate !== 'string') {
          throw meetingInvalid('candidate must be a string');
        }
        if (typeof candidate === 'string' && textLength(candidate) > MEETING_CANDIDATE_MAX) {
          throw meetingInvalid('candidate exceeds 4096 characters');
        }
        if (sdpMid !== undefined && typeof sdpMid !== 'string') {
          throw meetingInvalid('sdp_mid must be a string');
        }
        if (!(typeof candidate === 'string' && candidate.trim()) && !(typeof sdpMid === 'string' && sdpMid.trim())) {
          throw meetingInvalid('a candidate or sdp_mid is required');
        }
        if (
          message.sdp_mline_index !== undefined &&
          (!Number.isSafeInteger(message.sdp_mline_index) || (message.sdp_mline_index as number) < 0)
        ) {
          throw meetingInvalid('sdp_mline_index must be a non-negative integer');
        }
      }
      break;
    case 'present_start':
    case 'present_stop':
    case 'recording_start':
    case 'leave':
      fields([]);
      break;
    case 'mute':
      fields(['participant_id', 'muted']);
      id('participant_id');
      flag('muted');
      break;
    case 'kick':
      fields(['participant_id']);
      id('participant_id');
      break;
    case 'raise_hand':
      fields(['participant_id', 'raised']);
      id('participant_id');
      flag('raised');
      break;
    case 'recording_stop':
      fields(['recording_id']);
      id('recording_id');
      break;
    case 'segment':
      fields(['recording_id', 'file_id', 'content_type', 'duration_ms']);
      id('recording_id');
      id('file_id');
      text('content_type', 'content_type', MEETING_CONTENT_TYPE_MAX);
      if (!Number.isSafeInteger(message.duration_ms) || (message.duration_ms as number) < 0) {
        throw meetingInvalid('duration_ms must be a non-negative integer');
      }
      break;
    default:
      throw meetingInvalid(`unsupported meeting signal type "${message.type}"`);
  }
  return value as MeetingSignalMessage;
}

/** Namespaced client for the mountable /api/v1/meetings REST surface. */
export class MeetingClient {
  private readonly apiBase: string;
  private readonly wsBase: string;
  private readonly tokenProvider?: MeetingTokenProvider;
  private readonly fetchImpl?: typeof fetch;

  constructor(options: MeetingClientOptions = {}) {
    const base = (options.apiBase || DEFAULT_MEETING_API_BASE).replace(/\/+$/, '');
    this.apiBase = base;
    this.wsBase = (options.wsBase || base).replace(/\/+$/, '');
    this.tokenProvider = options.authTokenProvider;
    this.fetchImpl = options.fetch;
  }

  private async headers(extra: Record<string, string> = {}): Promise<Record<string, string>> {
    const headers: Record<string, string> = { Accept: 'application/json', ...extra };
    if (this.tokenProvider) {
      const token = await this.tokenProvider();
      if (token) headers.Authorization = `Bearer ${token}`;
    }
    return headers;
  }

  private getFetch(): typeof fetch {
    const impl = this.fetchImpl ?? globalThis.fetch;
    if (typeof impl !== 'function') {
      throw new MeetingApiError('fetch is unavailable', { status: 0, code: 'FETCH_UNAVAILABLE' });
    }
    return impl;
  }

  private async request<T>(
    method: string,
    path: string,
    body: Record<string, unknown> | undefined,
    options: MeetingRequestOptions
  ): Promise<MeetingApiResponse<T>> {
    const headers = await this.headers(body === undefined ? {} : { 'Content-Type': 'application/json' });
    if (options.idempotencyKey) headers['Idempotency-Key'] = options.idempotencyKey;

    let response: Response;
    try {
      response = await this.getFetch()(this.apiBase + path, {
        method,
        headers,
        body: body === undefined ? undefined : JSON.stringify(body),
        signal: options.signal
      });
    } catch (error) {
      if (isAbortError(error)) throw error;
      throw new MeetingApiError(toError(error).message, { status: 0, code: 'NETWORK_ERROR' });
    }

    let payload: MeetingApiResponse<T>;
    try {
      const decoded: unknown = await response.json();
      if (!isRecord(decoded)) throw new Error('response is not an object');
      payload = decoded as MeetingApiResponse<T>;
    } catch (error) {
      if (isAbortError(error)) throw error;
      throw new MeetingApiError('invalid meeting response', {
        status: response.status,
        code: 'INVALID_RESPONSE'
      });
    }

    if (payload.error) {
      throw new MeetingApiError(payload.error.message || 'meeting request failed', {
        status: response.status,
        code: payload.error.code || 'UNKNOWN',
        requestId: payload.request_id
      });
    }
    if (!response.ok) {
      throw new MeetingApiError(`meeting request failed with status ${response.status}`, {
        status: response.status,
        code: 'HTTP_ERROR',
        requestId: payload.request_id
      });
    }
    if (payload.data === undefined) {
      throw new MeetingApiError('meeting response is missing data', {
        status: response.status,
        code: 'INVALID_RESPONSE',
        requestId: payload.request_id
      });
    }
    return payload;
  }

  public async createMeetingRoom(
    name: string,
    options: MeetingRequestOptions = {}
  ): Promise<MeetingApiResponse<MeetingRoom>> {
    return this.request<MeetingRoom>('POST', '/rooms', { name: requireMeetingName(name, 'name', MEETING_NAME_MAX) }, options);
  }

  public async listMeetingRooms(
    query: MeetingRoomQuery = {},
    options: MeetingRequestOptions = {}
  ): Promise<MeetingApiResponse<MeetingRoom[]>> {
    if (query.status !== undefined) requireMeetingStatus(query.status);
    const suffix = querySuffix({
      tenant_id: query.tenantId,
      status: query.status,
      limit: requireMeetingPageSize(query.limit, 'limit'),
      offset: requireMeetingPageSize(query.offset, 'offset')
    });
    return this.request<MeetingRoom[]>('GET', `/rooms${suffix}`, undefined, options);
  }

  public async getMeetingRoom(
    id: string,
    options: MeetingRequestOptions = {}
  ): Promise<MeetingApiResponse<MeetingRoom>> {
    return this.request<MeetingRoom>('GET', meetingRoomPath(id), undefined, options);
  }

  public async endMeetingRoom(
    id: string,
    options: MeetingRequestOptions = {}
  ): Promise<MeetingApiResponse<MeetingRoom>> {
    return this.request<MeetingRoom>('DELETE', meetingRoomPath(id), undefined, options);
  }

  public async listMeetingParticipants(
    roomId: string,
    options: MeetingRequestOptions = {}
  ): Promise<MeetingApiResponse<MeetingParticipant[]>> {
    return this.request<MeetingParticipant[]>('GET', `${meetingRoomPath(roomId)}/participants`, undefined, options);
  }

  public async setMeetingPresenter(
    roomId: string,
    participantId: string,
    options: MeetingRequestOptions = {}
  ): Promise<MeetingApiResponse<MeetingRoom>> {
    return this.request<MeetingRoom>(
      'POST',
      `${meetingRoomPath(roomId)}/presenter`,
      { participant_id: requireMeetingId(participantId, 'participantId') },
      options
    );
  }

  public async muteMeetingParticipant(
    roomId: string,
    participantId: string,
    muted: boolean,
    options: MeetingRequestOptions = {}
  ): Promise<MeetingApiResponse<MeetingParticipant>> {
    if (typeof muted !== 'boolean') throw meetingInvalid('muted must be a boolean');
    return this.request<MeetingParticipant>(
      'POST',
      `${meetingRoomPath(roomId)}/mute`,
      { participant_id: requireMeetingId(participantId, 'participantId'), muted },
      options
    );
  }

  public async kickMeetingParticipant(
    roomId: string,
    participantId: string,
    options: MeetingRequestOptions = {}
  ): Promise<MeetingApiResponse<{ status: string }>> {
    return this.request<{ status: string }>(
      'POST',
      `${meetingRoomPath(roomId)}/kick`,
      { participant_id: requireMeetingId(participantId, 'participantId') },
      options
    );
  }

  public async raiseMeetingHand(
    roomId: string,
    participantId: string,
    raised: boolean,
    options: MeetingRequestOptions = {}
  ): Promise<MeetingApiResponse<MeetingParticipant>> {
    if (typeof raised !== 'boolean') throw meetingInvalid('raised must be a boolean');
    return this.request<MeetingParticipant>(
      'POST',
      `${meetingRoomPath(roomId)}/hand`,
      { participant_id: requireMeetingId(participantId, 'participantId'), raised },
      options
    );
  }

  public async startMeetingRecording(
    roomId: string,
    options: MeetingRequestOptions = {}
  ): Promise<MeetingApiResponse<MeetingRecording>> {
    return this.request<MeetingRecording>('POST', `${meetingRoomPath(roomId)}/recordings`, undefined, options);
  }

  public async listMeetingRecordings(
    roomId: string,
    options: MeetingRequestOptions = {}
  ): Promise<MeetingApiResponse<MeetingRecording[]>> {
    return this.request<MeetingRecording[]>('GET', `${meetingRoomPath(roomId)}/recordings`, undefined, options);
  }

  public async getMeetingRecording(
    roomId: string,
    recordingId: string,
    options: MeetingRequestOptions = {}
  ): Promise<MeetingApiResponse<MeetingRecording>> {
    return this.request<MeetingRecording>('GET', meetingRecordingPath(roomId, recordingId), undefined, options);
  }

  public async stopMeetingRecording(
    roomId: string,
    recordingId: string,
    options: MeetingRequestOptions = {}
  ): Promise<MeetingApiResponse<MeetingRecording>> {
    return this.request<MeetingRecording>(
      'POST',
      `${meetingRecordingPath(roomId, recordingId)}/stop`,
      undefined,
      options
    );
  }

  public async addMeetingRecordingSegment(
    roomId: string,
    recordingId: string,
    input: MeetingRecordingSegmentInput,
    options: MeetingRequestOptions = {}
  ): Promise<MeetingApiResponse<MeetingRecordingSegment>> {
    if (!isRecord(input)) throw meetingInvalid('input is required');
    const body = {
      file_id: requireMeetingId(input.fileId, 'fileId'),
      content_type: requireMeetingName(input.contentType, 'contentType', MEETING_CONTENT_TYPE_MAX),
      duration_ms: input.durationMs
    };
    if (!Number.isSafeInteger(body.duration_ms) || body.duration_ms < 0) {
      throw meetingInvalid('durationMs must be a non-negative integer');
    }
    return this.request<MeetingRecordingSegment>(
      'POST',
      `${meetingRecordingPath(roomId, recordingId)}/segments`,
      body,
      options
    );
  }

  public async listMeetingRecordingSegments(
    roomId: string,
    recordingId: string,
    options: MeetingRequestOptions = {}
  ): Promise<MeetingApiResponse<MeetingRecordingSegment[]>> {
    return this.request<MeetingRecordingSegment[]>(
      'GET',
      `${meetingRecordingPath(roomId, recordingId)}/segments`,
      undefined,
      options
    );
  }

  public async listMeetingEvents(
    roomId: string,
    query: MeetingEventsQuery = {},
    options: MeetingRequestOptions = {}
  ): Promise<MeetingApiResponse<MeetingEvent[]>> {
    const suffix = querySuffix({
      limit: requireMeetingPageSize(query.limit, 'limit'),
      offset: requireMeetingPageSize(query.offset, 'offset')
    });
    return this.request<MeetingEvent[]>('GET', `${meetingRoomPath(roomId)}/events${suffix}`, undefined, options);
  }

  public async getMeetingMetrics(
    options: MeetingRequestOptions = {}
  ): Promise<MeetingApiResponse<MeetingMetricsSnapshot>> {
    return this.request<MeetingMetricsSnapshot>('GET', '/metrics', undefined, options);
  }
}

/** WebSocket signalling helper for a single meeting room. */
export class MeetingSignalClient {
  readonly ready: Promise<void>;

  private ws: WebSocket | null = null;
  private readonly handlers = new Set<MeetingSignalHandler>();
  private readonly onError?: (error: Error) => void;
  private closed = false;

  constructor(options: MeetingSignalClientOptions) {
    if (!isRecord(options)) throw meetingInvalid('meeting signal options are required');
    const roomId = requireMeetingId(options.roomId, 'roomId');
    const name = requireMeetingName(options.name, 'name', MEETING_DISPLAY_NAME_MAX);
    if (options.presenter !== undefined && typeof options.presenter !== 'boolean') {
      throw meetingInvalid('presenter must be a boolean');
    }
    this.onError = options.onError;

    const query = new URLSearchParams({ room: roomId, name });
    if (options.presenter !== undefined) query.set('presenter', String(options.presenter));
    const base = toWebSocketUrl(options.wsBase || options.apiBase || DEFAULT_MEETING_API_BASE);

    const open = (token?: string): void => {
      if (this.closed) return;
      const urlQuery = new URLSearchParams(query);
      if (token) urlQuery.set('token', token);
      try {
        this.ws = new WebSocket(`${base}/signal?${urlQuery.toString()}`);
      } catch (error) {
        this.reportError(error);
        return;
      }
      this.ws.onmessage = (event: MessageEvent<string>) => {
        if (this.closed) return;
        try {
          const envelope = parseMeetingSignalEnvelope(event.data);
          for (const handler of [...this.handlers]) handler(envelope);
        } catch (error) {
          this.reportError(error);
        }
      };
      this.ws.onerror = () => {
        this.reportError(new MeetingApiError('meeting signal error', { status: 0, code: 'SIGNAL_ERROR' }));
      };
    };

    const provider = options.authTokenProvider;
    if (!provider) {
      open();
      this.ready = Promise.resolve();
      return;
    }

    let tokenResult: string | undefined | Promise<string | undefined>;
    try {
      tokenResult = provider();
    } catch (error) {
      this.ready = Promise.reject(toError(error));
      this.ready.catch(() => {});
      return;
    }
    if (typeof tokenResult === 'string') {
      open(tokenResult);
      this.ready = Promise.resolve();
      return;
    }
    this.ready = Promise.resolve(tokenResult).then(
      (token) => {
        open(token || undefined);
      },
      (error: unknown) => {
        this.reportError(error);
        throw toError(error);
      }
    );
    this.ready.catch(() => {});
  }

  private reportError(error: unknown): void {
    this.onError?.(toError(error));
  }

  /** Sends a validated signalling frame to the room. */
  public send(message: MeetingSignalMessage): void {
    const validated = validateMeetingSignalMessage(message);
    if (!this.ws || this.ws.readyState !== 1) {
      throw new MeetingApiError('meeting signal socket is not open', { status: 0, code: 'SOCKET_CLOSED' });
    }
    try {
      this.ws.send(JSON.stringify(validated));
    } catch (error) {
      throw new MeetingApiError(toError(error).message, { status: 0, code: 'SIGNAL_ERROR' });
    }
  }

  /** Subscribes to decoded server envelopes; returns an unsubscribe function. */
  public onMessage(handler: MeetingSignalHandler): () => void {
    this.handlers.add(handler);
    return () => {
      this.handlers.delete(handler);
    };
  }

  /** Closes the signalling socket and drops all handlers. */
  public close(): void {
    if (this.closed) return;
    this.closed = true;
    if (this.ws) {
      this.ws.onmessage = null;
      this.ws.onerror = null;
      this.ws.close();
      this.ws = null;
    }
    this.handlers.clear();
  }
}

/** Creates a namespaced MeetingClient for the meeting REST API. */
export function createMeetingClient(options: MeetingClientOptions = {}): MeetingClient {
  return new MeetingClient(options);
}

/** Creates a signalling helper for a single meeting room. */
export function createMeetingSignalClient(options: MeetingSignalClientOptions): MeetingSignalClient {
  return new MeetingSignalClient(options);
}

export class VerityStreamClient {
  private opts: Required<
    Omit<ClientOptions, 'token' | 'userName' | 'apiBase' | 'meetingWsBase' | 'meetingAuthTokenProvider'>
  > &
    Pick<ClientOptions, 'apiBase' | 'meetingWsBase' | 'meetingAuthTokenProvider'> & {
      token?: string;
      userName?: string;
    };

  private readonly meeting: MeetingClient;
  private ws: WebSocket | null = null;
  private sse: EventSource | null = null;
  private messageListeners = new Set<MessageListener>();
  private tokenListeners = new Map<string, Set<TokenListener>>();
  private statusListeners = new Set<StatusListener>();

  // In-memory token stream buffers: streamID -> accumulated string
  private streamBuffers = new Map<string, string>();
  private lastMessageId: string | null = null;
  private reconnectAttempts = 0;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private isDestroyed = false;

  constructor(options: ClientOptions) {
    this.opts = {
      url: options.url.replace(/\/$/, ''),
      room: options.room,
      userId: options.userId,
      userName: options.userName || options.userId,
      token: options.token,
      protocol: options.protocol || 'ws',
      fileEndpoint: (options.fileEndpoint || '/api/files').replace(/\/$/, ''),
      historyEndpoint: (options.historyEndpoint || '/history').replace(/\/$/, ''),
      autoReconnect: options.autoReconnect ?? true,
      reconnectInterval: options.reconnectInterval ?? 2000,
      maxReconnectAttempts: options.maxReconnectAttempts ?? 10
    };
    this.meeting = new MeetingClient({
      apiBase: options.apiBase,
      wsBase: options.meetingWsBase,
      authTokenProvider:
        options.meetingAuthTokenProvider ?? (options.token ? () => options.token : undefined)
    });

    this.connect();
  }

  /**
   * Connect or reconnect to the VerityStream server.
   */
  public connect(): void {
    if (this.isDestroyed) return;
    this.cleanup();

    if (this.opts.protocol === 'ws') {
      this.connectWebSocket();
    } else {
      this.connectSSE();
    }
  }

  private connectWebSocket(): void {
    let wsUrl = this.opts.url;
    if (wsUrl.startsWith('http://')) wsUrl = wsUrl.replace('http://', 'ws://');
    if (wsUrl.startsWith('https://')) wsUrl = wsUrl.replace('https://', 'wss://');
    if (!wsUrl.startsWith('ws://') && !wsUrl.startsWith('wss://')) {
      wsUrl = (typeof location !== 'undefined' && location.protocol === 'https:' ? 'wss://' : 'ws://') + wsUrl;
    }

    const query = new URLSearchParams({
      room: this.opts.room,
      user: this.opts.userId,
      name: this.opts.userName || this.opts.userId
    });
    if (this.opts.token) query.set('token', this.opts.token);
    if (this.lastMessageId) query.set('since_id', this.lastMessageId);

    const fullUrl = `${wsUrl}/ws?${query.toString()}`;
    this.notifyStatus(false, 'Connecting (WS)...');

    try {
      this.ws = new WebSocket(fullUrl);

      this.ws.onopen = () => {
        this.reconnectAttempts = 0;
        this.notifyStatus(true, 'Connected (WS)');
      };

      this.ws.onmessage = (event) => {
        try {
          const msg: Message = JSON.parse(event.data);
          this.handleIncoming(msg);
        } catch {
          // Ignore invalid parse
        }
      };

      this.ws.onclose = () => {
        this.notifyStatus(false, 'Disconnected');
        this.scheduleReconnect();
      };

      this.ws.onerror = () => {
        this.notifyStatus(false, 'Connection Error');
      };
    } catch (err) {
      this.notifyStatus(false, 'Failed to connect');
      this.scheduleReconnect();
    }
  }

  private connectSSE(): void {
    let httpUrl = this.opts.url;
    if (httpUrl.startsWith('ws://')) httpUrl = httpUrl.replace('ws://', 'http://');
    if (httpUrl.startsWith('wss://')) httpUrl = httpUrl.replace('wss://', 'https://');

    const query = new URLSearchParams({
      room: this.opts.room,
      user: this.opts.userId
    });
    if (this.opts.token) query.set('token', this.opts.token);
    if (this.lastMessageId) query.set('since_id', this.lastMessageId);

    const fullUrl = `${httpUrl}/sse?${query.toString()}`;
    this.notifyStatus(false, 'Connecting (SSE)...');

    try {
      this.sse = new EventSource(fullUrl);

      this.sse.onopen = () => {
        this.reconnectAttempts = 0;
        this.notifyStatus(true, 'Connected (SSE)');
      };

      const eventTypes = ['text', 'stream_token', 'stream_end', 'file_share', 'presence', 'typing', 'system', 'chat_message', 'ticket_event'];
      eventTypes.forEach((evt) => {
        this.sse?.addEventListener(evt, (e) => {
          try {
            const msg: Message = JSON.parse((e as MessageEvent).data);
            this.handleIncoming(msg);
          } catch {
            // Ignore
          }
        });
      });

      this.sse.onerror = () => {
        this.notifyStatus(false, 'SSE Offline');
        this.scheduleReconnect();
      };
    } catch {
      this.notifyStatus(false, 'Failed to init SSE');
      this.scheduleReconnect();
    }
  }

  private handleIncoming(msg: Message): void {
    if (msg.id) {
      this.lastMessageId = msg.id;
    }

    // 1. Dispatch to general message listeners
    this.messageListeners.forEach((fn) => fn(msg));

    // 2. Specialized token stream processing
    if (msg.type === 'stream_token' || msg.type === 'stream_end') {
      const payload: StreamTokenPayload =
        typeof msg.payload === 'string' ? JSON.parse(msg.payload) : msg.payload;

      const current = (this.streamBuffers.get(payload.stream_id) || '') + (payload.chunk || '');
      this.streamBuffers.set(payload.stream_id, current);

      const listeners = this.tokenListeners.get(payload.stream_id);
      if (listeners) {
        listeners.forEach((fn) => fn(payload, current));
      }

      // Wildcard stream listener
      const anyStreamListeners = this.tokenListeners.get('*');
      if (anyStreamListeners) {
        anyStreamListeners.forEach((fn) => fn(payload, current));
      }

      if (msg.type === 'stream_end' || payload.done) {
        // Stream completed
      }
    }
  }

  private scheduleReconnect(): void {
    if (this.isDestroyed || !this.opts.autoReconnect) return;
    if (this.reconnectAttempts >= this.opts.maxReconnectAttempts) {
      this.notifyStatus(false, 'Max reconnect attempts reached');
      return;
    }

    if (this.reconnectTimer) clearTimeout(this.reconnectTimer);
    const delay = this.opts.reconnectInterval * Math.min(Math.pow(1.5, this.reconnectAttempts), 5);
    this.reconnectAttempts++;

    this.reconnectTimer = setTimeout(() => {
      this.connect();
    }, delay);
  }

  private notifyStatus(connected: boolean, status: string): void {
    this.statusListeners.forEach((fn) => fn(connected, status));
  }

  /**
   * Send a standard text chat message.
   */
  public sendText(text: string): boolean {
    return this.publish('text', text);
  }

  /**
   * Send a typed support chat message in a ticket or general chat room.
   */
  public sendChat(payload: ChatMessagePayload): boolean {
    const body = payload?.body?.trim();
    if (!body) {
      console.warn('[VerityStream] sendChat requires a non-empty body');
      return false;
    }
    return this.publish('chat_message', { ...payload, body });
  }

  /**
   * Send a typing indicator update.
   */
  public sendTyping(isTyping: boolean): boolean {
    return this.publish('typing', { user_id: this.opts.userId, is_typing: isTyping });
  }

  /**
   * Broadcast a custom message.
   */
  public publish<T = unknown>(type: Message['type'], payload: T): boolean {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) {
      console.warn('[VerityStream] Cannot publish in SSE or disconnected mode');
      return false;
    }

    const msg: Message<T> = {
      room_id: this.opts.room,
      sender_id: this.opts.userId,
      sender_name: this.opts.userName,
      type,
      payload,
      created_at: new Date().toISOString()
    };

    this.ws.send(JSON.stringify(msg));
    return true;
  }

  private getHttpBaseUrl(): string {
    let httpUrl = this.opts.url;
    if (httpUrl.startsWith('ws://')) httpUrl = httpUrl.replace('ws://', 'http://');
    if (httpUrl.startsWith('wss://')) httpUrl = httpUrl.replace('wss://', 'https://');
    return httpUrl;
  }

  private getAuthHeaders(extra: Record<string, string> = {}): Record<string, string> {
    const headers: Record<string, string> = { ...extra };
    if (this.opts.token) {
      headers['Authorization'] = `Bearer ${this.opts.token}`;
    }
    return headers;
  }

  /**
   * Upload a file in multi-part chunks with progress tracking.
   */
  public async uploadFile(
    file: File | Blob,
    fileName: string,
    onProgress?: (percent: number, currentChunk: number, totalChunks: number) => void,
    chunkSize = 256 * 1024 // 256 KB
  ): Promise<FileMetadata> {
    const httpUrl = this.getHttpBaseUrl();
    const totalChunks = Math.max(1, Math.ceil(file.size / chunkSize));
    const uploadId = 'up_' + Date.now() + '_' + Math.random().toString(36).substring(2, 8);

    for (let i = 0; i < totalChunks; i++) {
      const start = i * chunkSize;
      const end = Math.min(start + chunkSize, file.size);
      const chunk = file.slice(start, end);

      const query = new URLSearchParams({
        upload_id: uploadId,
        chunk_index: String(i),
        room: this.opts.room
      });
      const chunkUrl = `${httpUrl}${this.opts.fileEndpoint}/chunk?${query.toString()}`;
      const res = await fetch(chunkUrl, {
        method: 'POST',
        headers: this.getAuthHeaders(),
        body: chunk
      });

      if (!res.ok) {
        throw new Error(`Chunk ${i} upload failed with status ${res.status}`);
      }

      const percent = Math.round(((i + 1) / totalChunks) * 100);
      onProgress?.(percent, i + 1, totalChunks);
    }

    // Finalize assembly
    const completeUrl = `${httpUrl}${this.opts.fileEndpoint}/complete`;
    const completeRes = await fetch(completeUrl, {
      method: 'POST',
      headers: this.getAuthHeaders({ 'Content-Type': 'application/json' }),
      body: JSON.stringify({
        upload_id: uploadId,
        room_id: this.opts.room,
        uploader_id: this.opts.userId,
        file_name: fileName,
        content_type: file.type || 'application/octet-stream',
        total_chunks: totalChunks
      })
    });

    if (!completeRes.ok) {
      throw new Error(`File assembly failed with status ${completeRes.status}`);
    }

    return completeRes.json();
  }

  /**
   * Delete a stored file by ID.
   */
  public async deleteFile(fileId: string): Promise<void> {
    const httpUrl = this.getHttpBaseUrl();
    const query = new URLSearchParams({
      file_id: fileId,
      room: this.opts.room
    });
    const res = await fetch(`${httpUrl}${this.opts.fileEndpoint}/delete?${query.toString()}`, {
      method: 'DELETE',
      headers: this.getAuthHeaders()
    });
    if (!res.ok) {
      throw new Error(`File delete failed with status ${res.status}`);
    }
  }

  /**
   * Return the download URL for a stored file by ID.
   */
  public getDownloadUrl(fileId: string): string {
    const httpUrl = this.getHttpBaseUrl();
    const query = new URLSearchParams({
      file_id: fileId,
      room: this.opts.room
    });
    if (this.opts.token) {
      query.set('token', this.opts.token);
    }
    return `${httpUrl}${this.opts.fileEndpoint}/download?${query.toString()}`;
  }

  /**
   * Fetch persisted room message history from the server's HistoryHandler.
   */
  public async fetchHistory(options: HistoryQueryOptions = {}): Promise<Message[]> {
    const httpUrl = this.getHttpBaseUrl();
    const query = new URLSearchParams({
      room: this.opts.room
    });
    if (options.sinceId) query.set('since_id', options.sinceId);
    if (options.before) query.set('before', options.before);
    if (options.limit) query.set('limit', String(options.limit));

    const res = await fetch(`${httpUrl}${this.opts.historyEndpoint}?${query.toString()}`, {
      method: 'GET',
      headers: this.getAuthHeaders()
    });
    if (!res.ok) {
      throw new Error(`History fetch failed with status ${res.status}`);
    }
    const messages: Message[] = await res.json();
    for (const m of messages) {
      if (m.id) {
        this.lastMessageId = m.id;
      }
    }
    return messages;
  }

  /**
   * Delete persisted room message history on the server.
   */
  public async deleteHistory(): Promise<void> {
    const httpUrl = this.getHttpBaseUrl();
    const query = new URLSearchParams({
      room: this.opts.room
    });
    const res = await fetch(`${httpUrl}${this.opts.historyEndpoint}?${query.toString()}`, {
      method: 'DELETE',
      headers: this.getAuthHeaders()
    });
    if (!res.ok) {
      throw new Error(`History delete failed with status ${res.status}`);
    }
  }

  public createMeetingRoom(name: string, options: MeetingRequestOptions = {}): Promise<MeetingApiResponse<MeetingRoom>> {
    return this.meeting.createMeetingRoom(name, options);
  }

  public listMeetingRooms(
    query: MeetingRoomQuery = {},
    options: MeetingRequestOptions = {}
  ): Promise<MeetingApiResponse<MeetingRoom[]>> {
    return this.meeting.listMeetingRooms(query, options);
  }

  public getMeetingRoom(id: string, options: MeetingRequestOptions = {}): Promise<MeetingApiResponse<MeetingRoom>> {
    return this.meeting.getMeetingRoom(id, options);
  }

  public endMeetingRoom(id: string, options: MeetingRequestOptions = {}): Promise<MeetingApiResponse<MeetingRoom>> {
    return this.meeting.endMeetingRoom(id, options);
  }

  public listMeetingParticipants(
    roomId: string,
    options: MeetingRequestOptions = {}
  ): Promise<MeetingApiResponse<MeetingParticipant[]>> {
    return this.meeting.listMeetingParticipants(roomId, options);
  }

  public setMeetingPresenter(
    roomId: string,
    participantId: string,
    options: MeetingRequestOptions = {}
  ): Promise<MeetingApiResponse<MeetingRoom>> {
    return this.meeting.setMeetingPresenter(roomId, participantId, options);
  }

  public muteMeetingParticipant(
    roomId: string,
    participantId: string,
    muted: boolean,
    options: MeetingRequestOptions = {}
  ): Promise<MeetingApiResponse<MeetingParticipant>> {
    return this.meeting.muteMeetingParticipant(roomId, participantId, muted, options);
  }

  public kickMeetingParticipant(
    roomId: string,
    participantId: string,
    options: MeetingRequestOptions = {}
  ): Promise<MeetingApiResponse<{ status: string }>> {
    return this.meeting.kickMeetingParticipant(roomId, participantId, options);
  }

  public raiseMeetingHand(
    roomId: string,
    participantId: string,
    raised: boolean,
    options: MeetingRequestOptions = {}
  ): Promise<MeetingApiResponse<MeetingParticipant>> {
    return this.meeting.raiseMeetingHand(roomId, participantId, raised, options);
  }

  public startMeetingRecording(
    roomId: string,
    options: MeetingRequestOptions = {}
  ): Promise<MeetingApiResponse<MeetingRecording>> {
    return this.meeting.startMeetingRecording(roomId, options);
  }

  public listMeetingRecordings(
    roomId: string,
    options: MeetingRequestOptions = {}
  ): Promise<MeetingApiResponse<MeetingRecording[]>> {
    return this.meeting.listMeetingRecordings(roomId, options);
  }

  public getMeetingRecording(
    roomId: string,
    recordingId: string,
    options: MeetingRequestOptions = {}
  ): Promise<MeetingApiResponse<MeetingRecording>> {
    return this.meeting.getMeetingRecording(roomId, recordingId, options);
  }

  public stopMeetingRecording(
    roomId: string,
    recordingId: string,
    options: MeetingRequestOptions = {}
  ): Promise<MeetingApiResponse<MeetingRecording>> {
    return this.meeting.stopMeetingRecording(roomId, recordingId, options);
  }

  public addMeetingRecordingSegment(
    roomId: string,
    recordingId: string,
    input: MeetingRecordingSegmentInput,
    options: MeetingRequestOptions = {}
  ): Promise<MeetingApiResponse<MeetingRecordingSegment>> {
    return this.meeting.addMeetingRecordingSegment(roomId, recordingId, input, options);
  }

  public listMeetingRecordingSegments(
    roomId: string,
    recordingId: string,
    options: MeetingRequestOptions = {}
  ): Promise<MeetingApiResponse<MeetingRecordingSegment[]>> {
    return this.meeting.listMeetingRecordingSegments(roomId, recordingId, options);
  }

  public listMeetingEvents(
    roomId: string,
    query: MeetingEventsQuery = {},
    options: MeetingRequestOptions = {}
  ): Promise<MeetingApiResponse<MeetingEvent[]>> {
    return this.meeting.listMeetingEvents(roomId, query, options);
  }

  public getMeetingMetrics(
    options: MeetingRequestOptions = {}
  ): Promise<MeetingApiResponse<MeetingMetricsSnapshot>> {
    return this.meeting.getMeetingMetrics(options);
  }

  /**
   * Subscribe to all room messages.
   */
  public onMessage(fn: MessageListener): () => void {
    this.messageListeners.add(fn);
    return () => this.messageListeners.delete(fn);
  }

  /**
   * Subscribe to incremental AI/log token streams for a given streamId or '*' for all.
   */
  public onTokenStream(streamId: string, fn: TokenListener): () => void {
    if (!this.tokenListeners.has(streamId)) {
      this.tokenListeners.set(streamId, new Set());
    }
    this.tokenListeners.get(streamId)!.add(fn);

    return () => {
      this.tokenListeners.get(streamId)?.delete(fn);
    };
  }

  /**
   * Subscribe to connection status changes.
   */
  public onStatus(fn: StatusListener): () => void {
    this.statusListeners.add(fn);
    return () => this.statusListeners.delete(fn);
  }

  /**
   * Clean up and destroy the client instance.
   */
  public destroy(): void {
    this.isDestroyed = true;
    if (this.reconnectTimer) clearTimeout(this.reconnectTimer);
    this.cleanup();
    this.messageListeners.clear();
    this.tokenListeners.clear();
    this.statusListeners.clear();
  }

  private cleanup(): void {
    if (this.ws) {
      this.ws.onclose = null;
      this.ws.onerror = null;
      this.ws.close();
      this.ws = null;
    }
    if (this.sse) {
      this.sse.close();
      this.sse = null;
    }
  }
}

/**
 * Convenience factory to create a VerityStreamClient.
 */
export function createVerityStream(options: ClientOptions): VerityStreamClient {
  return new VerityStreamClient(options);
}
