import { useCallback, useEffect, useState } from 'react';
import type { ChangeEvent, CSSProperties, ReactNode } from 'react';
import type {
  ChatVisibility,
  SupportAuditEvent,
  SupportChatMessage,
  SupportSLAPolicy,
  SupportStreamEvent,
  SupportTicket,
  SupportTicketPriority,
  SupportTicketStatus
} from '../types';
import { filterCustomerMessages } from './messages';
import {
  SupportErrorBanner,
  formatSupportDate,
  supportClassName,
  supportRootStyle,
  useSupportClient,
  useSupportConfig,
  useSupportError,
  useSupportSubscription
} from './shared';
import type { SupportComponentProps, SupportSlotContext } from './types';

const QUEUES: readonly SupportTicketStatus[] = ['open', 'pending', 'resolved', 'closed'];
const PRIORITIES: readonly SupportTicketPriority[] = ['low', 'normal', 'high', 'urgent'];

const styles = {
  root: {
    display: 'grid',
    gap: '12px',
    background: 'var(--vs-support-bg)',
    color: 'var(--vs-support-text)',
    fontFamily: 'var(--vs-support-font)',
    padding: '16px',
    borderRadius: 'var(--vs-support-radius)',
    border: '1px solid var(--vs-support-border)'
  },
  row: { display: 'flex', gap: '8px', alignItems: 'center', flexWrap: 'wrap' },
  column: { display: 'flex', flexDirection: 'column', gap: '8px' },
  panel: {
    background: 'var(--vs-support-surface)',
    border: '1px solid var(--vs-support-border)',
    borderRadius: 'var(--vs-support-radius)',
    padding: '12px'
  },
  queues: { display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(180px, 1fr))', gap: '12px' },
  badge: {
    display: 'inline-flex',
    alignItems: 'center',
    borderRadius: '999px',
    padding: '2px 8px',
    fontSize: '11px',
    background: 'var(--vs-support-accent-soft)',
    color: 'var(--vs-support-accent)'
  },
  button: {
    background: 'var(--vs-support-accent)',
    color: '#ffffff',
    border: 'none',
    borderRadius: 'var(--vs-support-radius)',
    padding: '8px 12px',
    cursor: 'pointer',
    fontFamily: 'inherit'
  },
  secondary: {
    background: 'var(--vs-support-elevated)',
    color: 'var(--vs-support-text)',
    border: '1px solid var(--vs-support-border)',
    borderRadius: 'var(--vs-support-radius)',
    padding: '8px 12px',
    cursor: 'pointer',
    fontFamily: 'inherit'
  },
  input: {
    background: 'var(--vs-support-bg)',
    color: 'var(--vs-support-text)',
    border: '1px solid var(--vs-support-border)',
    borderRadius: 'var(--vs-support-radius)',
    padding: '8px 10px',
    fontFamily: 'inherit'
  },
  message: {
    background: 'var(--vs-support-surface)',
    border: '1px solid var(--vs-support-border)',
    borderRadius: 'var(--vs-support-radius)',
    padding: '10px 12px'
  },
  internal: {
    background: 'var(--vs-support-elevated)',
    borderColor: 'var(--vs-support-warning)'
  },
  error: { color: 'var(--vs-support-error)', fontSize: '13px' },
  muted: { color: 'var(--vs-support-muted)', fontSize: '12px' }
} satisfies Record<string, CSSProperties>;

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function renderSlot(node: ReactNode | ((context: SupportSlotContext) => ReactNode), context: SupportSlotContext): ReactNode {
  return typeof node === 'function' ? node(context) : node;
}

async function runSupportAction(
  action: () => Promise<unknown>,
  onSuccess: (() => void) | undefined,
  reportError: (error: unknown) => void,
  clearError: () => void
): Promise<void> {
  try {
    await action();
    onSuccess?.();
    clearError();
  } catch (error) {
    reportError(error);
  }
}

function SupportBadge({ children, tone }: { children: ReactNode; tone?: 'accent' | 'warning' | 'error' | 'success' }) {
  const toneStyle: CSSProperties =
    tone === 'warning'
      ? { color: 'var(--vs-support-warning)', background: 'var(--vs-support-elevated)' }
      : tone === 'error'
        ? { color: 'var(--vs-support-error)', background: 'var(--vs-support-elevated)' }
        : tone === 'success'
          ? { color: 'var(--vs-support-success)', background: 'var(--vs-support-elevated)' }
          : {};
  return <span className="vs-support-badge" style={{ ...styles.badge, ...toneStyle }}>{children}</span>;
}

function SupportSlaBadges({ ticket, locale }: { ticket: SupportTicket; locale?: string }) {
  if (!ticket.sla_policy_id && !ticket.first_response_due_at && !ticket.resolution_due_at && !ticket.breached_at) {
    return null;
  }
  return (
    <div className="vs-support-sla" style={styles.row}>
      {ticket.sla_policy_id ? <SupportBadge>SLA {ticket.sla_policy_id}</SupportBadge> : null}
      {ticket.first_response_due_at ? (
        <SupportBadge tone={ticket.first_responded_at ? 'success' : 'warning'}>
          First response {formatSupportDate(ticket.first_response_due_at, locale)}
        </SupportBadge>
      ) : null}
      {ticket.resolution_due_at ? (
        <SupportBadge>Resolve {formatSupportDate(ticket.resolution_due_at, locale)}</SupportBadge>
      ) : null}
      {ticket.escalation_level > 0 ? <SupportBadge tone="warning">Escalation {ticket.escalation_level}</SupportBadge> : null}
      {ticket.breached_at ? <SupportBadge tone="error">Breached {formatSupportDate(ticket.breached_at, locale)}</SupportBadge> : null}
    </div>
  );
}

function SupportThread({ messages, locale }: { messages: readonly SupportChatMessage[]; locale?: string }) {
  return (
    <div className="vs-support-thread" style={styles.column}>
      {messages.map((message) => {
        const payload: unknown = message.payload;
        const internal = isInternalByPayload(payload);
        const body = isRecord(payload) && typeof payload.body === 'string' ? payload.body : '';
        const attachments = isRecord(payload) && Array.isArray(payload.attachments) ? payload.attachments : [];
        return (
          <article
            key={message.id ?? `${message.room_id}-${message.created_at}`}
            className={`vs-support-message${internal ? ' vs-support-message--internal' : ''}`}
            style={{ ...styles.message, ...(internal ? styles.internal : {}) }}
          >
            <div style={styles.row}>
              <strong>{message.sender_name || message.sender_id}</strong>
              <span style={styles.muted}>{formatSupportDate(message.created_at, locale)}</span>
              {internal ? <SupportBadge tone="warning">Internal note</SupportBadge> : null}
            </div>
            <p style={{ whiteSpace: 'pre-wrap' }}>{body}</p>
            {attachments.length > 0 ? (
              <ul>
                {attachments.map((attachment) => (
                  <li key={attachment}>{attachment}</li>
                ))}
              </ul>
            ) : null}
          </article>
        );
      })}
    </div>
  );
}

function isInternalByPayload(payload: unknown): boolean {
  if (isRecord(payload) && typeof payload.visibility === 'string') return payload.visibility === 'internal';
  if (typeof payload === 'string') {
    try {
      const decoded: unknown = JSON.parse(payload);
      return isRecord(decoded) && decoded.visibility === 'internal';
    } catch {
      return false;
    }
  }
  return false;
}

function SupportAuditTimeline({ events, locale }: { events: readonly SupportAuditEvent[]; locale?: string }) {
  return (
    <ol className="vs-support-timeline" style={styles.column}>
      {events.map((event) => (
        <li key={event.id}>
          <span style={styles.muted}>{formatSupportDate(event.at, locale)}</span> {event.action}
          {event.actor_id ? ` · ${event.actor_id}` : ''}
          {event.from || event.to ? ` · ${event.from || ''} → ${event.to || ''}` : ''}
        </li>
      ))}
    </ol>
  );
}

/** Agent console: queues, ticket detail, replies/notes, assignment, SLA, and audit history. */
export function SupportAgentConsole({ config: explicitConfig, className, style }: SupportComponentProps) {
  const config = useSupportConfig(explicitConfig);
  const client = useSupportClient(config);
  const { error, reportError, clearError } = useSupportError(config);
  const [tickets, setTickets] = useState<SupportTicket[]>([]);
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [detail, setDetail] = useState<SupportTicket | null>(null);
  const [messages, setMessages] = useState<SupportChatMessage[]>([]);
  const [events, setEvents] = useState<SupportAuditEvent[]>([]);
  const [policies, setPolicies] = useState<SupportSLAPolicy[]>([]);
  const [replyBody, setReplyBody] = useState('');
  const [internalNote, setInternalNote] = useState(false);
  const [assigneeId, setAssigneeId] = useState('');
  const [files, setFiles] = useState<File[]>([]);
  const [typing, setTyping] = useState(false);
  const [busy, setBusy] = useState(false);

  const loadTickets = useCallback(async (signal?: AbortSignal) => {
    try {
      const response = await client.listSupportTickets({ tenantId: config.tenantId }, { signal });
      setTickets(response.data ?? []);
      clearError();
    } catch (error) {
      if (!signal?.aborted) reportError(error);
    }
  }, [clearError, client, config, reportError]);

  const loadDetail = useCallback(async (id: string, signal?: AbortSignal) => {
    try {
      const [ticketResponse, messageResponse, eventResponse] = await Promise.all([
        client.getSupportTicket(id, { signal }),
        client.getSupportMessages(id, {}, { signal }),
        client.getSupportEvents(id, { signal })
      ]);
      setDetail(ticketResponse.data ?? null);
      setMessages(messageResponse.data ?? []);
      setEvents(eventResponse.data ?? []);
      setAssigneeId(ticketResponse.data?.assignee_id ?? '');
      clearError();
    } catch (error) {
      if (!signal?.aborted) reportError(error);
    }
  }, [clearError, client, config, reportError]);

  useEffect(() => {
    const controller = new AbortController();
    void loadTickets(controller.signal);
    if (config.featureFlags?.sla !== false) {
      void client.listSupportSLAPolicies({ signal: controller.signal })
        .then((response) => setPolicies(response.data ?? []))
        .catch((error: unknown) => {
          if (!controller.signal.aborted) reportError(error);
        });
    }
    return () => controller.abort();
  }, [client, config, loadTickets, reportError]);

  useEffect(() => {
    if (!selectedId) {
      setDetail(null);
      setMessages([]);
      setEvents([]);
      return;
    }
    const controller = new AbortController();
    void loadDetail(selectedId, controller.signal);
    return () => controller.abort();
  }, [loadDetail, selectedId]);

  const handleStreamEvent = useCallback((event: SupportStreamEvent) => {
    if (event.type === 'chat_message' && event.payload.ticket_id === selectedId) {
      setMessages((previous) => [...previous, event]);
    }
    if (event.type === 'typing' && config.featureFlags?.typingPresence) {
      setTyping(event.payload.is_typing);
    }
    if (event.type === 'ticket_event' && event.payload.ticket_id === selectedId) {
      void loadDetail(selectedId);
      void loadTickets();
    }
  }, [config.featureFlags?.typingPresence, loadDetail, loadTickets, selectedId]);

  useSupportSubscription(config, client, selectedId ?? undefined, handleStreamEvent, reportError);

  const applyMutation = useCallback(async (action: () => Promise<unknown>, refresh: boolean) => {
    setBusy(true);
    await runSupportAction(action, () => {
      if (refresh && selectedId) void loadDetail(selectedId);
      void loadTickets();
    }, reportError, clearError);
    setBusy(false);
  }, [clearError, loadDetail, loadTickets, reportError, selectedId]);

  const sendReply = async (): Promise<void> => {
    if (!selectedId || !replyBody.trim() || busy) return;
    setBusy(true);
    await runSupportAction(async () => {
      const attachments: string[] = [];
      if (config.featureFlags?.attachments !== false) {
        for (const file of files) {
          const metadata = await client.uploadSupportAttachment(selectedId, file);
          attachments.push(metadata.id);
          config.onEvent?.({ type: 'attachment_uploaded', ticketId: selectedId, fileId: metadata.id });
        }
      }
      const visibility: ChatVisibility = internalNote ? 'internal' : 'public';
      await client.sendSupportReply(selectedId, { body: replyBody, visibility, attachments });
      config.onEvent?.({ type: 'reply_sent', ticketId: selectedId, visibility });
    }, () => {
      setReplyBody('');
      setFiles([]);
      setInternalNote(false);
      if (selectedId) void loadDetail(selectedId);
    }, reportError, clearError);
    setBusy(false);
  };

  const slotContext: SupportSlotContext = { scope: 'agent', ticket: detail ?? undefined };
  const activeTickets = tickets.filter((ticket) => ticket.status === 'open' || ticket.status === 'pending');

  return (
    <section
      className={supportClassName('vs-support vs-support--agent', config, className)}
      style={{ ...supportRootStyle(config), ...style }}
      aria-busy={busy}
      data-vs-theme={typeof config.theme === 'string' ? config.theme : config.theme?.mode ?? 'system'}
    >
      <header className="vs-support-header" style={styles.row}>
        {config.slots?.brand ? <div>{config.slots.brand}</div> : <strong>Support console</strong>}
        <span style={styles.muted}>{activeTickets.length} active</span>
      </header>
      {error ? <SupportErrorBanner error={error} /> : null}
      {config.slots?.header ? <div>{renderSlot(config.slots.header, slotContext)}</div> : null}

      <div className="vs-support-queues" style={styles.queues}>
        {QUEUES.map((queue) => (
          <div key={queue} className="vs-support-queue" style={styles.panel}>
            <h3 style={styles.row}>{queue}</h3>
            <div style={styles.column}>
              {tickets.filter((ticket) => ticket.status === queue).map((ticket) => (
                <button
                  key={ticket.id}
                  type="button"
                  className="vs-support-queue-item"
                  style={{ ...styles.secondary, textAlign: 'left' }}
                  aria-pressed={ticket.id === selectedId}
                  onClick={() => setSelectedId(ticket.id)}
                >
                  <span>{ticket.subject}</span>
                  <span style={styles.muted}>{ticket.priority}</span>
                  {config.slots?.extraQueueColumns?.map((column) => (
                    <span key={column.id}>{column.render(ticket)}</span>
                  ))}
                </button>
              ))}
            </div>
          </div>
        ))}
      </div>

      {detail ? (
        <div className="vs-support-detail" style={styles.panel}>
          <h2>{detail.subject}</h2>
          <div style={styles.row}>
            <SupportBadge>{detail.status}</SupportBadge>
            <SupportBadge tone={detail.priority === 'urgent' ? 'error' : 'accent'}>{detail.priority}</SupportBadge>
            <span style={styles.muted}>{detail.id}</span>
          </div>
          {config.featureFlags?.sla !== false ? <SupportSlaBadges ticket={detail} locale={config.locale} /> : null}

          <div className="vs-support-controls" style={styles.row}>
            <label>
              Status{' '}
              <select
                style={styles.input}
                value={detail.status}
                disabled={busy}
                onChange={(event: ChangeEvent<HTMLSelectElement>) => {
                  const status = event.target.value as SupportTicketStatus;
                  void applyMutation(() => client.setSupportTicketStatus(detail.id, status), true);
                }}
              >
                {QUEUES.map((status) => <option key={status} value={status}>{status}</option>)}
              </select>
            </label>
            <label>
              Priority{' '}
              <select
                style={styles.input}
                value={detail.priority}
                disabled={busy}
                onChange={(event: ChangeEvent<HTMLSelectElement>) => {
                  const priority = event.target.value as SupportTicketPriority;
                  void applyMutation(() => client.updateSupportTicket(detail.id, { priority }), true);
                }}
              >
                {PRIORITIES.map((priority) => <option key={priority} value={priority}>{priority}</option>)}
              </select>
            </label>
            <label>
              Assignee{' '}
              <input style={styles.input} value={assigneeId} onChange={(event) => setAssigneeId(event.target.value)} />
            </label>
            <button
              type="button"
              style={styles.secondary}
              disabled={busy}
              onClick={() => void applyMutation(() => client.assignSupportTicket(detail.id, assigneeId), true)}
            >
              Assign
            </button>
          </div>

          {config.slots?.detailPanels?.map((panel) => (
            <div key={panel.id} style={styles.panel}>
              <h4>{panel.title}</h4>
              {panel.render(detail)}
            </div>
          ))}

          <SupportThread messages={messages} locale={config.locale} />
          {typing ? <p style={styles.muted}>Customer is typing…</p> : null}

          <div className="vs-support-composer" style={styles.column}>
            <textarea
              aria-label="Reply"
              style={{ ...styles.input, minHeight: '80px' }}
              value={replyBody}
              onChange={(event) => setReplyBody(event.target.value)}
            />
            <div style={styles.row}>
              {config.featureFlags?.internalNotes !== false ? (
                <label>
                  <input type="checkbox" checked={internalNote} onChange={(event) => setInternalNote(event.target.checked)} /> Internal note
                </label>
              ) : null}
              {config.featureFlags?.attachments !== false ? (
                <input
                  type="file"
                  multiple
                  aria-label="Attachments"
                  onChange={(event) => setFiles(Array.from(event.target.files ?? []))}
                />
              ) : null}
              <button type="button" style={styles.button} disabled={busy || !replyBody.trim()} onClick={() => void sendReply()}>
                {internalNote ? 'Add note' : 'Send reply'}
              </button>
            </div>
          </div>

          {config.featureFlags?.auditTimeline !== false ? (
            <div style={styles.panel}>
              <h4>Audit timeline</h4>
              <SupportAuditTimeline events={events} locale={config.locale} />
            </div>
          ) : null}
        </div>
      ) : (
        <p style={styles.muted}>Select a ticket to view its thread.</p>
      )}

      {policies.length > 0 && config.featureFlags?.sla !== false ? (
        <div style={styles.row}>
          {policies.map((policy) => (
            <SupportBadge key={`${policy.tenant_id ?? ''}:${policy.priority}`}>
              {policy.priority} · {policy.first_response_due}
            </SupportBadge>
          ))}
        </div>
      ) : null}
      {config.slots?.footer ? <footer>{renderSlot(config.slots.footer, slotContext)}</footer> : null}
    </section>
  );
}

/** Customer widget: create a ticket, browse own tickets, reply, and attach files. */
export function SupportCustomerWidget({ config: explicitConfig, className, style }: SupportComponentProps) {
  const config = useSupportConfig(explicitConfig);
  const client = useSupportClient(config);
  const { error, reportError, clearError } = useSupportError(config);
  const [tickets, setTickets] = useState<SupportTicket[]>([]);
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [messages, setMessages] = useState<SupportChatMessage[]>([]);
  const [subject, setSubject] = useState('');
  const [body, setBody] = useState('');
  const [priority, setPriority] = useState<SupportTicketPriority>('normal');
  const [files, setFiles] = useState<File[]>([]);
  const [typing, setTyping] = useState(false);
  const [busy, setBusy] = useState(false);

  const loadTickets = useCallback(async (signal?: AbortSignal) => {
    try {
      const response = await client.listSupportTickets({ tenantId: config.tenantId }, { signal });
      setTickets(response.data ?? []);
      clearError();
    } catch (error) {
      if (!signal?.aborted) reportError(error);
    }
  }, [clearError, client, config, reportError]);

  const loadThread = useCallback(async (id: string, signal?: AbortSignal) => {
    try {
      const response = await client.getSupportMessages(id, {}, { signal });
      setMessages(filterCustomerMessages(response.data ?? []));
      clearError();
    } catch (error) {
      if (!signal?.aborted) reportError(error);
    }
  }, [clearError, client, config, reportError]);

  useEffect(() => {
    const controller = new AbortController();
    void loadTickets(controller.signal);
    return () => controller.abort();
  }, [loadTickets]);

  useEffect(() => {
    if (!selectedId) {
      setMessages([]);
      return;
    }
    const controller = new AbortController();
    void loadThread(selectedId, controller.signal);
    return () => controller.abort();
  }, [loadThread, selectedId]);

  const handleStreamEvent = useCallback((event: SupportStreamEvent) => {
    if (event.type === 'chat_message' && event.payload.ticket_id === selectedId) {
      if (isInternalByPayload(event.payload)) return;
      setMessages((previous) => filterCustomerMessages([...previous, event]));
    }
    if (event.type === 'typing' && config.featureFlags?.typingPresence) {
      setTyping(event.payload.is_typing);
    }
    if (event.type === 'ticket_event' && event.payload.ticket_id === selectedId) {
      void loadTickets();
      void loadThread(selectedId);
    }
  }, [config.featureFlags?.typingPresence, loadThread, loadTickets, selectedId]);

  useSupportSubscription(config, client, selectedId ?? undefined, handleStreamEvent, reportError);

  const selected = tickets.find((ticket) => ticket.id === selectedId) ?? null;
  const slotContext: SupportSlotContext = { scope: 'customer', ticket: selected ?? undefined };

  const createTicket = async (): Promise<void> => {
    if (!subject.trim() || busy) return;
    setBusy(true);
    await runSupportAction(async () => {
      const response = await client.createSupportTicket({ subject, priority });
      if (response.data) {
        config.onEvent?.({ type: 'ticket_created', ticket: response.data });
        setSelectedId(response.data.id);
      }
      setSubject('');
      await loadTickets();
    }, undefined, reportError, clearError);
    setBusy(false);
  };

  const sendReply = async (): Promise<void> => {
    if (!selectedId || !body.trim() || busy) return;
    setBusy(true);
    await runSupportAction(async () => {
      const attachments: string[] = [];
      if (config.featureFlags?.attachments !== false) {
        for (const file of files) {
          const metadata = await client.uploadSupportAttachment(selectedId, file);
          attachments.push(metadata.id);
          config.onEvent?.({ type: 'attachment_uploaded', ticketId: selectedId, fileId: metadata.id });
        }
      }
      await client.sendSupportReply(selectedId, { body, visibility: 'public', attachments });
      config.onEvent?.({ type: 'reply_sent', ticketId: selectedId, visibility: 'public' });
      setBody('');
      setFiles([]);
      await loadThread(selectedId);
    }, undefined, reportError, clearError);
    setBusy(false);
  };

  return (
    <section
      className={supportClassName('vs-support vs-support--customer', config, className)}
      style={{ ...supportRootStyle(config), ...style }}
      aria-busy={busy}
      data-vs-theme={typeof config.theme === 'string' ? config.theme : config.theme?.mode ?? 'system'}
    >
      <header style={styles.row}>
        {config.slots?.brand ? <div>{config.slots.brand}</div> : <strong>Support</strong>}
      </header>
      {error ? <SupportErrorBanner error={error} /> : null}
      {config.slots?.header ? <div>{renderSlot(config.slots.header, slotContext)}</div> : null}

      <div className="vs-support-create" style={styles.panel}>
        <label style={styles.column}>
          Subject
          <input style={styles.input} value={subject} onChange={(event) => setSubject(event.target.value)} />
        </label>
        <label style={styles.column}>
          Priority
          <select style={styles.input} value={priority} onChange={(event) => setPriority(event.target.value as SupportTicketPriority)}>
            {PRIORITIES.map((option) => <option key={option} value={option}>{option}</option>)}
          </select>
        </label>
        <button type="button" style={styles.button} disabled={busy || !subject.trim()} onClick={() => void createTicket()}>
          Create ticket
        </button>
      </div>

      <div className="vs-support-own" style={styles.column}>
        <h3>Your tickets</h3>
        {tickets.map((ticket) => (
          <button
            key={ticket.id}
            type="button"
            style={styles.secondary}
            aria-pressed={ticket.id === selectedId}
            onClick={() => setSelectedId(ticket.id)}
          >
            {ticket.subject} · <SupportBadge>{ticket.status}</SupportBadge>
          </button>
        ))}
      </div>

      {selected ? (
        <div className="vs-support-thread-panel" style={styles.panel}>
          <h3>{selected.subject}</h3>
          <SupportBadge>{selected.status}</SupportBadge>
          {config.featureFlags?.sla !== false ? <SupportSlaBadges ticket={selected} locale={config.locale} /> : null}
          <SupportThread messages={messages} locale={config.locale} />
          {typing ? <p style={styles.muted}>Support agent is typing…</p> : null}
          <label style={styles.column}>
            Reply
            <textarea style={{ ...styles.input, minHeight: '72px' }} value={body} onChange={(event) => setBody(event.target.value)} />
          </label>
          {config.featureFlags?.attachments !== false ? (
            <input type="file" multiple aria-label="Attachments" onChange={(event) => setFiles(Array.from(event.target.files ?? []))} />
          ) : null}
          <button type="button" style={styles.button} disabled={busy || !body.trim()} onClick={() => void sendReply()}>
            Send
          </button>
          {config.slots?.detailPanels?.map((panel) => (
            <div key={panel.id} style={styles.panel}>
              <h4>{panel.title}</h4>
              {panel.render(selected)}
            </div>
          ))}
        </div>
      ) : null}

      {config.slots?.footer ? <footer>{renderSlot(config.slots.footer, slotContext)}</footer> : null}
    </section>
  );
}

/** Convenience hook for hosts that need the same SDK instance used by the widgets. */
export function useSupportSdk(config: SupportComponentProps['config']) {
  const resolved = useSupportConfig(config);
  return useSupportClient(resolved);
}
