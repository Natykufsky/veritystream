import type { ChatMessagePayload, SupportChatMessage } from '../types';

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function readChatPayload(message: SupportChatMessage): ChatMessagePayload | undefined {
  const raw: unknown = message.payload;
  if (isRecord(raw)) return raw as unknown as ChatMessagePayload;
  if (typeof raw === 'string') {
    try {
      const decoded: unknown = JSON.parse(raw);
      if (isRecord(decoded)) return decoded as unknown as ChatMessagePayload;
    } catch {
      return undefined;
    }
  }
  return undefined;
}

/** True when a chat message is an agent-only internal note. */
export function isInternalSupportMessage(message: SupportChatMessage): boolean {
  return readChatPayload(message)?.visibility === 'internal';
}

/**
 * Defense-in-depth filter for customer-facing threads. The server removes internal
 * notes from REST and stream reads; the widget applies the same rule locally.
 */
export function filterCustomerMessages(messages: readonly SupportChatMessage[]): SupportChatMessage[] {
  return messages.filter((message) => !isInternalSupportMessage(message));
}
