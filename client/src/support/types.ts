import type { CSSProperties, ReactNode } from 'react';
import type { SupportClient } from '../index';
import type {
  ChatVisibility,
  SupportChatMessage,
  SupportStreamEvent,
  SupportTicket,
  SupportTokenProvider
} from '../types';

export type SupportThemeMode = 'light' | 'dark' | 'system';

export type SupportCSSVariable =
  | '--vs-bg'
  | '--vs-surface'
  | '--vs-surface-elevated'
  | '--vs-border'
  | '--vs-text'
  | '--vs-text-muted'
  | '--vs-accent'
  | '--vs-accent-hover'
  | '--vs-accent-soft'
  | '--vs-success'
  | '--vs-warning'
  | '--vs-error'
  | '--vs-font-family'
  | '--vs-radius';

export interface SupportTheme {
  mode?: SupportThemeMode;
  variables?: Partial<Record<SupportCSSVariable, string>>;
}

export interface SupportFeatureFlags {
  attachments?: boolean;
  internalNotes?: boolean;
  sla?: boolean;
  auditTimeline?: boolean;
  liveUpdates?: boolean;
  typingPresence?: boolean;
}

export interface SupportSlotContext {
  scope: 'agent' | 'customer';
  ticket?: SupportTicket;
}

export interface SupportExtraQueueColumn {
  id: string;
  title: string;
  render: (ticket: SupportTicket) => ReactNode;
}

export interface SupportDetailPanel {
  id: string;
  title: string;
  render: (ticket: SupportTicket) => ReactNode;
}

export interface SupportSlots {
  brand?: ReactNode;
  header?: ReactNode | ((context: SupportSlotContext) => ReactNode);
  footer?: ReactNode | ((context: SupportSlotContext) => ReactNode);
  extraQueueColumns?: readonly SupportExtraQueueColumn[];
  detailPanels?: readonly SupportDetailPanel[];
}

export type SupportUIEvent =
  | { type: 'ticket_created'; ticket: SupportTicket }
  | { type: 'ticket_updated'; ticket: SupportTicket }
  | { type: 'reply_sent'; ticketId: string; visibility: ChatVisibility }
  | { type: 'attachment_uploaded'; ticketId: string; fileId: string }
  | { type: 'stream_event'; event: SupportStreamEvent }
  | { type: 'error'; error: Error };

/** Opt-in configuration for the embeddable support React components. */
export interface SupportUIConfig {
  apiBase?: string;
  wsBase?: string;
  sseBase?: string;
  authTokenProvider?: SupportTokenProvider;
  tenantId?: string;
  locale?: string;
  theme?: SupportTheme | SupportThemeMode;
  featureFlags?: SupportFeatureFlags;
  slots?: SupportSlots;
  onEvent?: (event: SupportUIEvent) => void;
  /** Inject a preconfigured SDK client instead of building one from the bases above. */
  client?: SupportClient;
  protocol?: 'ws' | 'sse';
}

export interface SupportComponentProps {
  config?: SupportUIConfig;
  className?: string;
  style?: CSSProperties;
}

export interface SupportProviderProps {
  config: SupportUIConfig;
  children: ReactNode;
}

export type { SupportChatMessage };
