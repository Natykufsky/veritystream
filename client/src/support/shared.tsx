import { createContext, useCallback, useContext, useEffect, useMemo, useRef, useState } from 'react';
import type { CSSProperties } from 'react';
import { SupportApiError, SupportClient } from '../index';
import type { SupportStreamEvent } from '../types';
import type { SupportProviderProps, SupportTheme, SupportThemeMode, SupportUIConfig } from './types';

const SupportConfigContext = createContext<SupportUIConfig | null>(null);

const DARK_VARS: Record<string, string> = {
  '--vs-support-bg': 'var(--background, var(--vs-bg, #0b1220))',
  '--vs-support-surface': 'var(--card, var(--surface, var(--vs-surface, #111827)))',
  '--vs-support-elevated': 'var(--popover, var(--surface-elevated, var(--vs-surface-elevated, #1f2937)))',
  '--vs-support-border': 'var(--border, var(--vs-border, #283548))',
  '--vs-support-text': 'var(--foreground, var(--vs-text, #f3f4f6))',
  '--vs-support-muted': 'var(--muted-foreground, var(--vs-text-muted, #9ca3af))',
  '--vs-support-accent': 'var(--primary, var(--accent-color, var(--vs-accent, #0ea5e9)))',
  '--vs-support-accent-hover': 'var(--primary-hover, var(--vs-accent-hover, #0284c7))',
  '--vs-support-accent-soft': 'var(--primary-soft, var(--vs-accent-soft, rgba(14, 165, 233, 0.15)))',
  '--vs-support-success': 'var(--success, var(--vs-success, #10b981))',
  '--vs-support-warning': 'var(--warning, var(--vs-warning, #f59e0b))',
  '--vs-support-error': 'var(--destructive, var(--error, var(--vs-error, #ef4444)))',
  '--vs-support-font': 'var(--font-sans, var(--vs-font-family, system-ui, sans-serif))',
  '--vs-support-radius': 'var(--radius, var(--vs-radius, 8px))'
};

const LIGHT_VARS: Record<string, string> = {
  ...DARK_VARS,
  '--vs-support-bg': 'var(--background, var(--vs-bg, #f8fafc))',
  '--vs-support-surface': 'var(--card, var(--surface, var(--vs-surface, #ffffff)))',
  '--vs-support-elevated': 'var(--popover, var(--surface-elevated, var(--vs-surface-elevated, #f1f5f9)))',
  '--vs-support-border': 'var(--border, var(--vs-border, #e2e8f0))',
  '--vs-support-text': 'var(--foreground, var(--vs-text, #0f172a))',
  '--vs-support-muted': 'var(--muted-foreground, var(--vs-text-muted, #64748b))',
  '--vs-support-accent': 'var(--primary, var(--accent-color, var(--vs-accent, #0284c7)))',
  '--vs-support-accent-hover': 'var(--primary-hover, var(--vs-accent-hover, #0369a1))',
  '--vs-support-accent-soft': 'var(--primary-soft, var(--vs-accent-soft, rgba(2, 132, 199, 0.12)))'
};

/** Opt-in provider; components also accept a config prop and do not require this wrapper. */
export function SupportProvider({ config, children }: SupportProviderProps) {
  return <SupportConfigContext.Provider value={config}>{children}</SupportConfigContext.Provider>;
}

export function useSupportConfig(explicit?: SupportUIConfig): SupportUIConfig {
  const provided = useContext(SupportConfigContext);
  const config = explicit ?? provided;
  if (!config) {
    throw new Error('[VerityStream] support components require a SupportUIConfig prop or SupportProvider');
  }
  return config;
}

export function useSupportClient(config: SupportUIConfig): SupportClient {
  const fallback = useMemo(
    () =>
      new SupportClient({
        apiBase: config.apiBase,
        wsBase: config.wsBase,
        sseBase: config.sseBase,
        authTokenProvider: config.authTokenProvider,
        protocol: config.protocol
      }),
    [config.apiBase, config.wsBase, config.sseBase, config.authTokenProvider, config.protocol]
  );
  return config.client ?? fallback;
}

export function supportThemeMode(theme: SupportTheme | SupportThemeMode | undefined): SupportThemeMode {
  if (typeof theme === 'string') return theme;
  return theme?.mode ?? 'system';
}

export function supportRootStyle(config: SupportUIConfig): CSSProperties {
  const mode = supportThemeMode(config.theme);
  const overrides = typeof config.theme === 'object' && config.theme ? config.theme.variables : undefined;
  const base = mode === 'light' ? LIGHT_VARS : DARK_VARS;
  return { ...base, ...overrides } as CSSProperties;
}

export function supportClassName(base: string, config: SupportUIConfig, extra?: string): string {
  return [base, `vs-support--${supportThemeMode(config.theme)}`, extra].filter(Boolean).join(' ');
}

export function emitSupportError(config: SupportUIConfig, error: unknown): void {
  config.onEvent?.({ type: 'error', error: error instanceof Error ? error : new Error(String(error)) });
}

const ERROR_FALLBACK = 'Something went wrong. Please try again.';
const ERROR_BANNER_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  gap: '8px',
  alignItems: 'baseline',
  background: 'var(--vs-support-elevated)',
  border: '1px solid var(--vs-support-error)',
  borderRadius: 'var(--vs-support-radius)',
  color: 'var(--vs-support-error)',
  padding: '10px 12px',
  fontSize: '13px',
  fontFamily: 'inherit'
};
const ERROR_REFERENCE_STYLE: CSSProperties = { color: 'var(--vs-support-muted)', fontSize: '12px' };

/** Server messages are user-facing; only stable codes and request ids are safe to display. */
export function supportErrorMessage(error: unknown): { message: string; reference?: string } {
  if (error instanceof SupportApiError) {
    const reference = [error.code, error.requestId].filter(Boolean).join(' · ');
    return { message: error.message || ERROR_FALLBACK, reference: reference || undefined };
  }
  if (error instanceof Error && error.message) return { message: error.message };
  return { message: ERROR_FALLBACK };
}

export function SupportErrorBanner({ error }: { error: unknown }) {
  const { message, reference } = supportErrorMessage(error);
  return (
    <div className="vs-support-error-banner" role="alert" style={ERROR_BANNER_STYLE}>
      <span>{message}</span>
      {reference ? <span className="vs-support-error-banner__reference" style={ERROR_REFERENCE_STYLE}>({reference})</span> : null}
    </div>
  );
}

/** Keeps the visible banner and the onEvent error stream in sync. */
export function useSupportError(config: SupportUIConfig) {
  const [error, setError] = useState<unknown>(null);
  const configRef = useRef(config);
  configRef.current = config;
  const reportError = useCallback((next: unknown) => {
    emitSupportError(configRef.current, next);
    setError(() => next);
  }, []);
  const clearError = useCallback(() => setError(null), []);
  return { error, reportError, clearError };
}

export function formatSupportDate(value: string | undefined, locale: string | undefined): string {
  if (!value) return '';
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return value;
  return new Intl.DateTimeFormat(locale, { dateStyle: 'medium', timeStyle: 'short' }).format(date);
}

export function useSupportSubscription(
  config: SupportUIConfig,
  client: SupportClient,
  ticketId: string | undefined,
  onEvent: (event: SupportStreamEvent) => void,
  reportError?: (error: unknown) => void
): void {
  const configRef = useRef(config);
  configRef.current = config;
  const protocol = config.protocol;
  const liveUpdates = config.featureFlags?.liveUpdates;
  const onConfigEvent = config.onEvent;

  useEffect(() => {
    if (!ticketId || liveUpdates === false) return;
    const subscription = client.subscribeSupportEvents(ticketId, (event) => {
      configRef.current.onEvent?.({ type: 'stream_event', event });
      onEvent(event);
    }, {
      protocol,
      onError: (error) => (reportError ?? ((value: unknown) => emitSupportError(configRef.current, value)))(error)
    });
    return () => subscription.unsubscribe();
  }, [client, liveUpdates, onConfigEvent, onEvent, protocol, reportError, ticketId]);
}
