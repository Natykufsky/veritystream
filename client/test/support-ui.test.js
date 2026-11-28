import test from 'node:test';
import assert from 'node:assert/strict';
import { readdirSync, readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { createElement } from 'react';
import { act } from 'react';
import { JSDOM } from 'jsdom';
import { SupportApiError } from '../dist/index.js';
import { SupportAgentConsole, SupportCustomerWidget } from '../dist/support/index.js';
import { filterCustomerMessages, isInternalSupportMessage } from '../dist/support/messages.js';

const dom = new JSDOM('<!doctype html><html><body></body></html>', { url: 'http://localhost/' });
globalThis.window = dom.window;
globalThis.document = dom.window.document;
globalThis.HTMLElement = dom.window.HTMLElement;
Object.defineProperty(globalThis, 'navigator', { value: dom.window.navigator, configurable: true });
globalThis.IS_REACT_ACT_ENVIRONMENT = true;

async function mountComponent(Component, client, onEvent = () => {}) {
  const { createRoot } = await import('react-dom/client');
  const container = document.createElement('div');
  document.body.append(container);
  const root = createRoot(container);
  let config = { client, tenantId: 'tenant-1', featureFlags: { liveUpdates: false, sla: false }, onEvent };
  await act(async () => {
    root.render(createElement(Component, { config }));
  });
  return {
    container,
    retry: async () => {
      config = { ...config };
      await act(async () => {
        root.render(createElement(Component, { config }));
      });
    },
    unmount: async () => {
      await act(async () => root.unmount());
      container.remove();
    }
  };
}

function clientFailingFirst(error) {
  let calls = 0;
  return {
    listSupportTickets: async () => {
      calls += 1;
      if (calls === 1) throw error;
      return { data: [] };
    },
    listSupportSLAPolicies: async () => ({ data: [] }),
    subscribeSupportEvents: () => ({ unsubscribe() {} }),
    getSupportTicket: async () => ({ data: null }),
    getSupportMessages: async () => ({ data: [] }),
    getSupportEvents: async () => ({ data: [] })
  };
}

function alertText(container) {
  const banner = container.querySelector('[role="alert"]');
  assert.ok(banner, 'expected a visible role="alert" error banner');
  return banner.textContent;
}

function message(visibility, id) {
  return {
    id,
    room_id: 'ticket:t-1',
    sender_id: 'agent-1',
    type: 'chat_message',
    payload: { body: `message ${id}`, visibility },
    created_at: '2026-01-01T00:00:00Z'
  };
}

test('customer thread filters internal notes from public and string-encoded payloads', () => {
  const publicMessage = message('public', 'm-1');
  const internalMessage = message('internal', 'm-2');
  const encodedInternal = {
    ...message('unused', 'm-3'),
    payload: JSON.stringify({ body: 'secret note', visibility: 'internal' })
  };
  const encodedPublic = {
    ...message('unused', 'm-4'),
    payload: JSON.stringify({ body: 'public update', visibility: 'public' })
  };

  assert.equal(isInternalSupportMessage(internalMessage), true);
  assert.equal(isInternalSupportMessage(encodedInternal), true);
  assert.equal(isInternalSupportMessage(publicMessage), false);

  const visible = filterCustomerMessages([publicMessage, internalMessage, encodedInternal, encodedPublic]);
  assert.deepEqual(visible.map((item) => item.id), ['m-1', 'm-4']);
});

test('support components avoid CDN fonts and global CSS resets', () => {
  const directory = fileURLToPath(new URL('../src/support/', import.meta.url));
  const sources = readdirSync(directory)
    .filter((name) => name.endsWith('.ts') || name.endsWith('.tsx'))
    .map((name) => readFileSync(`${directory}/${name}`, 'utf8'))
    .join('\n');

  assert.ok(!/https?:\/\/(fonts\.googleapis\.com|fonts\.gstatic\.com|cdn\.)/i.test(sources));
  assert.ok(!/(^|\})\s*\*\s*\{[^}]*(margin|padding)\s*:\s*0/i.test(sources));
  assert.ok(sources.includes('--vs-support-surface'));
});

test('agent console shows the server error message in an accessible banner', async () => {
  const error = new SupportApiError('The requested ticket was not found.', {
    status: 404,
    code: 'TICKET_NOT_FOUND',
    requestId: 'req-agent-42'
  });
  const events = [];
  const view = await mountComponent(SupportAgentConsole, clientFailingFirst(error), (event) => events.push(event));
  try {
    const text = alertText(view.container);
    assert.match(text, /The requested ticket was not found\./);
    assert.match(text, /TICKET_NOT_FOUND/);
    assert.match(text, /req-agent-42/);
    assert.ok(!/stack|at SupportApiError/i.test(text), 'banner must not expose internals');
    const reported = events.filter((event) => event.type === 'error');
    assert.equal(reported.length, 1);
    assert.equal(reported[0].error, error);
  } finally {
    await view.unmount();
  }
});

test('customer widget shows the server error message in an accessible banner', async () => {
  const error = new SupportApiError('The request body must be a single valid JSON object with known fields.', {
    status: 400,
    code: 'INVALID_REQUEST_BODY',
    requestId: 'req-customer-99'
  });
  const view = await mountComponent(SupportCustomerWidget, clientFailingFirst(error));
  try {
    const text = alertText(view.container);
    assert.match(text, /The request body must be a single valid JSON object with known fields\./);
    assert.match(text, /INVALID_REQUEST_BODY/);
    assert.match(text, /req-customer-99/);
    assert.ok(!/stack|at SupportApiError/i.test(text), 'banner must not expose internals');
  } finally {
    await view.unmount();
  }
});

test('a successful retry clears the visible error banner', async () => {
  const error = new SupportApiError('Sign in to continue.', { status: 401, code: 'UNAUTHENTICATED' });
  const view = await mountComponent(SupportCustomerWidget, clientFailingFirst(error));
  try {
    assert.match(alertText(view.container), /Sign in to continue\./);
    await view.retry();
    assert.equal(view.container.querySelector('[role="alert"]'), null);
  } finally {
    await view.unmount();
  }
});

test('unknown non-error failures render a generic message without raw internals', async () => {
  const view = await mountComponent(SupportCustomerWidget, clientFailingFirst('database password: hunter2'));
  try {
    const text = alertText(view.container);
    assert.match(text, /Something went wrong\. Please try again\./);
    assert.ok(!text.includes('hunter2'));
  } finally {
    await view.unmount();
  }
});
