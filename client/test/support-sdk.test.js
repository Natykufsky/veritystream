import test from 'node:test';
import assert from 'node:assert/strict';
import { SupportApiError, createSupportClient } from '../dist/index.js';

function jsonResponse(body, status = 200) {
  return {
    ok: status >= 200 && status < 300,
    status,
    json: async () => body
  };
}

test('SupportClient: createSupportTicket sends namespaced payload, auth token, and idempotency key', async () => {
  const calls = [];
  const client = createSupportClient({
    apiBase: '/api/v1/support/',
    authTokenProvider: () => 'jwt-abc',
    fetch: async (url, init) => {
      calls.push({ url, init });
      return jsonResponse({ data: { id: 't-1', subject: 'Help' }, request_id: 'req-create' }, 201);
    }
  });

  const response = await client.createSupportTicket(
    { subject: ' Help ', priority: 'high', tenantId: 'tenant-1' },
    { idempotencyKey: 'create-1' }
  );

  assert.equal(response.data.id, 't-1');
  assert.equal(response.request_id, 'req-create');
  assert.equal(calls.length, 1);
  assert.equal(calls[0].url, '/api/v1/support/tickets');
  assert.equal(calls[0].init.method, 'POST');
  assert.equal(calls[0].init.headers.Authorization, 'Bearer jwt-abc');
  assert.equal(calls[0].init.headers['Idempotency-Key'], 'create-1');
  assert.deepEqual(JSON.parse(calls[0].init.body), {
    subject: 'Help',
    tenant_id: 'tenant-1',
    priority: 'high'
  });
});

test('SupportClient: listSupportTickets maps camelCase filters to server query parameters', async () => {
  const calls = [];
  const client = createSupportClient({
    fetch: async (url, init) => {
      calls.push({ url, init });
      return jsonResponse({ data: [] });
    }
  });

  await client.listSupportTickets({
    tenantId: 'tenant-1',
    requesterId: 'user-1',
    assigneeId: 'agent-1',
    status: 'open',
    priority: 'urgent',
    q: 'login',
    after: '2026-01-01T00:00:00Z',
    limit: 25,
    offset: 10
  });

  const url = new URL(calls[0].url, 'https://support.test');
  assert.equal(url.pathname, '/api/v1/support/tickets');
  assert.equal(url.searchParams.get('tenant_id'), 'tenant-1');
  assert.equal(url.searchParams.get('requester_id'), 'user-1');
  assert.equal(url.searchParams.get('assignee_id'), 'agent-1');
  assert.equal(url.searchParams.get('status'), 'open');
  assert.equal(url.searchParams.get('priority'), 'urgent');
  assert.equal(url.searchParams.get('q'), 'login');
  assert.equal(url.searchParams.get('after'), '2026-01-01T00:00:00Z');
  assert.equal(url.searchParams.get('limit'), '25');
  assert.equal(url.searchParams.get('offset'), '10');
  assert.equal(calls[0].init.headers['Idempotency-Key'], undefined);
});

test('SupportClient: searchSupportTickets requires a non-empty q before fetching', async () => {
  let fetched = false;
  const client = createSupportClient({
    fetch: async () => {
      fetched = true;
      return jsonResponse({ data: [] });
    }
  });

  await assert.rejects(
    () => client.searchSupportTickets({ q: '   ' }),
    (error) => error instanceof SupportApiError && error.code === 'INVALID_REQUEST'
  );
  assert.equal(fetched, false);

  await client.searchSupportTickets({ q: 'invoice', status: 'pending' });
  assert.equal(fetched, true);
});

test('SupportClient: maps API error envelopes to typed errors with status and request id', async () => {
  const client = createSupportClient({
    fetch: async () => jsonResponse({ error: { code: 'FORBIDDEN', message: 'access denied' }, request_id: 'req-403' }, 403)
  });

  await assert.rejects(
    () => client.getSupportTicket('t-2'),
    (error) =>
      error instanceof SupportApiError &&
      error.status === 403 &&
      error.code === 'FORBIDDEN' &&
      error.requestId === 'req-403' &&
      error.message === 'access denied'
  );
});

test('SupportClient: mutations forward idempotency keys and AbortSignal and encode ids', async () => {
  const calls = [];
  const controller = new AbortController();
  const client = createSupportClient({
    fetch: async (url, init) => {
      calls.push({ url, init });
      return jsonResponse({ data: { id: 't/3' } });
    }
  });

  await client.setSupportTicketStatus('t/3', { status: 'closed' }, {
    idempotencyKey: 'status-1',
    signal: controller.signal
  });

  assert.equal(calls[0].url, '/api/v1/support/tickets/t%2F3/status');
  assert.deepEqual(JSON.parse(calls[0].init.body), { status: 'closed' });
  assert.equal(calls[0].init.headers['Idempotency-Key'], 'status-1');
  assert.equal(calls[0].init.signal, controller.signal);
});

test('SupportClient: ifMatch becomes If-Match without entering the JSON body or query', async () => {
  const calls = [];
  const client = createSupportClient({
    fetch: async (url, init) => {
      calls.push({ url, init });
      return jsonResponse({ data: { id: 't-4', version: 4 } });
    }
  });

  const response = await client.updateSupportTicket('t-4', { subject: 'Updated' }, { ifMatch: 4 });

  assert.equal(response.data.version, 4);
  assert.equal(calls[0].url, '/api/v1/support/tickets/t-4');
  assert.equal(calls[0].init.headers['If-Match'], '4');
  const body = JSON.parse(calls[0].init.body);
  assert.deepEqual(body, { subject: 'Updated' });
  assert.equal(Object.hasOwn(body, 'ifMatch'), false);

  await client.setSupportTicketStatus('t-4', 'closed', { ifMatch: 0 });
  assert.equal(calls[1].init.headers['If-Match'], '0');
  assert.deepEqual(JSON.parse(calls[1].init.body), { status: 'closed' });

  await assert.rejects(
    () => client.assignSupportTicket('t-4', 'agent-1', { ifMatch: -1 }),
    (error) => error instanceof SupportApiError && error.code === 'INVALID_REQUEST'
  );
  assert.equal(calls.length, 2);
});

test('SupportClient: uploadSupportAttachment forwards ifMatch on the multipart request', async () => {
  const calls = [];
  const client = createSupportClient({
    fetch: async (url, init) => {
      calls.push({ url, init });
      return jsonResponse({ data: { id: 'f-1', room_id: 'ticket:t-5', file_name: 'note.txt' } });
    }
  });

  await client.uploadSupportAttachment('t-5', new Blob(['note']), { ifMatch: 7 });

  assert.equal(calls[0].url, '/api/v1/support/tickets/t-5/attachments');
  assert.equal(calls[0].init.headers['If-Match'], '7');
  assert.equal(calls[0].init.body.get('ifMatch'), null);
});

test('SupportClient: getSupportMetrics calls /metrics and returns the snapshot', async () => {
  const calls = [];
  const metrics = {
    tickets_created: 10,
    tickets_updated: 20,
    tickets_closed: 5,
    replies_published: 30,
    sla_breaches: 2,
    escalations: 3,
    notifications_sent: 40,
    notifications_failed: 1,
    searches: 12,
    search_latency_ns: 1500000
  };
  const client = createSupportClient({
    fetch: async (url, init) => {
      calls.push({ url, init });
      return jsonResponse({ data: metrics, request_id: 'req-metrics' });
    }
  });

  const response = await client.getSupportMetrics();

  assert.deepEqual(response.data, metrics);
  assert.equal(response.request_id, 'req-metrics');
  assert.equal(calls.length, 1);
  assert.equal(calls[0].url, '/api/v1/support/metrics');
  assert.equal(calls[0].init.method, 'GET');
  assert.equal(calls[0].init.body, undefined);
});

test('SupportClient: ticket responses tolerate the version field', async () => {
  const client = createSupportClient({
    fetch: async () => jsonResponse({ data: { id: 't-6', subject: 'Help', version: 11 } })
  });

  const response = await client.getSupportTicket('t-6');

  assert.equal(response.data.version, 11);
});

class MockWebSocket {
  static OPEN = 1;
  static last = null;

  constructor(url) {
    this.url = url;
    this.readyState = MockWebSocket.OPEN;
    this.closed = false;
    MockWebSocket.last = this;
  }

  close() {
    this.closed = true;
    this.readyState = 3;
  }

  emit(message) {
    if (this.onmessage) this.onmessage({ data: JSON.stringify(message) });
  }
}

test('SupportClient: subscribeSupportEvents opens the ticket room and supports unsubscribe', async () => {
  globalThis.WebSocket = MockWebSocket;
  const client = createSupportClient({
    wsBase: 'https://support.test',
    authTokenProvider: () => 'stream-token'
  });
  const received = [];
  const subscription = client.subscribeSupportEvents('t-9', (event) => received.push(event));
  await subscription.ready;

  assert.ok(MockWebSocket.last.url.startsWith('wss://support.test/ws?'));
  const url = new URL(MockWebSocket.last.url);
  assert.equal(url.searchParams.get('room'), 'ticket:t-9');
  assert.equal(url.searchParams.get('token'), 'stream-token');

  MockWebSocket.last.emit({
    id: 'm-1',
    room_id: 'ticket:t-9',
    sender_id: 'agent-1',
    type: 'chat_message',
    payload: { body: 'hello', visibility: 'public' },
    created_at: '2026-01-01T00:00:00Z'
  });
  assert.equal(received.length, 1);
  assert.equal(received[0].payload.body, 'hello');

  subscription.unsubscribe();
  assert.equal(MockWebSocket.last.closed, true);
});
