import test from 'node:test';
import assert from 'node:assert/strict';
import { createVerityStream } from '../dist/index.js';

class MockWebSocket {
  static OPEN = 1;
  static instances = [];

  constructor(url) {
    this.url = url;
    this.readyState = MockWebSocket.OPEN;
    this.sent = [];
    MockWebSocket.instances.push(this);
    queueMicrotask(() => {
      if (this.onopen) this.onopen();
    });
  }

  send(data) {
    this.sent.push(JSON.parse(data));
  }

  close() {
    this.readyState = 3;
  }

  simulateServerMessage(msg) {
    if (this.onmessage) {
      this.onmessage({ data: JSON.stringify(msg) });
    }
  }
}

test('VerityStreamClient: connects, sends text & typing, accumulates tokens, and tracks since_id on reconnect', async () => {
  MockWebSocket.instances = [];
  globalThis.WebSocket = MockWebSocket;

  const client = createVerityStream({
    url: 'https://api.verity.test',
    room: 'dev-room',
    userId: 'user-1',
    userName: 'Alice',
    token: 'jwt-123',
    autoReconnect: false
  });

  assert.equal(MockWebSocket.instances.length, 1);
  const ws1 = MockWebSocket.instances[0];
  assert.ok(ws1.url.includes('wss://api.verity.test/ws?'));
  assert.ok(ws1.url.includes('room=dev-room'));
  assert.ok(ws1.url.includes('token=jwt-123'));

  // 1. Send text & typing indicator
  assert.equal(client.sendText('hello world'), true);
  assert.equal(client.sendTyping(true), true);
  assert.equal(ws1.sent.length, 2);
  assert.equal(ws1.sent[0].type, 'text');
  assert.equal(ws1.sent[0].payload, 'hello world');
  assert.equal(ws1.sent[1].type, 'typing');
  assert.deepEqual(ws1.sent[1].payload, { user_id: 'user-1', is_typing: true });

  // 2. Receive incremental token stream & track lastMessageId
  const accumulated = [];
  client.onTokenStream('job-99', (token, fullText) => {
    accumulated.push({ chunk: token.chunk, done: token.done, fullText });
  });

  ws1.simulateServerMessage({
    id: 'msg-101',
    room_id: 'dev-room',
    sender_id: 'bot',
    type: 'stream_token',
    payload: { stream_id: 'job-99', index: 0, chunk: 'Hello ', done: false },
    created_at: new Date().toISOString()
  });

  ws1.simulateServerMessage({
    id: 'msg-102',
    room_id: 'dev-room',
    sender_id: 'bot',
    type: 'stream_end',
    payload: { stream_id: 'job-99', index: 1, chunk: 'Verity!', done: true },
    created_at: new Date().toISOString()
  });

  assert.equal(accumulated.length, 2);
  assert.equal(accumulated[1].fullText, 'Hello Verity!');
  assert.equal(accumulated[1].done, true);

  // 3. Reconnect should include since_id=msg-102 for ring-buffer catch-up
  client.connect();
  assert.equal(MockWebSocket.instances.length, 2);
  const ws2 = MockWebSocket.instances[1];
  assert.ok(ws2.url.includes('since_id=msg-102'), `Expected since_id=msg-102 in ${ws2.url}`);

  client.destroy();
});

test('VerityStreamClient: uploadFile, deleteFile, and getDownloadUrl forward Bearer token and room', async () => {
  MockWebSocket.instances = [];
  globalThis.WebSocket = MockWebSocket;

  const fetchCalls = [];
  globalThis.fetch = async (url, init) => {
    fetchCalls.push({ url, init });
    if (String(url).includes('/complete')) {
      return {
        ok: true,
        status: 201,
        json: async () => ({
          id: 'file-777',
          room_id: 'sec-room',
          uploader_id: 'user-1',
          file_name: 'report.txt',
          content_type: 'text/plain',
          size: 12,
          created_at: new Date().toISOString(),
          custom_meta: { ipfs_cid: 'bafybeigtestcid' }
        })
      };
    }
    return { ok: true, status: 200, json: async () => ({ status: 'ok' }) };
  };

  const client = createVerityStream({
    url: 'https://api.verity.test',
    room: 'sec-room',
    userId: 'user-1',
    token: 'secret-jwt',
    autoReconnect: false
  });

  const blob = new Blob(['hello chunks'], { type: 'text/plain' });
  const progressEvents = [];
  const meta = await client.uploadFile(
    blob,
    'report.txt',
    (pct, cur, total) => progressEvents.push({ pct, cur, total }),
    6 // 2 chunks for 12 bytes
  );

  assert.equal(meta.id, 'file-777');
  assert.equal(meta.custom_meta.ipfs_cid, 'bafybeigtestcid');
  assert.equal(progressEvents.length, 2);
  assert.equal(progressEvents[1].pct, 100);

  // 2 chunk POSTs + 1 complete POST
  assert.equal(fetchCalls.length, 3);
  assert.equal(fetchCalls[0].init.headers['Authorization'], 'Bearer secret-jwt');
  assert.ok(fetchCalls[0].url.includes('room=sec-room'));
  assert.equal(fetchCalls[2].init.headers['Authorization'], 'Bearer secret-jwt');

  // Test deleteFile
  await client.deleteFile('file-777');
  assert.equal(fetchCalls.length, 4);
  assert.equal(fetchCalls[3].init.method, 'DELETE');
  assert.equal(fetchCalls[3].init.headers['Authorization'], 'Bearer secret-jwt');
  assert.ok(fetchCalls[3].url.includes('file_id=file-777'));

  // Test getDownloadUrl
  const dlUrl = client.getDownloadUrl('file-777');
  assert.ok(dlUrl.includes('/api/files/download?'));
  assert.ok(dlUrl.includes('file_id=file-777'));
  assert.ok(dlUrl.includes('room=sec-room'));
  assert.ok(dlUrl.includes('token=secret-jwt'));

  // Test fetchHistory & deleteHistory
  globalThis.fetch = async (url, init) => {
    fetchCalls.push({ url, init });
    if (init.method === 'GET') {
      return {
        ok: true,
        status: 200,
        json: async () => [
          {
            id: 'hist-msg-55',
            room_id: 'sec-room',
            sender_id: 'user-1',
            type: 'text',
            payload: 'from database',
            created_at: new Date().toISOString()
          }
        ]
      };
    }
    return { ok: true, status: 200, json: async () => ({ status: 'history_deleted' }) };
  };

  const history = await client.fetchHistory({ limit: 25 });
  assert.equal(history.length, 1);
  assert.equal(history[0].id, 'hist-msg-55');
  assert.ok(fetchCalls[4].url.includes('/history?room=sec-room&limit=25'));
  assert.equal(fetchCalls[4].init.headers['Authorization'], 'Bearer secret-jwt');

  await client.deleteHistory();
  assert.equal(fetchCalls[5].init.method, 'DELETE');

  client.destroy();
});

test('VerityStreamClient: sendChat publishes typed support messages', () => {
  MockWebSocket.instances = [];
  globalThis.WebSocket = MockWebSocket;

  const client = createVerityStream({
    url: 'wss://api.verity.test',
    room: 'ticket:t-1',
    userId: 'user-1',
    autoReconnect: false
  });

  assert.equal(client.sendChat({ ticket_id: 't-1', body: '  Need help  ', visibility: 'public' }), true);
  const ws = MockWebSocket.instances[0];
  assert.equal(ws.sent.length, 1);
  assert.equal(ws.sent[0].type, 'chat_message');
  assert.equal(ws.sent[0].payload.body, 'Need help');
  assert.equal(ws.sent[0].payload.ticket_id, 't-1');

  assert.equal(client.sendChat({ body: '   ' }), false);
  assert.equal(ws.sent.length, 1);

  client.destroy();
});
