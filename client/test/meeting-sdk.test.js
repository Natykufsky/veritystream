import test from 'node:test';
import assert from 'node:assert/strict';
import {
  DEFAULT_MEETING_API_BASE,
  MeetingApiError,
  MeetingSignalClient,
  createMeetingClient,
  createVerityStream,
  parseMeetingSignalEnvelope,
  validateMeetingSignalMessage
} from '../dist/index.js';

function jsonResponse(body, status = 200) {
  return {
    ok: status >= 200 && status < 300,
    status,
    json: async () => body
  };
}

const meetingRoom = {
  id: 'room-1',
  name: 'Standup',
  host_id: 'user-1',
  status: 'active',
  version: 1,
  created_at: '2026-01-01T00:00:00Z'
};

const meetingParticipant = {
  id: 'p-1',
  room_id: 'room-1',
  user_id: 'user-1',
  display_name: 'Alice',
  role: 'host',
  muted: false,
  hand_raised: false,
  joined_at: '2026-01-01T00:00:00Z'
};

test('MeetingClient: builds namespaced REST URLs, bodies, and auth headers', async () => {
  assert.equal(DEFAULT_MEETING_API_BASE, '/api/v1/meetings');
  const calls = [];
  const client = createMeetingClient({
    apiBase: '/custom/meetings/',
    authTokenProvider: () => 'jwt-abc',
    fetch: async (url, init) => {
      calls.push({ url, init });
      return jsonResponse({ data: meetingRoom, request_id: 'req-1' });
    }
  });

  const created = await client.createMeetingRoom('  Standup  ', { idempotencyKey: 'create-1' });
  assert.equal(created.data.id, 'room-1');
  assert.equal(created.request_id, 'req-1');
  assert.equal(calls[0].url, '/custom/meetings/rooms');
  assert.equal(calls[0].init.method, 'POST');
  assert.equal(calls[0].init.headers.Authorization, 'Bearer jwt-abc');
  assert.equal(calls[0].init.headers['Idempotency-Key'], 'create-1');
  assert.deepEqual(JSON.parse(calls[0].init.body), { name: 'Standup' });

  await client.listMeetingRooms({ tenantId: 'tenant-1', status: 'active', limit: 10, offset: 2 });
  const listUrl = new URL(calls[1].url, 'https://meet.test');
  assert.equal(listUrl.pathname, '/custom/meetings/rooms');
  assert.equal(listUrl.searchParams.get('tenant_id'), 'tenant-1');
  assert.equal(listUrl.searchParams.get('status'), 'active');
  assert.equal(listUrl.searchParams.get('limit'), '10');
  assert.equal(listUrl.searchParams.get('offset'), '2');

  await client.getMeetingRoom('room:1');
  assert.equal(calls[2].url, '/custom/meetings/rooms/room%3A1');

  await client.endMeetingRoom('room-1');
  assert.equal(calls[3].url, '/custom/meetings/rooms/room-1');
  assert.equal(calls[3].init.method, 'DELETE');

  await client.setMeetingPresenter('room-1', 'p-1');
  assert.equal(calls[4].url, '/custom/meetings/rooms/room-1/presenter');
  assert.deepEqual(JSON.parse(calls[4].init.body), { participant_id: 'p-1' });

  await client.muteMeetingParticipant('room-1', 'p-1', true);
  assert.equal(calls[5].url, '/custom/meetings/rooms/room-1/mute');
  assert.deepEqual(JSON.parse(calls[5].init.body), { participant_id: 'p-1', muted: true });

  await client.kickMeetingParticipant('room-1', 'p-1');
  assert.equal(calls[6].url, '/custom/meetings/rooms/room-1/kick');

  await client.raiseMeetingHand('room-1', 'p-1', false);
  assert.equal(calls[7].url, '/custom/meetings/rooms/room-1/hand');
  assert.deepEqual(JSON.parse(calls[7].init.body), { participant_id: 'p-1', raised: false });

  await client.startMeetingRecording('room-1');
  assert.equal(calls[8].url, '/custom/meetings/rooms/room-1/recordings');
  assert.equal(calls[8].init.method, 'POST');
  assert.equal(calls[8].init.body, undefined);

  await client.getMeetingRecording('room-1', 'rec-1');
  assert.equal(calls[9].url, '/custom/meetings/rooms/room-1/recordings/rec-1');

  await client.stopMeetingRecording('room-1', 'rec-1');
  assert.equal(calls[10].url, '/custom/meetings/rooms/room-1/recordings/rec-1/stop');

  await client.addMeetingRecordingSegment('room-1', 'rec-1', {
    fileId: 'file-1',
    contentType: 'video/webm',
    durationMs: 1200
  });
  assert.equal(calls[11].url, '/custom/meetings/rooms/room-1/recordings/rec-1/segments');
  assert.deepEqual(JSON.parse(calls[11].init.body), {
    file_id: 'file-1',
    content_type: 'video/webm',
    duration_ms: 1200
  });

  await client.listMeetingEvents('room-1', { limit: 5, offset: 1 });
  assert.equal(calls[12].url, '/custom/meetings/rooms/room-1/events?limit=5&offset=1');

  await client.getMeetingMetrics();
  assert.equal(calls[13].url, '/custom/meetings/metrics');
});

test('VerityStreamClient: meeting-scoped methods reuse the configured apiBase and token', async () => {
  class MockWebSocket {
    static OPEN = 1;
    constructor() {
      this.readyState = MockWebSocket.OPEN;
    }
    send() {}
    close() {}
  }
  globalThis.WebSocket = MockWebSocket;
  const calls = [];
  globalThis.fetch = async (url, init) => {
    calls.push({ url, init });
    return jsonResponse({ data: meetingRoom });
  };

  const client = createVerityStream({
    url: 'https://chat.test',
    room: 'chat-room',
    userId: 'user-1',
    token: 'jwt-123',
    apiBase: '/api/v1/meetings',
    autoReconnect: false
  });
  await client.createMeetingRoom('Daily');

  assert.equal(calls[0].url, '/api/v1/meetings/rooms');
  assert.equal(calls[0].init.headers.Authorization, 'Bearer jwt-123');
  client.destroy();
});

test('MeetingClient: rejects invalid names, ids, filters, and segment input before fetching', async () => {
  let fetched = false;
  const client = createMeetingClient({
    fetch: async () => {
      fetched = true;
      return jsonResponse({ data: {} });
    }
  });

  const invalid = (error) => error instanceof MeetingApiError && error.code === 'INVALID_REQUEST';
  await assert.rejects(() => client.createMeetingRoom('   '), invalid);
  await assert.rejects(() => client.getMeetingRoom('bad id'), invalid);
  await assert.rejects(() => client.listMeetingRooms({ status: 'endedd' }), invalid);
  await assert.rejects(() => client.listMeetingRooms({ limit: 101 }), invalid);
  await assert.rejects(() => client.listMeetingEvents('room-1', { offset: -1 }), invalid);
  await assert.rejects(
    () => client.addMeetingRecordingSegment('room-1', 'rec-1', { fileId: 'file-1', contentType: 'x', durationMs: -1 }),
    invalid
  );
  await assert.rejects(() => client.muteMeetingParticipant('room-1', 'p-1', 'yes'), invalid);
  assert.equal(fetched, false);
});

test('MeetingClient: maps meeting error envelopes to typed errors', async () => {
  const client = createMeetingClient({
    fetch: async () =>
      jsonResponse({ error: { code: 'ROOM_ENDED', message: 'meeting has ended' }, request_id: 'req-409' }, 409)
  });

  await assert.rejects(
    () => client.getMeetingRoom('room-1'),
    (error) =>
      error instanceof MeetingApiError &&
      error.status === 409 &&
      error.code === 'ROOM_ENDED' &&
      error.requestId === 'req-409' &&
      error.message === 'meeting has ended'
  );
});

test('parseMeetingSignalEnvelope: decodes valid frames and rejects malformed ones', () => {
  const envelope = parseMeetingSignalEnvelope(
    JSON.stringify({
      type: 'joined',
      from: 'p-1',
      room: meetingRoom,
      participant: meetingParticipant,
      participants: [meetingParticipant],
      sdp_mline_index: 0
    })
  );
  assert.equal(envelope.type, 'joined');
  assert.equal(envelope.room.name, 'Standup');
  assert.equal(envelope.participant.role, 'host');
  assert.equal(envelope.participants.length, 1);

  const errorEnvelope = parseMeetingSignalEnvelope(
    JSON.stringify({ type: 'error', error: { code: 'INVALID_SIGNAL', message: 'bad frame' } })
  );
  assert.equal(errorEnvelope.error.code, 'INVALID_SIGNAL');

  const invalidResponse = (error) => error instanceof MeetingApiError && error.code === 'INVALID_RESPONSE';
  assert.throws(() => parseMeetingSignalEnvelope('{not json'), invalidResponse);
  assert.throws(() => parseMeetingSignalEnvelope(JSON.stringify({ type: 1 })), invalidResponse);
  assert.throws(
    () => parseMeetingSignalEnvelope(JSON.stringify({ type: 'joined', participant: { id: 'p-1' } })),
    invalidResponse
  );
  assert.throws(
    () => parseMeetingSignalEnvelope(JSON.stringify({ type: 'error', error: { code: 'X' } })),
    invalidResponse
  );
});

test('validateMeetingSignalMessage: accepts the union and rejects malformed frames', () => {
  const valid = [
    { type: 'offer', to: 'p-2', sdp: 'v=0' },
    { type: 'answer', to: 'p-2', sdp: 'v=0' },
    { type: 'ice', to: 'p-2', candidate: 'candidate:1', sdp_mid: '0', sdp_mline_index: 0 },
    { type: 'present_start' },
    { type: 'present_stop' },
    { type: 'mute', participant_id: 'p-1', muted: true },
    { type: 'kick', participant_id: 'p-1' },
    { type: 'raise_hand', participant_id: 'p-1', raised: false },
    { type: 'recording_start' },
    { type: 'recording_stop', recording_id: 'rec-1' },
    { type: 'segment', recording_id: 'rec-1', file_id: 'file-1', content_type: 'video/webm', duration_ms: 1200 },
    { type: 'leave' }
  ];
  for (const message of valid) assert.deepEqual(validateMeetingSignalMessage(message), message);

  const invalid = [
    { type: 'offer', to: 'p-2' },
    { type: 'offer', to: 'p-2', sdp: 'v=0', extra: true },
    { type: 'ice', to: 'p-2' },
    { type: 'ice', to: 'p-2', candidate: 'c', sdp_mline_index: -1 },
    { type: 'mute', participant_id: 'p-1' },
    { type: 'raise_hand', participant_id: 'p-1', raised: 'yes' },
    { type: 'recording_stop', recording_id: 'bad id' },
    { type: 'segment', recording_id: 'rec-1', file_id: 'file-1', content_type: 'video/webm', duration_ms: -1 },
    { type: 'unknown' }
  ];
  for (const message of invalid) {
    assert.throws(() => validateMeetingSignalMessage(message), (error) => error instanceof MeetingApiError && error.code === 'INVALID_REQUEST');
  }
});

test('MeetingSignalClient: derives the ws URL, authenticates via query token, decodes frames, and validates sends', async () => {
  class MockWebSocket {
    static OPEN = 1;
    static last = null;
    constructor(url) {
      this.url = url;
      this.readyState = MockWebSocket.OPEN;
      this.sent = [];
      MockWebSocket.last = this;
    }
    send(data) {
      this.sent.push(JSON.parse(data));
    }
    close() {
      this.readyState = 3;
    }
    emit(data) {
      if (this.onmessage) this.onmessage({ data: typeof data === 'string' ? data : JSON.stringify(data) });
    }
  }
  globalThis.WebSocket = MockWebSocket;

  const received = [];
  const errors = [];
  const signal = new MeetingSignalClient({
    wsBase: 'https://meet.test/api/v1/meetings',
    roomId: 'room-1',
    name: 'Alice',
    presenter: true,
    authTokenProvider: () => 'jwt-xyz',
    onError: (error) => errors.push(error)
  });
  await signal.ready;

  const url = new URL(MockWebSocket.last.url);
  assert.equal(url.protocol, 'wss:');
  assert.equal(url.pathname, '/api/v1/meetings/signal');
  assert.equal(url.searchParams.get('room'), 'room-1');
  assert.equal(url.searchParams.get('name'), 'Alice');
  assert.equal(url.searchParams.get('presenter'), 'true');
  assert.equal(url.searchParams.get('token'), 'jwt-xyz');

  signal.send({ type: 'offer', to: 'p-2', sdp: 'v=0' });
  assert.deepEqual(MockWebSocket.last.sent[0], { type: 'offer', to: 'p-2', sdp: 'v=0' });

  signal.onMessage((envelope) => received.push(envelope));
  MockWebSocket.last.emit({ type: 'participant_muted', participant: meetingParticipant });
  assert.equal(received.length, 1);
  assert.equal(received[0].participant.id, 'p-1');

  assert.throws(
    () => signal.send({ type: 'mute', participant_id: 'p-1' }),
    (error) => error instanceof MeetingApiError && error.code === 'INVALID_REQUEST'
  );
  assert.equal(MockWebSocket.last.sent.length, 1);

  MockWebSocket.last.emit('{invalid');
  assert.equal(errors.length, 1);
  assert.equal(errors[0].code, 'INVALID_RESPONSE');

  signal.close();
  assert.equal(MockWebSocket.last.readyState, 3);
});

test('MeetingSignalClient: supports async token providers and validates connection options', async () => {
  class MockWebSocket {
    static OPEN = 1;
    static last = null;
    constructor(url) {
      this.url = url;
      this.readyState = MockWebSocket.OPEN;
      MockWebSocket.last = this;
    }
    send() {}
    close() {}
  }
  globalThis.WebSocket = MockWebSocket;

  const signal = new MeetingSignalClient({
    apiBase: '/api/v1/meetings',
    roomId: 'room-2',
    name: 'Bob',
    authTokenProvider: async () => 'async-token'
  });
  await signal.ready;
  assert.equal(new URL(MockWebSocket.last.url).searchParams.get('token'), 'async-token');
  signal.close();

  assert.throws(
    () => new MeetingSignalClient({ roomId: 'bad id', name: 'Bob' }),
    (error) => error instanceof MeetingApiError && error.code === 'INVALID_REQUEST'
  );
});
