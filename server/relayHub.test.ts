import test from 'node:test';
import assert from 'node:assert/strict';
import { RelayHub, type RelaySocketLike } from './relayHub.ts';

class MockSocket implements RelaySocketLike {
  public readyState = 1;
  public bufferedAmount = 0;
  public sent: Array<Record<string, unknown>> = [];
  public closeCalls: Array<{ code?: number; reason?: string }> = [];

  public send(data: string) {
    this.sent.push(JSON.parse(data) as Record<string, unknown>);
  }

  public close(code?: number, reason?: string) {
    this.readyState = 3;
    this.closeCalls.push({ code, reason });
  }
}

test('RelayHub pairs host and guest, forwards messages bidirectionally, and cleans up rooms', () => {
  const hub = new RelayHub();
  const hostWs = new MockSocket();
  const guestWs = new MockSocket();

  hub.handleMessage(hostWs, JSON.stringify({ type: 'relay-join', roomCode: 'xmas-1234', role: 'host' }));
  assert.deepEqual(hostWs.sent.at(-1), {
    type: 'relay-joined',
    roomCode: 'XMAS-1234',
    role: 'host',
    partnerOnline: false,
  });

  hub.handleMessage(guestWs, JSON.stringify({ type: 'relay-join', roomCode: '1234', role: 'guest' }));
  assert.deepEqual(guestWs.sent.at(-1), {
    type: 'relay-joined',
    roomCode: 'XMAS-1234',
    role: 'guest',
    partnerOnline: true,
  });
  assert.deepEqual(hostWs.sent.at(-1), {
    type: 'relay-partner-status',
    online: true,
  });

  // Host -> Guest
  hub.handleMessage(
    hostWs,
    JSON.stringify({
      type: 'relay-forward',
      msg: { type: 'gift-end', giftId: 'g1' },
    }),
  );
  assert.deepEqual(guestWs.sent.at(-1), {
    type: 'relay-message',
    from: 'vxtree-v1-xmas1234-host',
    msg: { type: 'gift-end', giftId: 'g1' },
  });

  // Guest -> Host
  hub.handleMessage(
    guestWs,
    JSON.stringify({
      type: 'relay-forward',
      msg: { type: 'gift-ack', giftId: 'g1' },
    }),
  );
  assert.deepEqual(hostWs.sent.at(-1), {
    type: 'relay-message',
    from: 'vxtree-v1-xmas1234-guest',
    msg: { type: 'gift-ack', giftId: 'g1' },
  });

  assert.equal(hub.roomCount, 1);
  hub.handleDisconnect(hostWs);
  assert.deepEqual(guestWs.sent.at(-1), { type: 'relay-partner-status', online: false });
  hub.handleDisconnect(guestWs);
  assert.equal(hub.roomCount, 0);
});

test('RelayHub replaces stale role slot cleanly and rejects invalid inputs', () => {
  const hub = new RelayHub();
  const hostOld = new MockSocket();
  const hostNew = new MockSocket();
  const guest = new MockSocket();

  hub.handleMessage(hostOld, JSON.stringify({ type: 'relay-join', roomCode: 'XMAS-5555', role: 'host' }));
  hub.handleMessage(guest, JSON.stringify({ type: 'relay-join', roomCode: 'XMAS-5555', role: 'guest' }));
  const guestMsgsBeforeSwap = guest.sent.length;

  hub.handleMessage(hostNew, JSON.stringify({ type: 'relay-join', roomCode: 'XMAS-5555', role: 'host' }));
  assert.equal(hostOld.closeCalls.length, 1);
  // Disconnecting old socket must not tear down new host slot or mark guest offline
  hub.handleDisconnect(hostOld);
  assert.equal(
    guest.sent.slice(guestMsgsBeforeSwap).some((m) => m.type === 'relay-partner-status' && m.online === false),
    false,
  );

  // Reject malformed / invalid wire payloads
  hub.handleMessage(hostNew, 'not-json');
  assert.equal(hostNew.sent.at(-1)?.type, 'relay-error');

  hub.handleMessage(hostNew, JSON.stringify({ type: 'relay-forward', msg: { type: 'unknown-type' } }));
  assert.equal(hostNew.sent.at(-1)?.type, 'relay-error');
});
