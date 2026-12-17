import test from 'node:test';
import assert from 'node:assert/strict';
import {
  P2PService,
  type BroadcastChannelLike,
  type ConnectionLike,
  type DataChannelLike,
  type PeerLike,
  type WebSocketLike,
} from './p2pService';
import { RelayHub, type RelaySocketLike } from '../../server/relayHub';
import { createPairingConfig } from '../utils/pairing';
import type { ConnectionStatus, P2PWireMessage, SharedGift } from '../types/voxelTree';

class FakeConnection implements ConnectionLike {
  public peer: string;
  public open: boolean = false;
  public peerConnection: RTCPeerConnection | null = null;
  public dataChannel: DataChannelLike;
  public closed: boolean = false;
  private listeners = new Map<string, Array<(...args: any[]) => void>>();
  public remote: FakeConnection | null = null;

  constructor(remotePeerId: string) {
    this.peer = remotePeerId;
    this.dataChannel = {
      readyState: 'connecting',
      bufferedAmount: 0,
      bufferedAmountLowThreshold: 0,
    };
  }

  public on(event: string, cb: (...args: any[]) => void) {
    const arr = this.listeners.get(event) ?? [];
    arr.push(cb);
    this.listeners.set(event, arr);
  }

  public emit(event: string, ...args: any[]) {
    for (const cb of this.listeners.get(event) ?? []) {
      cb(...args);
    }
  }

  public openBoth() {
    this.open = true;
    this.dataChannel.readyState = 'open';
    if (this.remote) {
      this.remote.open = true;
      this.remote.dataChannel.readyState = 'open';
    }
    this.emit('open');
    this.remote?.emit('open');
  }

  public send(data: unknown) {
    if (!this.open || this.closed) {
      throw new Error('Connection is not open');
    }
    const target = this.remote;
    if (!target || target.closed) return;
    const cloned = structuredClone(data);
    queueMicrotask(() => {
      if (!target.closed && target.open) {
        target.emit('data', cloned);
      }
    });
  }

  public close() {
    if (this.closed) return;
    this.closed = true;
    this.open = false;
    this.dataChannel.readyState = 'closed';
    this.emit('close');
  }
}

function linkConnections(a: FakeConnection, b: FakeConnection) {
  a.remote = b;
  b.remote = a;
}

class FakePeer implements PeerLike {
  public id: string;
  public destroyed = false;
  public disconnected = false;
  public reconnectCalls = 0;
  private listeners = new Map<string, Array<(...args: any[]) => void>>();
  public registry: Map<string, FakePeer>;

  constructor(id: string, registry: Map<string, FakePeer>) {
    this.id = id;
    this.registry = registry;
    registry.set(id, this);
  }

  public on(event: string, cb: (...args: any[]) => void) {
    const arr = this.listeners.get(event) ?? [];
    arr.push(cb);
    this.listeners.set(event, arr);
  }

  public emit(event: string, ...args: any[]) {
    for (const cb of this.listeners.get(event) ?? []) {
      cb(...args);
    }
  }

  public connect(remoteId: string): ConnectionLike {
    const a = new FakeConnection(remoteId);
    const target = this.registry.get(remoteId);
    if (target && !target.destroyed && !target.disconnected) {
      const b = new FakeConnection(this.id);
      linkConnections(a, b);
      queueMicrotask(() => {
        target.emit('connection', b);
        queueMicrotask(() => a.openBoth());
      });
    }
    return a;
  }

  public reconnect() {
    this.reconnectCalls += 1;
    this.disconnected = false;
    queueMicrotask(() => this.emit('open', this.id));
  }

  public destroy() {
    this.destroyed = true;
    if (this.registry.get(this.id) === this) {
      this.registry.delete(this.id);
    }
  }
}

function makeLargeGift(id: string, name: string, payloadBytes: number): SharedGift {
  const dataBase64 = 'A'.repeat(payloadBytes);
  return {
    id,
    kind: 'file',
    name,
    mimeType: 'text/plain',
    size: payloadBytes,
    dataBase64,
    createdAt: Date.now(),
    colorIndex: 0,
    slotIndex: 0,
  };
}

test('sends multiple consecutive multi-chunk files over the same WebRTC connection without dropping', async () => {
  const registry = new Map<string, FakePeer>();
  const hostReceived: Array<Omit<SharedGift, 'slotIndex'>> = [];
  const guestReceived: Array<Omit<SharedGift, 'slotIndex'>> = [];
  const hostAcked: string[] = [];

  const guest = new P2PService(
    {
      onStatusChange: () => {},
      onGiftReceived: (gift) => {
        guestReceived.push(gift);
      },
      onGiftAck: () => {},
    },
    {
      createPeer: (id) => {
        const p = new FakePeer(id, registry);
        queueMicrotask(() => p.emit('open', id));
        return p;
      },
      createBroadcastChannel: () => null,
      reconnectIntervalMs: 50000,
      heartbeatIntervalMs: 50000,
    },
  );

  const host = new P2PService(
    {
      onStatusChange: () => {},
      onGiftReceived: (gift) => {
        hostReceived.push(gift);
      },
      onGiftAck: (id) => {
        hostAcked.push(id);
      },
    },
    {
      createPeer: (id) => {
        const p = new FakePeer(id, registry);
        queueMicrotask(() => p.emit('open', id));
        return p;
      },
      createBroadcastChannel: () => null,
      reconnectIntervalMs: 50000,
      heartbeatIntervalMs: 50000,
    },
  );

  guest.connect(createPairingConfig('XMAS-4829', 'guest'));
  await new Promise((r) => setTimeout(r, 20));
  host.connect(createPairingConfig('XMAS-4829', 'host'));
  await new Promise((r) => setTimeout(r, 40));

  assert.equal(host.isConnected(), true);
  assert.equal(guest.isConnected(), true);

  const g1 = makeLargeGift('g1', 'first.txt', 45000);
  const g2 = makeLargeGift('g2', 'second.txt', 52000);
  const g3: SharedGift = {
    id: 'g3',
    kind: 'link',
    name: 'example.com',
    url: 'https://example.com',
    createdAt: Date.now(),
    colorIndex: 1,
    slotIndex: 1,
  };

  assert.equal(await host.sendGift(g1), true);
  assert.equal(await host.sendGift(g2), true);
  assert.equal(await host.sendGift(g3), true);

  assert.deepEqual(hostAcked, ['g1', 'g2', 'g3']);
  assert.equal(guestReceived.length, 3);
  assert.equal(guestReceived[0].dataBase64, g1.dataBase64);
  assert.equal(guestReceived[1].dataBase64, g2.dataBase64);
  assert.equal(guestReceived[2].url, g3.url);
  assert.equal(hostReceived.length, 0);

  host.destroy();
  guest.destroy();
});

test('guest promotes a new incoming connection from host even when its old NAT channel still reports open', async () => {
  const registry = new Map<string, FakePeer>();
  const guestStatuses: ConnectionStatus[] = [];
  const guestReceived: string[] = [];

  const makePeer = (id: string) => {
    const p = new FakePeer(id, registry);
    queueMicrotask(() => p.emit('open', id));
    return p;
  };

  const guest = new P2PService(
    {
      onStatusChange: (s) => guestStatuses.push(s),
      onGiftReceived: (g) => {
        guestReceived.push(g.id);
      },
      onGiftAck: () => {},
    },
    {
      createPeer: makePeer,
      createBroadcastChannel: () => null,
      reconnectIntervalMs: 50000,
      heartbeatIntervalMs: 50000,
    },
  );

  const host1 = new P2PService(
    {
      onStatusChange: () => {},
      onGiftReceived: () => {},
      onGiftAck: () => {},
    },
    {
      createPeer: makePeer,
      createBroadcastChannel: () => null,
      reconnectIntervalMs: 50000,
      heartbeatIntervalMs: 50000,
    },
  );

  guest.connect(createPairingConfig('XMAS-7777', 'guest'));
  await new Promise((r) => setTimeout(r, 20));
  host1.connect(createPairingConfig('XMAS-7777', 'host'));
  await new Promise((r) => setTimeout(r, 40));
  assert.equal(guest.isConnected(), true);

  // Simulate Host restarting / redialing from a fresh peer while Guest's old channel
  // has not fired 'close' yet (half-open NAT).
  const statusesBeforeReconnect = guestStatuses.length;
  const host2 = new P2PService(
    {
      onStatusChange: () => {},
      onGiftReceived: () => {},
      onGiftAck: () => {},
    },
    {
      createPeer: makePeer,
      createBroadcastChannel: () => null,
      reconnectIntervalMs: 50000,
      heartbeatIntervalMs: 50000,
    },
  );
  host2.connect(createPairingConfig('XMAS-7777', 'host'));
  await new Promise((r) => setTimeout(r, 50));

  // Guest must not flicker to friend-offline when closing the superseded channel.
  const statusesDuringSwap = guestStatuses.slice(statusesBeforeReconnect);
  assert.equal(statusesDuringSwap.includes('friend-offline'), false);
  assert.equal(guest.isConnected(), true);

  const ok = await host2.sendGift(makeLargeGift('after-reconnect', 'photo.txt', 24000));
  assert.equal(ok, true);
  assert.deepEqual(guestReceived, ['after-reconnect']);

  host1.destroy();
  host2.destroy();
  guest.destroy();
});

test('reconnect loop recovers peer signaling when peer.disconnected stays true', async () => {
  let createdPeer: FakePeer | null = null;
  const registry = new Map<string, FakePeer>();

  const svc = new P2PService(
    {
      onStatusChange: () => {},
      onGiftReceived: () => {},
      onGiftAck: () => {},
    },
    {
      createPeer: (id) => {
        createdPeer = new FakePeer(id, registry);
        queueMicrotask(() => createdPeer?.emit('open', id));
        return createdPeer;
      },
      createBroadcastChannel: () => null,
      reconnectIntervalMs: 40,
      heartbeatIntervalMs: 50000,
    },
  );

  svc.connect(createPairingConfig('XMAS-3333', 'host'));
  await new Promise((r) => setTimeout(r, 20));
  assert.ok(createdPeer);

  // Force peer into disconnected state without firing a new 'disconnected' event
  (createdPeer as FakePeer).disconnected = true;
  (svc as unknown as { lastPeerReconnectAt: number }).lastPeerReconnectAt = 0;

  await new Promise((r) => setTimeout(r, 70));
  assert.equal((createdPeer as FakePeer).reconnectCalls >= 1, true);
  assert.equal((createdPeer as FakePeer).disconnected, false);

  svc.destroy();
});

test('BroadcastChannel bridge connects local tabs, delivers multiple gifts, and detects bye', async () => {
  const channels = new Map<string, Set<BroadcastChannelLike>>();
  const createChannel = (name: string): BroadcastChannelLike => {
    const set = channels.get(name) ?? new Set<BroadcastChannelLike>();
    channels.set(name, set);
    const ch: BroadcastChannelLike = {
      onmessage: null,
      postMessage: (data) => {
        queueMicrotask(() => {
          for (const peer of set) {
            if (peer !== ch) {
              peer.onmessage?.({ data } as MessageEvent<{ from: string; msg: P2PWireMessage }>);
            }
          }
        });
      },
      close: () => {
        set.delete(ch);
      },
    };
    set.add(ch);
    return ch;
  };

  const guestReceived: string[] = [];
  const guestStatuses: ConnectionStatus[] = [];

  const host = new P2PService(
    {
      onStatusChange: () => {},
      onGiftReceived: () => {},
      onGiftAck: () => {},
    },
    {
      createPeer: (id) => new FakePeer(id, new Map()),
      createBroadcastChannel: createChannel,
      reconnectIntervalMs: 50000,
      heartbeatIntervalMs: 50000,
    },
  );
  const guest = new P2PService(
    {
      onStatusChange: (s) => guestStatuses.push(s),
      onGiftReceived: (g) => {
        guestReceived.push(g.id);
      },
      onGiftAck: () => {},
    },
    {
      createPeer: (id) => new FakePeer(id, new Map()),
      createBroadcastChannel: createChannel,
      reconnectIntervalMs: 50000,
      heartbeatIntervalMs: 50000,
    },
  );

  host.connect(createPairingConfig('XMAS-9999', 'host'));
  guest.connect(createPairingConfig('XMAS-9999', 'guest'));
  await new Promise((r) => setTimeout(r, 30));

  assert.equal(host.isConnected(), true);
  assert.equal(guest.isConnected(), true);

  assert.equal(await host.sendGift(makeLargeGift('bc-1', 'one.txt', 20000)), true);
  assert.equal(await host.sendGift(makeLargeGift('bc-2', 'two.txt', 25000)), true);
  assert.deepEqual(guestReceived, ['bc-1', 'bc-2']);

  host.disconnect();
  await new Promise((r) => setTimeout(r, 20));
  assert.equal(guest.isConnected(), false);
  assert.equal(guestStatuses.at(-1), 'friend-offline');

  guest.destroy();
  host.destroy();
});

function createPairedHubSocket(hub: RelayHub): WebSocketLike {
  let closed = false;
  const serverEndpoint: RelaySocketLike = {
    get readyState() {
      return closed ? 3 : 1;
    },
    bufferedAmount: 0,
    send: (data: string) => {
      if (closed) return;
      queueMicrotask(() => {
        if (!closed) clientEndpoint.onmessage?.({ data });
      });
    },
    close: () => {
      if (closed) return;
      closed = true;
      queueMicrotask(() => clientEndpoint.onclose?.({}));
    },
  };

  const clientEndpoint: WebSocketLike = {
    get readyState() {
      return closed ? 3 : 1;
    },
    bufferedAmount: 0,
    onopen: null,
    onmessage: null,
    onclose: null,
    onerror: null,
    send: (data: string) => {
      if (closed) throw new Error('WebSocket closed');
      queueMicrotask(() => {
        if (!closed) hub.handleMessage(serverEndpoint, data);
      });
    },
    close: () => {
      if (closed) return;
      closed = true;
      hub.handleDisconnect(serverEndpoint);
      queueMicrotask(() => clientEndpoint.onclose?.({}));
    },
  };

  queueMicrotask(() => {
    if (!closed) clientEndpoint.onopen?.({});
  });

  return clientEndpoint;
}

test('Auto Relay delivers bidirectional multi-chunk files even when WebRTC is completely blocked', async () => {
  const hub = new RelayHub();
  const hostReceived: Array<Omit<SharedGift, 'slotIndex'>> = [];
  const guestReceived: Array<Omit<SharedGift, 'slotIndex'>> = [];
  const hostStatuses: Array<{ status: ConnectionStatus; detail?: string }> = [];

  const blockedPeer = (id: string): PeerLike => {
    const p = new FakePeer(id, new Map());
    queueMicrotask(() => p.emit('error', { type: 'peer-unavailable' }));
    return p;
  };

  const host = new P2PService(
    {
      onStatusChange: (status, detail) => hostStatuses.push({ status, detail }),
      onGiftReceived: (g) => {
        hostReceived.push(g);
      },
      onGiftAck: () => {},
    },
    {
      createPeer: blockedPeer,
      createBroadcastChannel: () => null,
      createWebSocket: () => createPairedHubSocket(hub),
      relayUrl: 'ws://test.local/ws',
      reconnectIntervalMs: 50000,
      heartbeatIntervalMs: 50000,
    },
  );

  const guest = new P2PService(
    {
      onStatusChange: () => {},
      onGiftReceived: (g) => {
        guestReceived.push(g);
      },
      onGiftAck: () => {},
    },
    {
      createPeer: blockedPeer,
      createBroadcastChannel: () => null,
      createWebSocket: () => createPairedHubSocket(hub),
      relayUrl: 'ws://test.local/ws',
      reconnectIntervalMs: 50000,
      heartbeatIntervalMs: 50000,
    },
  );

  host.connect(createPairingConfig('XMAS-AUTO', 'host'));
  guest.connect(createPairingConfig('XMAS-AUTO', 'guest'));
  await new Promise((r) => setTimeout(r, 40));

  assert.equal(host.isConnected(), true);
  assert.equal(guest.isConnected(), true);
  assert.equal(hostStatuses.at(-1)?.detail, 'Connected · Auto Relay');

  const hostToGuest1 = makeLargeGift('h2g-1', 'from-host-1.bin', 40000);
  const guestToHost1 = makeLargeGift('g2h-1', 'from-guest-1.bin', 42000);
  const hostToGuest2 = makeLargeGift('h2g-2', 'from-host-2.bin', 38000);

  const [r1, r2] = await Promise.all([
    host.sendGift(hostToGuest1),
    guest.sendGift(guestToHost1),
  ]);
  const r3 = await host.sendGift(hostToGuest2);

  assert.equal(r1, true);
  assert.equal(r2, true);
  assert.equal(r3, true);
  assert.deepEqual(
    guestReceived.map((g) => g.id),
    ['h2g-1', 'h2g-2'],
  );
  assert.deepEqual(
    hostReceived.map((g) => g.id),
    ['g2h-1'],
  );

  host.destroy();
  guest.destroy();
});

test('P2PService stays online on Auto Relay when WebRTC drops or PeerJS hits unavailable-id', async () => {
  const hub = new RelayHub();
  const registry = new Map<string, FakePeer>();
  const guestReceived: string[] = [];
  const hostStatuses: Array<{ status: ConnectionStatus; detail?: string }> = [];
  let hostPeer: FakePeer | undefined;

  const host = new P2PService(
    {
      onStatusChange: (status, detail) => hostStatuses.push({ status, detail }),
      onGiftReceived: () => {},
      onGiftAck: () => {},
    },
    {
      createPeer: (id) => {
        const peer = new FakePeer(id, registry);
        hostPeer = peer;
        queueMicrotask(() => peer.emit('open', id));
        return peer;
      },
      createBroadcastChannel: () => null,
      createWebSocket: () => createPairedHubSocket(hub),
      relayUrl: 'ws://test.local/ws',
      reconnectIntervalMs: 50000,
      heartbeatIntervalMs: 50000,
    },
  );

  const guest = new P2PService(
    {
      onStatusChange: () => {},
      onGiftReceived: (g) => {
        guestReceived.push(g.id);
      },
      onGiftAck: () => {},
    },
    {
      createPeer: (id) => {
        const p = new FakePeer(id, registry);
        queueMicrotask(() => p.emit('open', id));
        return p;
      },
      createBroadcastChannel: () => null,
      createWebSocket: () => createPairedHubSocket(hub),
      relayUrl: 'ws://test.local/ws',
      reconnectIntervalMs: 50000,
      heartbeatIntervalMs: 50000,
    },
  );

  guest.connect(createPairingConfig('XMAS-FAIL', 'guest'));
  host.connect(createPairingConfig('XMAS-FAIL', 'host'));
  await new Promise((r) => setTimeout(r, 50));

  assert.equal(hostStatuses.at(-1)?.detail, 'Connected · Direct P2P');

  // Drop WebRTC and trigger PeerJS error; Auto Relay keeps connection online seamlessly
  (host as unknown as { conn: ConnectionLike | null }).conn?.close();
  (hostPeer as FakePeer | undefined)?.emit('error', { type: 'peer-unavailable' });
  await new Promise((r) => setTimeout(r, 20));

  assert.equal(host.isConnected(), true);
  assert.equal(hostStatuses.at(-1)?.status, 'online');
  assert.equal(hostStatuses.at(-1)?.detail, 'Connected · Auto Relay');

  assert.equal(await host.sendGift(makeLargeGift('relay-fallback', 'safe.bin', 28000)), true);
  assert.deepEqual(guestReceived, ['relay-fallback']);

  host.destroy();
  guest.destroy();
});
