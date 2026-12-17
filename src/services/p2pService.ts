import Peer from 'peerjs';
import type {
  ConnectionStatus,
  P2PWireMessage,
  PairingConfig,
  SharedGift,
  TurnServerSettings,
} from '../types/voxelTree';

const CHUNK_SIZE = 16384; // 16 KB safe WebRTC DataChannel chunk size
const CHUNK_WINDOW_SIZE = 6;
const MAX_TOTAL_CHUNKS = 1600;
const CHUNK_ACK_TIMEOUT_MS = 12000;
const CHUNK_WINDOW_MAX_MS = 45000;
const GIFT_ACK_TIMEOUT_MS = 12000;
const MAX_COMPLETED_GIFTS = 500;
const MAX_ASSEMBLIES = 32;
const ASSEMBLY_TTL_MS = 10 * 60 * 1000;
const HIGH_WATERMARK_BYTES = 128 * 1024;
const LOW_WATERMARK_BYTES = 64 * 1024;
const BUFFER_DRAIN_TIMEOUT_MS = 15000;

const ICE_SERVERS: RTCIceServer[] = [
  { urls: 'stun:stun.l.google.com:19302' },
  { urls: 'stun:stun1.l.google.com:19302' },
  { urls: 'stun:stun2.l.google.com:19302' },
  { urls: 'stun:stun3.l.google.com:19302' },
  { urls: 'stun:stun.cloudflare.com:3478' },
];

export type TransportKind = 'broadcast' | 'webrtc' | 'relay';

export interface P2PHandlers {
  onStatusChange: (status: ConnectionStatus, detail?: string) => void;
  onGiftReceived: (gift: Omit<SharedGift, 'slotIndex'>) => void | Promise<void>;
  onGiftAck: (giftId: string) => void;
  onGiftProgress?: (giftId: string, progress: number) => void;
}

export interface DataChannelLike {
  readyState?: string;
  bufferedAmount?: number;
  bufferedAmountLowThreshold?: number;
  addEventListener?: (type: string, listener: () => void) => void;
  removeEventListener?: (type: string, listener: () => void) => void;
}

export interface ConnectionLike {
  peer: string;
  open: boolean;
  peerConnection?: RTCPeerConnection | null;
  dataChannel?: DataChannelLike | null;
  send: (data: unknown) => void;
  close: () => void;
  on: (event: string, cb: (...args: any[]) => void) => void;
}

export interface PeerLike {
  destroyed: boolean;
  disconnected: boolean;
  connect: (id: string, options?: Record<string, unknown>) => ConnectionLike;
  reconnect: () => void;
  destroy: () => void;
  on: (event: string, cb: (...args: any[]) => void) => void;
}

export interface BroadcastChannelLike {
  onmessage: ((ev: MessageEvent<{ from: string; msg: P2PWireMessage }>) => void) | null;
  postMessage: (data: { from: string; msg: P2PWireMessage }) => void;
  close: () => void;
}

export interface WebSocketLike {
  readyState: number;
  bufferedAmount?: number;
  send: (data: string) => void;
  close: (code?: number, reason?: string) => void;
  onopen: ((ev: unknown) => void) | null;
  onmessage: ((ev: { data: string }) => void) | null;
  onclose: ((ev: unknown) => void) | null;
  onerror: ((ev: unknown) => void) | null;
}

export interface P2PServiceOptions {
  createPeer?: (id: string, options: Record<string, unknown>) => PeerLike;
  createBroadcastChannel?: (name: string) => BroadcastChannelLike | null;
  createWebSocket?: (url: string) => WebSocketLike | null;
  relayUrl?: string | null;
  reconnectIntervalMs?: number;
  heartbeatIntervalMs?: number;
  heartbeatTimeoutMs?: number;
  dialTimeoutMs?: number;
  chunkAckTimeoutMs?: number;
  giftAckTimeoutMs?: number;
}

export function getDefaultRelayUrl(): string | null {
  const envRelay =
    typeof import.meta !== 'undefined'
      ? ((import.meta as { env?: Record<string, string | undefined> }).env?.VITE_RELAY_URL?.trim() || '')
      : '';
  if (envRelay) {
    const normalized = envRelay.replace(/^http(s?):/i, 'ws$1:').replace(/\/+$/, '');
    return normalized.endsWith('/ws') ? normalized : `${normalized}/ws`;
  }
  if (typeof window === 'undefined') return null;
  const { protocol, host } = window.location;
  if (protocol === 'http:' || protocol === 'https:') {
    const wsProtocol = protocol === 'https:' ? 'wss:' : 'ws:';
    return `${wsProtocol}//${host}/ws`;
  }
  return null;
}

interface IncomingAssembly {
  meta: Extract<P2PWireMessage, { type: 'gift-meta' }>;
  chunks: Array<string | undefined>;
  receivedCount: number;
  updatedAt: number;
}

export class P2PService {
  private peer: PeerLike | null = null;
  private conn: ConnectionLike | null = null;
  private pendingConn: ConnectionLike | null = null;
  private connCleanup = new Map<ConnectionLike, () => void>();
  private bc: BroadcastChannelLike | null = null;
  private bcPeerOnline: boolean = false;
  private lastBcActivityAt: number = 0;
  private relayWs: WebSocketLike | null = null;
  private relayPeerOnline: boolean = false;
  private lastRelayActivityAt: number = 0;
  private lastRelayConnectAt: number = 0;
  private lastWebRtcActivityAt: number = 0;
  private dialStartedAt: number = 0;
  private lastPeerSetupAt: number = 0;
  private lastPeerReconnectAt: number = 0;
  private unavailableIdRetries: number = 0;
  private unavailableRetryTimer: ReturnType<typeof setTimeout> | null = null;
  private peerReconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private reconnectTimer: ReturnType<typeof setInterval> | null = null;
  private heartbeatTimer: ReturnType<typeof setInterval> | null = null;
  private onlineListenerCleanup: (() => void) | null = null;

  private config: PairingConfig | null = null;
  private turnServerSettings: TurnServerSettings | null = null;
  private handlers: P2PHandlers;
  private options: {
    createPeer: (id: string, options: Record<string, unknown>) => PeerLike;
    createBroadcastChannel: (name: string) => BroadcastChannelLike | null;
    createWebSocket: (url: string) => WebSocketLike | null;
    relayUrl: string | null;
    reconnectIntervalMs: number;
    heartbeatIntervalMs: number;
    heartbeatTimeoutMs: number;
    dialTimeoutMs: number;
    chunkAckTimeoutMs: number;
    giftAckTimeoutMs: number;
  };

  private incomingAssemblies = new Map<string, IncomingAssembly>();
  private pendingChunkAcks = new Map<string, Set<number>>();
  private completedGiftAcks = new Set<string>();
  private completedIncoming = new Map<string, number>();
  private processingIncoming = new Map<string, Promise<void>>();
  private cancelledGiftIds = new Set<string>();
  private destroyed = false;

  constructor(handlers: P2PHandlers, options: P2PServiceOptions = {}) {
    this.handlers = handlers;
    const resolvedRelayUrl =
      options.relayUrl !== undefined ? options.relayUrl : getDefaultRelayUrl();
    this.options = {
      createPeer:
        options.createPeer ??
        ((id, opts) => new Peer(id, opts as ConstructorParameters<typeof Peer>[1]) as unknown as PeerLike),
      createBroadcastChannel:
        options.createBroadcastChannel ??
        ((name) => (typeof BroadcastChannel !== 'undefined' ? new BroadcastChannel(name) : null)),
      createWebSocket:
        options.createWebSocket ??
        ((url) =>
          typeof WebSocket !== 'undefined' ? (new WebSocket(url) as unknown as WebSocketLike) : null),
      relayUrl: resolvedRelayUrl,
      reconnectIntervalMs: options.reconnectIntervalMs ?? 4500,
      heartbeatIntervalMs: options.heartbeatIntervalMs ?? 5000,
      heartbeatTimeoutMs: options.heartbeatTimeoutMs ?? 16000,
      dialTimeoutMs: options.dialTimeoutMs ?? 15000,
      chunkAckTimeoutMs: options.chunkAckTimeoutMs ?? CHUNK_ACK_TIMEOUT_MS,
      giftAckTimeoutMs: options.giftAckTimeoutMs ?? GIFT_ACK_TIMEOUT_MS,
    };
  }

  public updateHandlers(handlers: P2PHandlers) {
    this.handlers = handlers;
  }

  public setTurnServerSettings(settings: TurnServerSettings | null) {
    this.turnServerSettings = settings;
    if (this.config) this.connect(this.config);
  }

  public connect(config: PairingConfig | null) {
    this.disconnect();
    this.config = config;
    this.unavailableIdRetries = 0;
    if (!config) {
      this.handlers.onStatusChange('unpaired');
      return;
    }

    this.handlers.onStatusChange('connecting', `Linking ${config.roomCode}...`);
    this.setupBroadcastBridge(config);
    this.setupRelaySocket(config);
    this.setupPeer(config);
    this.startReconnectLoop();
    this.startHeartbeatLoop();

    if (typeof window !== 'undefined') {
      const onOnline = () => this.reconnectNow();
      window.addEventListener('online', onOnline);
      this.onlineListenerCleanup = () => window.removeEventListener('online', onOnline);
    }
  }

  public reconnectNow() {
    if (this.destroyed || !this.config) return;
    this.unavailableIdRetries = 0;
    if (this.options.relayUrl && (!this.relayWs || this.relayWs.readyState > 1)) {
      this.setupRelaySocket(this.config);
    }
    if (!this.peer || this.peer.destroyed) {
      this.setupPeer(this.config);
      return;
    }
    if (this.peer.disconnected) {
      this.lastPeerReconnectAt = Date.now();
      try {
        this.peer.reconnect();
      } catch {
        this.setupPeer(this.config);
      }
      return;
    }
    if (this.config.role === 'host') {
      this.dialRemote(true);
    }
  }

  private isRelayUsable(): boolean {
    return Boolean(this.relayPeerOnline && this.relayWs && this.relayWs.readyState === 1);
  }

  private emitConnectedStatus() {
    if (this.destroyed || !this.config) return;
    if (this.isWebRtcUsable(this.conn)) {
      this.handlers.onStatusChange('online', 'Connected · Direct P2P');
    } else if (this.isRelayUsable()) {
      this.handlers.onStatusChange('online', 'Connected · Auto Relay');
    } else if (this.bcPeerOnline) {
      this.handlers.onStatusChange('online', 'Connected · Local P2P');
    }
  }

  private pickTransport(): TransportKind | null {
    if (this.bcPeerOnline && this.bc) return 'broadcast';
    if (this.isWebRtcUsable(this.conn)) return 'webrtc';
    if (this.isRelayUsable()) return 'relay';
    return null;
  }

  private isTransportUsable(via: TransportKind): boolean {
    if (via === 'broadcast') return Boolean(this.bcPeerOnline && this.bc);
    if (via === 'webrtc') return this.isWebRtcUsable(this.conn);
    return this.isRelayUsable();
  }

  private teardownRelay(sendBye: boolean) {
    if (this.relayWs) {
      if (sendBye && this.relayWs.readyState === 1) {
        try {
          this.relayWs.send(JSON.stringify({ type: 'relay-forward', msg: { type: 'bye' } }));
        } catch {}
      }
      const ws = this.relayWs;
      this.relayWs = null;
      ws.onopen = null;
      ws.onmessage = null;
      ws.onclose = null;
      ws.onerror = null;
      try {
        ws.close();
      } catch {}
    }
    this.relayPeerOnline = false;
  }

  private setupRelaySocket(config: PairingConfig) {
    if (!this.options.relayUrl || this.destroyed) return;
    if (this.relayWs && (this.relayWs.readyState === 0 || this.relayWs.readyState === 1)) {
      return;
    }
    this.teardownRelay(false);
    this.lastRelayConnectAt = Date.now();

    try {
      const ws = this.options.createWebSocket(this.options.relayUrl);
      if (!ws) return;
      this.relayWs = ws;

      ws.onopen = () => {
        if (this.destroyed || this.relayWs !== ws || this.config !== config) return;
        this.lastRelayActivityAt = Date.now();
        try {
          ws.send(
            JSON.stringify({
              type: 'relay-join',
              roomCode: config.roomCode,
              role: config.role,
              selfId: config.selfId,
              remoteId: config.remoteId,
            }),
          );
        } catch {}
      };

      ws.onmessage = (ev: { data: string }) => {
        if (this.destroyed || this.relayWs !== ws || this.config !== config) return;
        if (typeof ev.data !== 'string') return;
        let payload: any;
        try {
          payload = JSON.parse(ev.data);
        } catch {
          return;
        }
        if (!payload || typeof payload !== 'object') return;
        this.lastRelayActivityAt = Date.now();

        if (payload.type === 'relay-joined') {
          if (payload.partnerOnline) {
            this.relayPeerOnline = true;
            this.emitConnectedStatus();
            this.sendWire({ type: 'hello', roomCode: config.roomCode, timestamp: Date.now() }, 'relay');
          } else {
            this.relayPeerOnline = false;
            if (!this.isConnected()) {
              this.handlers.onStatusChange('friend-offline', 'Waiting for friend');
            }
          }
          return;
        }

        if (payload.type === 'relay-partner-status') {
          if (payload.online) {
            this.relayPeerOnline = true;
            this.emitConnectedStatus();
            this.sendWire({ type: 'hello', roomCode: config.roomCode, timestamp: Date.now() }, 'relay');
          } else {
            this.relayPeerOnline = false;
            if (this.isConnected()) {
              this.emitConnectedStatus();
            } else {
              this.handlers.onStatusChange('friend-offline', 'Friend disconnected');
            }
          }
          return;
        }

        if (payload.type === 'relay-pong') {
          return;
        }

        if (payload.type === 'relay-message' && payload.from === config.remoteId && payload.msg) {
          this.relayPeerOnline = true;
          void this.handleWireMessage(payload.msg as P2PWireMessage, 'relay');
        }
      };

      const handleRelayClosed = () => {
        if (this.relayWs !== ws) return;
        this.relayWs = null;
        this.relayPeerOnline = false;
        if (!this.destroyed && this.config === config) {
          if (this.isConnected()) {
            this.emitConnectedStatus();
          } else {
            this.handlers.onStatusChange('friend-offline', 'Reconnecting...');
          }
        }
      };

      ws.onclose = handleRelayClosed;
      ws.onerror = handleRelayClosed;
    } catch {
      this.relayWs = null;
      this.relayPeerOnline = false;
    }
  }

  private setupBroadcastBridge(config: PairingConfig) {
    try {
      const channelName = `vxtree-local-${config.roomCode}`;
      const bc = this.options.createBroadcastChannel(channelName);
      if (!bc) return;
      this.bc = bc;
      this.bc.onmessage = (ev: MessageEvent<{ from: string; msg: P2PWireMessage }>) => {
        if (this.destroyed || !ev.data || ev.data.from !== config.remoteId) return;
        this.lastBcActivityAt = Date.now();
        if (ev.data.msg.type === 'bye') {
          this.bcPeerOnline = false;
          if (this.isConnected()) {
            this.emitConnectedStatus();
          } else {
            this.handlers.onStatusChange('friend-offline', 'Friend disconnected');
          }
          return;
        }
        if (!this.bcPeerOnline) {
          this.bcPeerOnline = true;
          this.emitConnectedStatus();
          this.postBroadcast({ type: 'hello', roomCode: config.roomCode, timestamp: Date.now() });
        }
        void this.handleWireMessage(ev.data.msg, 'broadcast');
      };
      this.postBroadcast({ type: 'hello', roomCode: config.roomCode, timestamp: Date.now() });
    } catch {
      this.bc = null;
    }
  }

  private postBroadcast(msg: P2PWireMessage): boolean {
    if (!this.bc || !this.config) return false;
    try {
      this.bc.postMessage({ from: this.config.selfId, msg });
      return true;
    } catch {
      return false;
    }
  }

  private clearUnavailableRetryTimer() {
    if (this.unavailableRetryTimer !== null) {
      globalThis.clearTimeout(this.unavailableRetryTimer);
      this.unavailableRetryTimer = null;
    }
  }

  private clearPeerReconnectTimer() {
    if (this.peerReconnectTimer !== null) {
      globalThis.clearTimeout(this.peerReconnectTimer);
      this.peerReconnectTimer = null;
    }
  }

  private teardownPeer() {
    this.clearUnavailableRetryTimer();
    this.clearPeerReconnectTimer();
    if (this.pendingConn) {
      this.cleanupConnection(this.pendingConn);
      try {
        this.pendingConn.close();
      } catch {}
      this.pendingConn = null;
    }
    if (this.conn) {
      this.cleanupConnection(this.conn);
      try {
        this.conn.close();
      } catch {}
      this.conn = null;
    }
    if (this.peer) {
      try {
        this.peer.destroy();
      } catch {}
      this.peer = null;
    }
  }

  private setupPeer(config: PairingConfig) {
    this.clearUnavailableRetryTimer();
    this.clearPeerReconnectTimer();
    if (this.peer) {
      try {
        this.peer.destroy();
      } catch {}
      this.peer = null;
    }
    this.lastPeerSetupAt = Date.now();

    try {
      const peer = this.options.createPeer(config.selfId, {
        host: '0.peerjs.com',
        port: 443,
        path: '/',
        secure: true,
        config: {
          iceServers: [
            ...ICE_SERVERS,
            ...(this.turnServerSettings
              ? [
                  {
                    urls: this.turnServerSettings.urls,
                    username: this.turnServerSettings.username,
                    credential: this.turnServerSettings.credential,
                  },
                ]
              : []),
          ],
          iceCandidatePoolSize: 4,
        },
      });
      this.peer = peer;

      peer.on('open', () => {
        if (this.destroyed || this.peer !== peer) return;
        this.unavailableIdRetries = 0;
        if (!this.isConnected()) {
          this.handlers.onStatusChange('friend-offline', 'Waiting for friend');
        }
        this.dialRemote();
      });

      peer.on('connection', (incomingConn: ConnectionLike) => {
        if (this.destroyed || this.peer !== peer) return;
        // Only accept the exact peer ID derived from this pairing code and role.
        if (incomingConn.peer !== config.remoteId) {
          try {
            incomingConn.close();
          } catch {}
          return;
        }
        this.attachIncomingConnection(incomingConn);
      });

      peer.on('error', (err: unknown) => {
        if (this.destroyed || this.peer !== peer) return;
        const type = (err as { type?: string })?.type || '';
        if (type === 'peer-unavailable') {
          if (this.conn && !this.conn.open) {
            this.cleanupConnection(this.conn);
            try {
              this.conn.close();
            } catch {}
            this.conn = null;
          }
          if (!this.isConnected()) {
            this.handlers.onStatusChange('friend-offline', 'Friend is offline');
          }
          return;
        }
        if (type === 'unavailable-id') {
          // A fast restart/reconnect can race the old signaling socket cleanup on 0.peerjs.com.
          if (this.unavailableIdRetries < 3) {
            const delayMs = 2500 * (this.unavailableIdRetries + 1);
            this.unavailableIdRetries += 1;
            if (!this.isConnected()) {
              this.handlers.onStatusChange('connecting', 'Reclaiming room slot...');
            }
            this.unavailableRetryTimer = globalThis.setTimeout(() => {
              this.unavailableRetryTimer = null;
              if (!this.destroyed && this.config === config) {
                this.setupPeer(config);
              }
            }, delayMs);
            return;
          }
          if (!this.isConnected()) {
            this.handlers.onStatusChange('error', 'Room slot already active elsewhere');
          }
          return;
        }
        if (!this.isConnected()) {
          this.handlers.onStatusChange('friend-offline', 'Reconnecting...');
        }
      });

      peer.on('disconnected', () => {
        if (this.destroyed || this.peer !== peer) return;
        this.clearPeerReconnectTimer();
        this.peerReconnectTimer = globalThis.setTimeout(() => {
          this.peerReconnectTimer = null;
          if (!this.destroyed && this.peer === peer && !peer.destroyed && peer.disconnected) {
            this.lastPeerReconnectAt = Date.now();
            try {
              peer.reconnect();
            } catch {
              if (this.config === config) this.setupPeer(config);
            }
          }
        }, 2500);
      });
    } catch {
      if (!this.isConnected()) {
        this.handlers.onStatusChange('friend-offline', 'Offline mode (queued)');
      }
    }
  }

  private dialRemote(force: boolean = false) {
    // Host initiates; guest only accepts. Avoid simultaneous duplicate channels.
    if (!this.config || this.config.role !== 'host') return;
    if (!this.peer || this.peer.destroyed || this.peer.disconnected) return;
    if (this.isWebRtcUsable(this.conn)) return;

    // Do not tear down an in-flight WebRTC handshake prematurely unless forced or timed out.
    if (this.conn && !this.conn.open && !force) {
      const state = this.conn.peerConnection?.connectionState;
      const elapsed = Date.now() - this.dialStartedAt;
      if (state !== 'failed' && state !== 'closed' && elapsed < this.options.dialTimeoutMs) {
        return;
      }
    }

    if (this.conn) {
      const stale = this.conn;
      this.conn = null;
      this.cleanupConnection(stale);
      try {
        stale.close();
      } catch {}
    }

    try {
      this.dialStartedAt = Date.now();
      const outgoing = this.peer.connect(this.config.remoteId, {
        reliable: true,
        serialization: 'json',
      });
      this.attachOutgoingConnection(outgoing);
    } catch {
      // Wait for next retry tick
    }
  }

  private isWebRtcUsable(connection: ConnectionLike | null): boolean {
    if (!connection?.open) return false;
    const dcState = connection.dataChannel?.readyState;
    if (dcState === 'closing' || dcState === 'closed') return false;
    const state = connection.peerConnection?.connectionState;
    return state !== 'disconnected' && state !== 'failed' && state !== 'closed';
  }

  private cleanupConnection(connection: ConnectionLike) {
    const cleanup = this.connCleanup.get(connection);
    if (cleanup) {
      cleanup();
      this.connCleanup.delete(connection);
    }
  }

  private attachOutgoingConnection(connection: ConnectionLike) {
    this.conn = connection;
    this.wireConnectionLifecycle(connection, false);
  }

  private attachIncomingConnection(connection: ConnectionLike) {
    // If no usable connection is active, take this one immediately.
    if (!this.isWebRtcUsable(this.conn)) {
      if (this.conn && this.conn !== connection) {
        const old = this.conn;
        this.conn = null;
        this.cleanupConnection(old);
        try {
          old.close();
        } catch {}
      }
      this.conn = connection;
      this.wireConnectionLifecycle(connection, false);
      return;
    }

    // Host may have reconnected while Guest's old NAT channel still looks "open".
    // Stage the incoming connection until it opens, then promote it and close the stale one.
    if (this.pendingConn && this.pendingConn !== connection) {
      const prevPending = this.pendingConn;
      this.pendingConn = null;
      this.cleanupConnection(prevPending);
      try {
        prevPending.close();
      } catch {}
    }
    this.pendingConn = connection;
    this.wireConnectionLifecycle(connection, true);
  }

  private wireConnectionLifecycle(connection: ConnectionLike, isPendingReplacement: boolean) {
    let peerConnection: RTCPeerConnection | null = null;
    let dataChannel: DataChannelLike | null = null;
    let disconnectTimer: ReturnType<typeof setTimeout> | null = null;

    const clearDisconnectTimer = () => {
      if (disconnectTimer !== null) {
        globalThis.clearTimeout(disconnectTimer);
        disconnectTimer = null;
      }
    };

    const handleIceStateChange = () => {
      if (!peerConnection) return;
      const state = peerConnection.connectionState;
      if (state === 'connected') {
        clearDisconnectTimer();
        return;
      }
      if (state === 'failed' || state === 'closed') {
        clearDisconnectTimer();
        handleConnectionDrop(connection);
        return;
      }
      if (state === 'disconnected' && disconnectTimer === null) {
        // Brief Wi-Fi/mobile handoffs often recover by themselves; wait 10s then recycle.
        disconnectTimer = globalThis.setTimeout(() => {
          disconnectTimer = null;
          if (this.conn === connection && peerConnection?.connectionState === 'disconnected') {
            handleConnectionDrop(connection);
          }
        }, 10000);
      }
    };

    const handleDataChannelClosed = () => {
      handleConnectionDrop(connection);
    };

    const stopWatchers = () => {
      clearDisconnectTimer();
      peerConnection?.removeEventListener('connectionstatechange', handleIceStateChange);
      peerConnection = null;
      dataChannel?.removeEventListener?.('close', handleDataChannelClosed);
      dataChannel?.removeEventListener?.('error', handleDataChannelClosed);
      dataChannel = null;
    };

    this.connCleanup.set(connection, stopWatchers);

    const handleConnectionDrop = (dropped: ConnectionLike) => {
      stopWatchers();
      this.connCleanup.delete(dropped);
      try {
        dropped.close();
      } catch {}

      if (this.pendingConn === dropped) {
        this.pendingConn = null;
        return;
      }
      if (this.conn === dropped) {
        this.conn = null;
        if (!this.destroyed && this.config) {
          if (this.isConnected()) {
            this.emitConnectedStatus();
          } else {
            this.handlers.onStatusChange('friend-offline', 'Connection interrupted. Reconnecting...');
          }
        }
      }
    };

    const onOpen = () => {
      if (this.destroyed || !this.config) return;

      // If this was a replacement incoming connection from the paired peer, promote it now
      // and quietly close the older channel without triggering a friend-offline flicker.
      if (this.pendingConn === connection || (isPendingReplacement && this.conn !== connection)) {
        this.pendingConn = null;
        const superseded = this.conn;
        this.conn = connection;
        if (superseded && superseded !== connection) {
          this.cleanupConnection(superseded);
          try {
            superseded.close();
          } catch {}
        }
      } else if (this.conn !== connection) {
        return;
      }

      this.lastWebRtcActivityAt = Date.now();
      peerConnection = connection.peerConnection || null;
      peerConnection?.addEventListener('connectionstatechange', handleIceStateChange);
      dataChannel = connection.dataChannel || null;
      dataChannel?.addEventListener?.('close', handleDataChannelClosed);
      dataChannel?.addEventListener?.('error', handleDataChannelClosed);
      handleIceStateChange();

      this.emitConnectedStatus();
      try {
        connection.send({
          type: 'hello',
          roomCode: this.config.roomCode,
          timestamp: Date.now(),
        } satisfies P2PWireMessage);
      } catch {}
    };

    connection.on('open', onOpen);

    connection.on('data', (raw: unknown) => {
      if (this.destroyed || !raw || typeof raw !== 'object') return;
      if (this.conn !== connection && this.pendingConn !== connection) return;
      if (this.pendingConn === connection) {
        // Data arrived before open event callback ordering; promote cleanly.
        onOpen();
      }
      this.lastWebRtcActivityAt = Date.now();
      void this.handleWireMessage(raw as P2PWireMessage, 'webrtc');
    });

    connection.on('close', () => handleConnectionDrop(connection));
    connection.on('error', () => handleConnectionDrop(connection));

    // Handle peers/mocks where connection is already open when attached
    if (connection.open) {
      onOpen();
    }
  }

  private startReconnectLoop() {
    if (this.reconnectTimer !== null) {
      globalThis.clearInterval(this.reconnectTimer);
    }
    this.reconnectTimer = globalThis.setInterval(() => {
      if (this.destroyed || !this.config) return;
      const now = Date.now();

      if (this.options.relayUrl && (!this.relayWs || this.relayWs.readyState > 1)) {
        if (now - this.lastRelayConnectAt >= 3000) {
          this.setupRelaySocket(this.config);
        }
      }

      if (!this.peer || this.peer.destroyed) {
        if (now - this.lastPeerSetupAt >= 5000 && this.unavailableRetryTimer === null) {
          this.setupPeer(this.config);
        }
        return;
      }

      if (this.peer.disconnected) {
        if (now - this.lastPeerReconnectAt >= 4000) {
          this.lastPeerReconnectAt = now;
          try {
            this.peer.reconnect();
          } catch {
            this.setupPeer(this.config);
          }
        }
        return;
      }

      if (!this.isWebRtcUsable(this.conn)) {
        this.dialRemote();
      }
    }, this.options.reconnectIntervalMs);
  }

  private startHeartbeatLoop() {
    if (this.heartbeatTimer !== null) {
      globalThis.clearInterval(this.heartbeatTimer);
    }
    this.heartbeatTimer = globalThis.setInterval(() => {
      if (this.destroyed || !this.config) return;
      const now = Date.now();

      if (this.isWebRtcUsable(this.conn)) {
        const idleMs = now - this.lastWebRtcActivityAt;
        if (idleMs > this.options.heartbeatTimeoutMs) {
          // Half-open dead WebRTC channel: close and allow immediate redial.
          const dead = this.conn!;
          this.conn = null;
          this.cleanupConnection(dead);
          try {
            dead.close();
          } catch {}
          if (this.isConnected()) {
            this.emitConnectedStatus();
          } else {
            this.handlers.onStatusChange('friend-offline', 'Connection lost. Reconnecting...');
          }
          this.dialRemote(true);
        } else if (idleMs >= this.options.heartbeatIntervalMs - 500) {
          this.sendWire({ type: 'ping', timestamp: now }, 'webrtc');
        }
      }

      if (this.relayWs && this.relayWs.readyState === 1) {
        const relayIdleMs = now - this.lastRelayActivityAt;
        if (relayIdleMs > this.options.heartbeatTimeoutMs) {
          this.teardownRelay(false);
          if (this.isConnected()) {
            this.emitConnectedStatus();
          } else {
            this.handlers.onStatusChange('friend-offline', 'Reconnecting...');
          }
          this.setupRelaySocket(this.config);
        } else {
          try {
            this.relayWs.send(JSON.stringify({ type: 'relay-ping', timestamp: now }));
          } catch {}
          if (this.relayPeerOnline && relayIdleMs >= this.options.heartbeatIntervalMs - 500) {
            this.sendWire({ type: 'ping', timestamp: now }, 'relay');
          }
        }
      }

      if (this.bcPeerOnline) {
        if (now - this.lastBcActivityAt > this.options.heartbeatTimeoutMs) {
          this.bcPeerOnline = false;
          if (this.isConnected()) {
            this.emitConnectedStatus();
          } else {
            this.handlers.onStatusChange('friend-offline', 'Waiting for friend');
          }
        } else {
          this.postBroadcast({ type: 'ping', timestamp: now });
        }
      }
    }, this.options.heartbeatIntervalMs);
  }

  private sendWire(msg: P2PWireMessage, prefer?: TransportKind): boolean {
    if (prefer === 'webrtc') {
      if (this.isWebRtcUsable(this.conn) && this.conn) {
        try {
          this.conn.send(msg);
          return true;
        } catch {
          return false;
        }
      }
      return false;
    }
    if (prefer === 'broadcast') {
      return this.bcPeerOnline ? this.postBroadcast(msg) : false;
    }
    if (prefer === 'relay') {
      if (this.isRelayUsable() && this.relayWs) {
        try {
          this.relayWs.send(JSON.stringify({ type: 'relay-forward', msg }));
          return true;
        } catch {
          return false;
        }
      }
      return false;
    }

    const chosen = this.pickTransport();
    return chosen ? this.sendWire(msg, chosen) : false;
  }

  private async waitForBufferDrain(giftId: string, via: TransportKind): Promise<boolean> {
    const getBuffered = () => {
      if (via === 'webrtc') {
        const dc = this.conn?.dataChannel;
        if (!dc || dc.readyState === 'closing' || dc.readyState === 'closed') return -1;
        return typeof dc.bufferedAmount === 'number' ? dc.bufferedAmount : 0;
      }
      if (via === 'relay') {
        if (!this.relayWs || this.relayWs.readyState !== 1) return -1;
        return typeof this.relayWs.bufferedAmount === 'number' ? this.relayWs.bufferedAmount : 0;
      }
      return 0;
    };

    const initial = getBuffered();
    if (initial < 0) return false;
    if (initial <= HIGH_WATERMARK_BYTES) return true;

    if (via === 'webrtc' && this.conn?.dataChannel) {
      try {
        this.conn.dataChannel.bufferedAmountLowThreshold = LOW_WATERMARK_BYTES;
      } catch {}
    }

    const deadline = Date.now() + BUFFER_DRAIN_TIMEOUT_MS;
    while (Date.now() < deadline) {
      if (this.destroyed || this.cancelledGiftIds.has(giftId) || !this.isTransportUsable(via)) {
        return false;
      }
      const buffered = getBuffered();
      if (buffered < 0) return false;
      if (buffered <= LOW_WATERMARK_BYTES) return true;
      await new Promise((resolve) => globalThis.setTimeout(resolve, 25));
    }
    const finalBuffered = getBuffered();
    return finalBuffered >= 0 && finalBuffered <= HIGH_WATERMARK_BYTES;
  }

  private pruneAssemblies(now: number) {
    for (const [id, entry] of this.incomingAssemblies.entries()) {
      if (now - entry.updatedAt > ASSEMBLY_TTL_MS) {
        this.incomingAssemblies.delete(id);
      }
    }
    while (this.incomingAssemblies.size > MAX_ASSEMBLIES) {
      const oldestKey = this.incomingAssemblies.keys().next().value;
      if (oldestKey === undefined) break;
      this.incomingAssemblies.delete(oldestKey);
    }
  }

  private async handleWireMessage(msg: P2PWireMessage, via: TransportKind): Promise<void> {
    if (msg.type === 'ping') {
      this.sendWire({ type: 'pong', timestamp: msg.timestamp }, via);
      return;
    }
    if (msg.type === 'pong') {
      return;
    }
    if (msg.type === 'bye') {
      if (via === 'broadcast') {
        this.bcPeerOnline = false;
      } else if (via === 'relay') {
        this.relayPeerOnline = false;
      }
      if (this.isConnected()) {
        this.emitConnectedStatus();
      } else {
        this.handlers.onStatusChange('friend-offline', 'Friend disconnected');
      }
      return;
    }
    if (msg.type === 'hello') {
      this.emitConnectedStatus();
      return;
    }
    if (msg.type === 'gift-ack') {
      if (this.pendingChunkAcks.has(msg.giftId)) {
        this.completedGiftAcks.add(msg.giftId);
        this.handlers.onGiftProgress?.(msg.giftId, 1);
        this.handlers.onGiftAck(msg.giftId);
      }
      return;
    }
    if (msg.type === 'gift-chunk-ack') {
      this.pendingChunkAcks.get(msg.giftId)?.add(msg.index);
      return;
    }
    if (msg.type === 'gift-cancel') {
      this.incomingAssemblies.delete(msg.giftId);
      return;
    }
    if (msg.type === 'gift-meta') {
      if (!Number.isInteger(msg.totalChunks) || msg.totalChunks < 0 || msg.totalChunks > MAX_TOTAL_CHUNKS) {
        return;
      }
      if (this.completedIncoming.has(msg.giftId)) return;
      const now = Date.now();
      const existing = this.incomingAssemblies.get(msg.giftId);
      if (
        existing &&
        existing.meta.totalChunks === msg.totalChunks &&
        existing.meta.size === msg.size
      ) {
        existing.updatedAt = now;
        return;
      }
      this.pruneAssemblies(now);
      this.incomingAssemblies.set(msg.giftId, {
        meta: msg,
        chunks: new Array(msg.totalChunks),
        receivedCount: 0,
        updatedAt: now,
      });
      return;
    }
    if (msg.type === 'gift-chunk') {
      if (this.completedIncoming.has(msg.giftId)) {
        this.sendWire({ type: 'gift-chunk-ack', giftId: msg.giftId, index: msg.index }, via);
        return;
      }
      const assembly = this.incomingAssemblies.get(msg.giftId);
      if (
        !assembly ||
        !Number.isInteger(msg.index) ||
        msg.index < 0 ||
        msg.index >= assembly.meta.totalChunks ||
        typeof msg.data !== 'string' ||
        msg.data.length > CHUNK_SIZE
      ) {
        return;
      }
      if (assembly.chunks[msg.index] === undefined) assembly.receivedCount++;
      assembly.chunks[msg.index] = msg.data;
      assembly.updatedAt = Date.now();
      // ACK duplicates too, allowing safe resend when an ACK itself is lost.
      this.sendWire({ type: 'gift-chunk-ack', giftId: msg.giftId, index: msg.index }, via);
      return;
    }
    if (msg.type === 'gift-end') {
      if (this.completedIncoming.has(msg.giftId)) {
        this.sendWire({ type: 'gift-ack', giftId: msg.giftId }, via);
        return;
      }

      const currentProcessing = this.processingIncoming.get(msg.giftId);
      if (currentProcessing) {
        try {
          await currentProcessing;
          this.sendWire({ type: 'gift-ack', giftId: msg.giftId }, via);
        } catch {
          // No ACK: sender will retry after its timeout.
        }
        return;
      }

      const assembly = this.incomingAssemblies.get(msg.giftId);
      if (
        !assembly ||
        assembly.receivedCount !== assembly.meta.totalChunks ||
        assembly.chunks.some((chunk) => typeof chunk !== 'string')
      ) {
        return;
      }

      const { meta, chunks } = assembly;
      const gift: Omit<SharedGift, 'slotIndex'> = {
        id: meta.giftId,
        kind: meta.kind,
        name: meta.name,
        url: meta.url,
        mimeType: meta.mimeType,
        size: meta.size,
        dataBase64: chunks.join('') || undefined,
        createdAt: meta.createdAt,
        colorIndex: meta.colorIndex,
      };

      const persistAndPublish = Promise.resolve().then(() => this.handlers.onGiftReceived(gift));
      this.processingIncoming.set(msg.giftId, persistAndPublish);
      try {
        await persistAndPublish;
        this.completedIncoming.set(msg.giftId, Date.now());
        while (this.completedIncoming.size > MAX_COMPLETED_GIFTS) {
          const oldestId = this.completedIncoming.keys().next().value;
          if (oldestId === undefined) break;
          this.completedIncoming.delete(oldestId);
        }
        this.incomingAssemblies.delete(msg.giftId);
        this.sendWire({ type: 'gift-ack', giftId: meta.giftId }, via);
      } catch {
        // Keep assembled chunks so a retry can attempt persistence again.
      } finally {
        this.processingIncoming.delete(msg.giftId);
      }
    }
  }

  public isConnected(): boolean {
    return this.isWebRtcUsable(this.conn) || this.isRelayUsable() || this.bcPeerOnline;
  }

  private async waitForChunkAcks(
    giftId: string,
    indexes: number[],
    totalChunks: number,
    via: TransportKind,
  ): Promise<boolean> {
    const startTime = Date.now();
    let lastProgressAt = startTime;
    let prevCount = 0;

    while (true) {
      if (this.destroyed || this.cancelledGiftIds.has(giftId) || !this.isTransportUsable(via)) {
        return false;
      }
      const acked = this.pendingChunkAcks.get(giftId);
      let ackedInWindow = 0;
      if (acked) {
        for (const index of indexes) {
          if (acked.has(index)) ackedInWindow++;
        }
        if (totalChunks > 0) {
          this.handlers.onGiftProgress?.(giftId, Math.min(0.98, acked.size / totalChunks));
        }
      }
      if (ackedInWindow === indexes.length) return true;

      const now = Date.now();
      if (ackedInWindow > prevCount) {
        prevCount = ackedInWindow;
        lastProgressAt = now;
      }
      if (
        now - lastProgressAt >= this.options.chunkAckTimeoutMs ||
        now - startTime >= CHUNK_WINDOW_MAX_MS
      ) {
        return false;
      }
      await new Promise((resolve) => globalThis.setTimeout(resolve, 40));
    }
  }

  private async waitForGiftAck(
    giftId: string,
    timeoutMs: number,
    via: TransportKind,
  ): Promise<boolean> {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      if (this.completedGiftAcks.has(giftId)) return true;
      if (this.destroyed || this.cancelledGiftIds.has(giftId) || !this.isTransportUsable(via)) {
        return false;
      }
      await new Promise((resolve) => globalThis.setTimeout(resolve, 80));
    }
    return this.completedGiftAcks.has(giftId);
  }

  public async sendGift(gift: SharedGift): Promise<boolean> {
    const via = this.pickTransport();
    if (!via) return false;
    const payload = gift.dataBase64 || '';
    const totalChunks = payload ? Math.ceil(payload.length / CHUNK_SIZE) : 0;
    if (totalChunks > MAX_TOTAL_CHUNKS) return false;
    this.cancelledGiftIds.delete(gift.id);
    this.completedGiftAcks.delete(gift.id);
    this.pendingChunkAcks.set(gift.id, new Set<number>());
    this.handlers.onGiftProgress?.(gift.id, 0);

    try {
      if (
        !this.sendWire(
          {
            type: 'gift-meta',
            giftId: gift.id,
            kind: gift.kind,
            name: gift.name,
            url: gift.url,
            mimeType: gift.mimeType,
            size: gift.size,
            totalChunks,
            colorIndex: gift.colorIndex,
            createdAt: gift.createdAt,
          },
          via,
        )
      ) {
        return false;
      }

      for (let start = 0; start < totalChunks; start += CHUNK_WINDOW_SIZE) {
        const indexes = Array.from(
          { length: Math.min(CHUNK_WINDOW_SIZE, totalChunks - start) },
          (_, offset) => start + offset,
        );
        let acknowledged = false;
        for (let attempt = 0; attempt < 3 && !acknowledged; attempt++) {
          const acked = this.pendingChunkAcks.get(gift.id);
          for (const index of indexes) {
            if (acked?.has(index)) continue;
            if (
              this.destroyed ||
              this.cancelledGiftIds.has(gift.id) ||
              !this.isTransportUsable(via)
            ) {
              return false;
            }
            if (!(await this.waitForBufferDrain(gift.id, via))) return false;
            const data = payload.slice(index * CHUNK_SIZE, (index + 1) * CHUNK_SIZE);
            if (!this.sendWire({ type: 'gift-chunk', giftId: gift.id, index, data }, via)) {
              return false;
            }
          }
          acknowledged = await this.waitForChunkAcks(gift.id, indexes, totalChunks, via);
        }
        if (!acknowledged) return false;
      }

      for (let attempt = 0; attempt < 3; attempt++) {
        if (
          this.destroyed ||
          this.cancelledGiftIds.has(gift.id) ||
          !this.isTransportUsable(via)
        ) {
          return false;
        }
        if (!this.sendWire({ type: 'gift-end', giftId: gift.id }, via)) return false;
        if (await this.waitForGiftAck(gift.id, this.options.giftAckTimeoutMs, via)) return true;
      }
      return false;
    } finally {
      this.pendingChunkAcks.delete(gift.id);
      this.completedGiftAcks.delete(gift.id);
      this.cancelledGiftIds.delete(gift.id);
    }
  }

  public cancelGift(giftId: string) {
    if (this.pendingChunkAcks.has(giftId)) this.cancelledGiftIds.add(giftId);
    this.sendWire({ type: 'gift-cancel', giftId });
    this.incomingAssemblies.delete(giftId);
  }

  public disconnect() {
    if (this.onlineListenerCleanup) {
      this.onlineListenerCleanup();
      this.onlineListenerCleanup = null;
    }
    if (this.reconnectTimer !== null) {
      globalThis.clearInterval(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.heartbeatTimer !== null) {
      globalThis.clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
    this.teardownRelay(true);
    if (this.bc) {
      this.postBroadcast({ type: 'bye' });
      try {
        this.bc.close();
      } catch {}
      this.bc = null;
    }
    this.bcPeerOnline = false;
    this.incomingAssemblies.clear();
    this.pendingChunkAcks.clear();
    this.completedGiftAcks.clear();
    this.teardownPeer();
  }

  public destroy() {
    this.destroyed = true;
    this.disconnect();
  }
}
