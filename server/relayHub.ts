import type { P2PWireMessage, PairingRole } from '../src/types/voxelTree.ts';

export interface RelaySocketLike {
  readyState: number;
  bufferedAmount?: number;
  send: (data: string) => void;
  close: (code?: number, reason?: string) => void;
}

export type RelayClientControlMessage =
  | {
      type: 'relay-join';
      roomCode: string;
      role: PairingRole;
      selfId?: string;
      remoteId?: string;
    }
  | { type: 'relay-ping'; timestamp?: number }
  | { type: 'relay-forward'; msg: P2PWireMessage };

export type RelayServerControlMessage =
  | { type: 'relay-joined'; roomCode: string; role: PairingRole; partnerOnline: boolean }
  | { type: 'relay-partner-status'; online: boolean }
  | { type: 'relay-pong'; timestamp?: number }
  | { type: 'relay-message'; from: string; msg: P2PWireMessage }
  | { type: 'relay-error'; error: string };

interface RoomSlot {
  ws: RelaySocketLike;
  selfId: string;
}

interface RoomState {
  host?: RoomSlot;
  guest?: RoomSlot;
}

interface SessionMeta {
  roomCode: string;
  role: PairingRole;
  selfId: string;
}

const WS_OPEN = 1;
const MAX_FORWARD_BUFFER_BYTES = 8 * 1024 * 1024;
const VALID_ROOM_CODE_RE = /^[A-Z0-9]{2,8}-[A-Z0-9]{3,8}$/;
const ALLOWED_WIRE_TYPES = new Set<string>([
  'hello',
  'ping',
  'pong',
  'bye',
  'gift-meta',
  'gift-chunk',
  'gift-chunk-ack',
  'gift-end',
  'gift-cancel',
  'gift-ack',
]);

function normalizeRoomCodeServer(raw: unknown): string {
  if (typeof raw !== 'string') return '';
  const cleaned = raw.trim().toUpperCase().replace(/[^A-Z0-9-]/g, '');
  if (!cleaned) return '';
  if (!cleaned.includes('-') && /^[A-Z0-9]{4}$/.test(cleaned)) {
    return `XMAS-${cleaned}`;
  }
  return cleaned;
}

function deriveRolePeerId(roomCode: string, role: PairingRole): string {
  const normalized = roomCode.replace(/[^A-Z0-9]/g, '').toLowerCase();
  return `vxtree-v1-${normalized}-${role}`;
}

function safeSend(ws: RelaySocketLike, payload: RelayServerControlMessage): boolean {
  if (ws.readyState !== WS_OPEN) return false;
  if (typeof ws.bufferedAmount === 'number' && ws.bufferedAmount > MAX_FORWARD_BUFFER_BYTES) {
    return false;
  }
  try {
    ws.send(JSON.stringify(payload));
    return true;
  } catch {
    return false;
  }
}

function isValidWireMessage(msg: unknown): msg is P2PWireMessage {
  if (!msg || typeof msg !== 'object') return false;
  const candidate = msg as Record<string, unknown>;
  if (typeof candidate.type !== 'string' || !ALLOWED_WIRE_TYPES.has(candidate.type)) {
    return false;
  }
  if (candidate.type === 'gift-chunk') {
    if (
      typeof candidate.giftId !== 'string' ||
      !Number.isInteger(candidate.index) ||
      typeof candidate.data !== 'string' ||
      candidate.data.length > 32768
    ) {
      return false;
    }
  }
  if (candidate.type === 'gift-meta') {
    if (
      typeof candidate.giftId !== 'string' ||
      typeof candidate.totalChunks !== 'number' ||
      !Number.isInteger(candidate.totalChunks) ||
      candidate.totalChunks < 0 ||
      candidate.totalChunks > 1600
    ) {
      return false;
    }
  }
  return true;
}

export class RelayHub {
  private rooms = new Map<string, RoomState>();
  private sessions = new Map<RelaySocketLike, SessionMeta>();

  public get roomCount(): number {
    return this.rooms.size;
  }

  public handleMessage(ws: RelaySocketLike, rawText: string): void {
    let parsed: unknown;
    try {
      parsed = JSON.parse(rawText);
    } catch {
      safeSend(ws, { type: 'relay-error', error: 'Invalid JSON frame' });
      return;
    }

    if (!parsed || typeof parsed !== 'object') {
      safeSend(ws, { type: 'relay-error', error: 'Invalid message envelope' });
      return;
    }

    const envelope = parsed as Record<string, unknown>;
    if (envelope.type === 'relay-ping') {
      safeSend(ws, {
        type: 'relay-pong',
        timestamp: typeof envelope.timestamp === 'number' ? envelope.timestamp : undefined,
      });
      return;
    }

    if (envelope.type === 'relay-join') {
      const roomCode = normalizeRoomCodeServer(envelope.roomCode);
      const role = envelope.role;
      if (!VALID_ROOM_CODE_RE.test(roomCode) || (role !== 'host' && role !== 'guest')) {
        safeSend(ws, { type: 'relay-error', error: 'Invalid room code or role' });
        return;
      }

      // Leave any prior room attached to this socket cleanly
      this.handleDisconnect(ws, false);

      const selfId = deriveRolePeerId(roomCode, role);
      let room = this.rooms.get(roomCode);
      if (!room) {
        room = {};
        this.rooms.set(roomCode, room);
      }

      const previousSlot = room[role];
      if (previousSlot && previousSlot.ws !== ws) {
        this.sessions.delete(previousSlot.ws);
        try {
          previousSlot.ws.close(4001, 'Replaced by newer connection');
        } catch {}
      }

      room[role] = { ws, selfId };
      this.sessions.set(ws, { roomCode, role, selfId });

      const partnerRole: PairingRole = role === 'host' ? 'guest' : 'host';
      const partnerSlot = room[partnerRole];
      const partnerOnline = Boolean(partnerSlot && partnerSlot.ws.readyState === WS_OPEN);

      safeSend(ws, { type: 'relay-joined', roomCode, role, partnerOnline });
      if (partnerSlot && partnerOnline) {
        safeSend(partnerSlot.ws, { type: 'relay-partner-status', online: true });
      }
      return;
    }

    if (envelope.type === 'relay-forward') {
      const session = this.sessions.get(ws);
      if (!session) {
        safeSend(ws, { type: 'relay-error', error: 'Not joined to a room' });
        return;
      }
      if (!isValidWireMessage(envelope.msg)) {
        safeSend(ws, { type: 'relay-error', error: 'Invalid wire message' });
        return;
      }
      const room = this.rooms.get(session.roomCode);
      if (!room) return;

      const partnerRole: PairingRole = session.role === 'host' ? 'guest' : 'host';
      const partnerSlot = room[partnerRole];
      if (!partnerSlot || partnerSlot.ws.readyState !== WS_OPEN) {
        return;
      }

      if (envelope.msg.type === 'bye') {
        safeSend(partnerSlot.ws, { type: 'relay-partner-status', online: false });
        return;
      }

      safeSend(partnerSlot.ws, {
        type: 'relay-message',
        from: session.selfId,
        msg: envelope.msg,
      });
    }
  }

  public handleDisconnect(ws: RelaySocketLike, notifyPartner: boolean = true): void {
    const session = this.sessions.get(ws);
    if (!session) return;
    this.sessions.delete(ws);

    const room = this.rooms.get(session.roomCode);
    if (!room) return;

    const currentSlot = room[session.role];
    if (currentSlot?.ws === ws) {
      delete room[session.role];
      if (notifyPartner) {
        const partnerRole: PairingRole = session.role === 'host' ? 'guest' : 'host';
        const partnerSlot = room[partnerRole];
        if (partnerSlot && partnerSlot.ws.readyState === WS_OPEN) {
          safeSend(partnerSlot.ws, { type: 'relay-partner-status', online: false });
        }
      }
    }

    if (!room.host && !room.guest) {
      this.rooms.delete(session.roomCode);
    }
  }
}
