import { DurableObject } from "cloudflare:workers";

const DEFAULT_ACCESS = {
  game1: true,
  game2: true,
  game3: true,
  game4: true,
  game5: true,
  showResearchId: true
};

const PLAYER_COLORS = [
  "#38bdf8", "#f43f5e", "#10b981", "#f59e0b", "#a855f7",
  "#ec4899", "#84cc16", "#f97316", "#06b6d4", "#6366f1"
];

export class EmsGameHub extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.sql = ctx.storage.sql;

    // 接続維持用のping/pongをHibernationを起こさず自動応答
    this.ctx.setWebSocketAutoResponse(
      new WebSocketRequestResponsePair("ping", "pong")
    );

    // 永続化用SQLiteテーブル初期化
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS kv_store (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
      );
      CREATE TABLE IF NOT EXISTS rooms (
        roomCode TEXT PRIMARY KEY,
        data TEXT NOT NULL,
        updatedAt INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS research_logs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        timestamp TEXT NOT NULL,
        dateStr TEXT NOT NULL,
        timeStr TEXT NOT NULL,
        researchId TEXT NOT NULL,
        playerName TEXT NOT NULL,
        mode TEXT NOT NULL,
        eventType TEXT NOT NULL,
        isSolo INTEGER NOT NULL,
        rank TEXT NOT NULL,
        score TEXT NOT NULL,
        UNIQUE(timestamp, researchId, eventType)
      );
    `);
  }

  // ---------- SQLite 読み書きヘルパー ----------
  getKV(key, fallback) {
    const rows = this.sql
      .exec("SELECT value FROM kv_store WHERE key = ?", key)
      .toArray();
    if (rows.length === 0) return fallback;
    try {
      return JSON.parse(rows[0].value);
    } catch {
      return fallback;
    }
  }

  setKV(key, value) {
    this.sql.exec(
      "INSERT OR REPLACE INTO kv_store (key, value) VALUES (?, ?)",
      key,
      JSON.stringify(value)
    );
  }

  getRoom(roomCode) {
    const rows = this.sql
      .exec("SELECT data FROM rooms WHERE roomCode = ?", roomCode)
      .toArray();
    if (rows.length === 0) return null;
    try {
      return JSON.parse(rows[0].data);
    } catch {
      return null;
    }
  }

  saveRoom(roomCode, room) {
    this.sql.exec(
      "INSERT OR REPLACE INTO rooms (roomCode, data, updatedAt) VALUES (?, ?, ?)",
      roomCode,
      JSON.stringify(room),
      Date.now()
    );
  }

  deleteRoom(roomCode) {
    this.sql.exec("DELETE FROM rooms WHERE roomCode = ?", roomCode);
  }

  cleanupOldRooms() {
    const cutoff = Date.now() - 24 * 60 * 60 * 1000;
    this.sql.exec("DELETE FROM rooms WHERE updatedAt < ?", cutoff);
  }

  appendResearchLog(entry) {
    if (!entry || !entry.researchId) return false;
    const now = entry.timestamp ? new Date(entry.timestamp) : new Date();
    const ts = isNaN(now.getTime()) ? new Date().toISOString() : now.toISOString();
    const dateStr = now.toLocaleDateString("ja-JP", { timeZone: "Asia/Tokyo" });
    const timeStr = now.toLocaleTimeString("ja-JP", { timeZone: "Asia/Tokyo" });

    this.sql.exec(
      `INSERT OR IGNORE INTO research_logs
        (timestamp, dateStr, timeStr, researchId, playerName, mode, eventType, isSolo, rank, score)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      ts,
      dateStr,
      timeStr,
      String(entry.researchId),
      String(entry.playerName || ""),
      String(entry.mode || ""),
      String(entry.eventType || ""),
      entry.isSolo ? 1 : 0,
      String(entry.rank ?? ""),
      entry.score !== undefined && entry.score !== null ? String(entry.score) : ""
    );
    return true;
  }

  getResearchLogs() {
    const rows = this.sql
      .exec(
        `SELECT timestamp, dateStr, timeStr, researchId, playerName, mode, eventType, isSolo, rank, score
         FROM research_logs ORDER BY id ASC LIMIT 20000`
      )
      .toArray();
    return rows.map((r) => ({
      ...r,
      isSolo: Boolean(r.isSolo)
    }));
  }

  // ---------- 送信ヘルパー ----------
  sendTo(ws, event, data) {
    try {
      ws.send(JSON.stringify({ event, data }));
    } catch {}
  }

  broadcastAll(event, data, excludeWs = null) {
    const payload = JSON.stringify({ event, data });
    for (const ws of this.ctx.getWebSockets()) {
      if (ws === excludeWs) continue;
      try {
        ws.send(payload);
      } catch {}
    }
  }

  broadcastRoom(roomCode, event, data) {
    if (!roomCode) return;
    const payload = JSON.stringify({ event, data });
    for (const ws of this.ctx.getWebSockets()) {
      const meta = ws.deserializeAttachment();
      if (meta && meta.roomCode === roomCode) {
        try {
          ws.send(payload);
        } catch {}
      }
    }
  }

  getActiveUserCount(excludeWs = null) {
    let count = 0;
    for (const ws of this.ctx.getWebSockets()) {
      if (ws !== excludeWs) count++;
    }
    return count;
  }

  broadcastActiveUsers(excludeWs = null) {
    this.broadcastAll("update_active_users", this.getActiveUserCount(excludeWs), excludeWs);
  }

  // ---------- WebSocket 接続受付 ----------
  async fetch(request) {
    if (request.headers.get("Upgrade") !== "websocket") {
      return new Response("Expected WebSocket", { status: 426 });
    }

    const url = new URL(request.url);
    const requestedCid = url.searchParams.get("cid");
    const socketId =
      requestedCid && requestedCid.length >= 6 && requestedCid.length <= 64
        ? requestedCid
        : crypto.randomUUID();

    // 同一cidの古いソケットが残っていれば閉じる
    for (const existingWs of this.ctx.getWebSockets()) {
      const meta = existingWs.deserializeAttachment();
      if (meta && meta.id === socketId) {
        try {
          existingWs.close(1000, "Replaced by reconnection");
        } catch {}
      }
    }

    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);

    this.ctx.acceptWebSocket(server);
    server.serializeAttachment({ id: socketId, roomCode: null });

    // 初期同期データ送信
    this.sendTo(server, "__assign_id", socketId);
    this.sendTo(server, "update_access", this.getKV("access", DEFAULT_ACCESS));

    const savedCards = this.getKV("cards", null);
    if (Array.isArray(savedCards)) {
      this.sendTo(server, "update_cards", savedCards);
    }

    const announcements = this.getKV("announcements", []);
    this.sendTo(server, "init_announcements", announcements);

    this.broadcastActiveUsers();

    return new Response(null, { status: 101, webSocket: client });
  }

  // ---------- メッセージ受信処理 ----------
  async webSocketMessage(ws, message) {
    if (typeof message !== "string" || message === "ping") return;

    let parsed;
    try {
      parsed = JSON.parse(message);
    } catch {
      return;
    }

    const { event, data } = parsed || {};
    if (!event) return;

    const meta = ws.deserializeAttachment() || { id: crypto.randomUUID(), roomCode: null };
    const socketId = meta.id;

    // 1. 研究ログ記録
    if (event === "record_research_log") {
      this.appendResearchLog(data);
      return;
    }

    if (event === "sync_local_research_logs") {
      if (Array.isArray(data)) {
        data.forEach((e) => this.appendResearchLog(e));
      }
      return;
    }

    // 2. CMS・管理状態取得
    if (event === "request_admin_state") {
      this.sendTo(ws, "update_access", this.getKV("access", DEFAULT_ACCESS));
      const savedCards = this.getKV("cards", null);
      if (Array.isArray(savedCards)) this.sendTo(ws, "update_cards", savedCards);
      this.sendTo(ws, "update_active_users", this.getActiveUserCount());
      this.sendTo(ws, "init_announcements", this.getKV("announcements", []));
      this.sendTo(ws, "receive_research_logs", this.getResearchLogs());
      return;
    }

    if (event === "request_research_logs") {
      this.sendTo(ws, "receive_research_logs", this.getResearchLogs());
      return;
    }

    // 3. CMS設定更新（SQLiteに永続化）
    if (event === "admin_update_access") {
      if (data && typeof data === "object") {
        const current = this.getKV("access", DEFAULT_ACCESS);
        const merged = { ...current, ...data };
        this.setKV("access", merged);
        this.broadcastAll("update_access", merged);
      }
      return;
    }

    if (event === "admin_update_cards") {
      if (Array.isArray(data)) {
        this.setKV("cards", data);
        this.broadcastAll("update_cards", data);
      }
      return;
    }

    if (event === "admin_send_announcement") {
      const msg = data && data.message ? String(data.message).trim() : "";
      if (!msg) return;
      const item = {
        id: Date.now(),
        message: msg,
        time: new Date().toLocaleTimeString("ja-JP", {
          timeZone: "Asia/Tokyo",
          hour: "2-digit",
          minute: "2-digit"
        })
      };
      const list = this.getKV("announcements", []);
      list.push(item);
      if (list.length > 50) list.shift();
      this.setKV("announcements", list);
      this.broadcastAll("receive_announcement", item);
      return;
    }

    // 4. 全体チャット＆オープンルーム募集シグナル
    if (event === "send_chat") {
      if (data) {
        this.broadcastAll("receive_chat", {
          name: data.name,
          message: data.message
        });
      }
      return;
    }

    // 5. ルーム参加
    if (event === "join_room") {
      const { roomCode, playerName, config } = data || {};
      if (!roomCode) return;

      this.cleanupOldRooms();
      ws.serializeAttachment({ id: socketId, roomCode });

      let room = this.getRoom(roomCode);
      if (!room) {
        room = {
          players: [],
          discardPile: [],
          turnIdx: 0,
          hasDrawnThisTurn: false,
          karutaRoundLocked: false,
          config: config || {},
          karutaState: null
        };
      }

      let player = room.players.find((p) => p.id === socketId);
      if (!player) {
        const usedColors = room.players.map((p) => p.color);
        const availableColors = PLAYER_COLORS.filter((c) => !usedColors.includes(c));
        const pool = availableColors.length > 0 ? availableColors : PLAYER_COLORS;
        const randomColor = pool[Math.floor(Math.random() * pool.length)];

        player = {
          id: socketId,
          name: playerName || "救急隊員",
          isAI: false,
          hand: [],
          isCleared: false,
          isReady: false,
          rank: 0,
          team: (room.players.length % 3) + 1,
          color: randomColor,
          totalInternal: 0,
          isStayed: false,
          isBusted: false,
          karutaScore: 0
        };
        room.players.push(player);
      } else if (playerName) {
        player.name = playerName;
      }

      this.saveRoom(roomCode, room);
      this.broadcastRoom(roomCode, "update_room", {
        players: room.players,
        discardPile: room.discardPile,
        config: room.config
      });
      return;
    }

    // 6. ルーム設定更新（オープン/クローズド切替等）
    if (event === "update_room") {
      const { roomCode, players, config } = data || {};
      if (!roomCode) return;
      const room = this.getRoom(roomCode);
      if (!room) return;
      if (players) room.players = players;
      if (config) room.config = config;
      this.saveRoom(roomCode, room);
      this.broadcastRoom(roomCode, "update_room", {
        players: room.players,
        discardPile: room.discardPile,
        config: room.config
      });
      return;
    }

    // 7. ゲームアクション同期（先着ロック・二重引き防止込み）
    if (event === "game_action") {
      const { roomCode, type, players, discardPile, turnIdx, hasDrawnThisTurn, karutaState } = data || {};
      if (!roomCode || roomCode === "SOLO-AI") return;

      const room = this.getRoom(roomCode);
      if (room) {
        if (type === "karuta_touch") {
          if (room.karutaRoundLocked) return;
          room.karutaRoundLocked = true;
        } else if (type === "karuta_next" || type === "start") {
          room.karutaRoundLocked = false;
        }

        if (type === "draw") {
          if (room.hasDrawnThisTurn) return;
          room.hasDrawnThisTurn = true;
        } else if (type === "next_turn" || type === "ready" || type === "start") {
          room.hasDrawnThisTurn = false;
        } else if (hasDrawnThisTurn !== undefined) {
          room.hasDrawnThisTurn = hasDrawnThisTurn;
        }

        if (players) room.players = players;
        if (discardPile) room.discardPile = discardPile;
        if (turnIdx !== undefined) room.turnIdx = turnIdx;
        if (karutaState) room.karutaState = karutaState;

        this.saveRoom(roomCode, room);
      }

      this.broadcastRoom(roomCode, "game_action", data);
      return;
    }

    // 8. ルーム退出
    if (event === "leave_room") {
      const roomCode = (data && data.roomCode) || meta.roomCode;
      this.removeSocketFromRoom(ws, socketId, roomCode);
      ws.serializeAttachment({ id: socketId, roomCode: null });
      return;
    }
  }

  removeSocketFromRoom(ws, socketId, roomCode) {
    if (!roomCode) return;
    const room = this.getRoom(roomCode);
    if (!room) return;

    room.players = room.players.filter((p) => p.id !== socketId);
    if (room.players.length === 0) {
      this.deleteRoom(roomCode);
    } else {
      this.saveRoom(roomCode, room);
      this.broadcastRoom(roomCode, "update_room", {
        players: room.players,
        discardPile: room.discardPile,
        config: room.config
      });
    }
  }

  async webSocketClose(ws) {
    const meta = ws.deserializeAttachment();
    if (meta && meta.roomCode) {
      this.removeSocketFromRoom(ws, meta.id, meta.roomCode);
    }
    this.broadcastActiveUsers(ws);
  }

  async webSocketError(ws) {
    const meta = ws.deserializeAttachment();
    if (meta && meta.roomCode) {
      this.removeSocketFromRoom(ws, meta.id, meta.roomCode);
    }
    this.broadcastActiveUsers(ws);
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);

    // WebSocket 通信を Durable Object へルーティング
    if (url.pathname === "/ws") {
      const id = env.EMS_HUB.idFromName("GLOBAL_EMS_HUB");
      const stub = env.EMS_HUB.get(id);
      return stub.fetch(request);
    }

    // HTMLなどの静的ファイル配信
    return env.ASSETS.fetch(request);
  }
};
