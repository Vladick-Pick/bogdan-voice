// bridge/src/dots-server.ts
import { timingSafeEqual as timingSafeEqual2 } from "crypto";
import { existsSync as existsSync5, readFileSync as readFileSync5 } from "fs";
import { createServer } from "http";
import { resolve } from "path";

// bridge/src/dots-gateway.ts
import { randomBytes, timingSafeEqual } from "crypto";
import { existsSync as existsSync4, mkdirSync as mkdirSync2, readFileSync as readFileSync4, renameSync as renameSync4, writeFileSync as writeFileSync4 } from "fs";
import { dirname as dirname2 } from "path";
import { WebSocket, WebSocketServer } from "ws";

// bridge/src/dots-relay.ts
import { randomUUID } from "crypto";
import { existsSync, mkdirSync, readFileSync, renameSync, unlinkSync, writeFileSync } from "fs";
import { dirname } from "path";
function lockHistory(path) {
  mkdirSync(dirname(path), { recursive: true, mode: 448 });
  const lock = `${path}.lock`;
  const identity = JSON.stringify({ pid: process.pid, id: randomUUID() });
  if (existsSync(lock)) {
    const owner = JSON.parse(readFileSync(lock, "utf8"));
    if (!Number.isInteger(owner.pid) || owner.pid < 1) throw new Error("Invalid dots history lock");
    let running = true;
    try {
      process.kill(owner.pid, 0);
    } catch (error) {
      if (error.code === "ESRCH") running = false;
    }
    if (running) throw new Error("Dots history is already open in another bridge");
    throw new Error("Stale dots history lock; confirm the previous bridge exited before removing the .lock file");
  }
  writeFileSync(lock, identity, { flag: "wx", mode: 384 });
  return () => {
    if (existsSync(lock) && readFileSync(lock, "utf8") === identity) unlinkSync(lock);
  };
}
var DotsRelay = class {
  constructor(path, timeoutMs = 10 * 6e4) {
    this.path = path;
    this.timeoutMs = timeoutMs;
    this.releaseLock = lockHistory(path);
    try {
      if (existsSync(path)) {
        const data = JSON.parse(readFileSync(path, "utf8"));
        if (!Array.isArray(data) || data.length > 512 || data.some((row) => !row || typeof row.id !== "string" || typeof row.appId !== "string" || typeof row.requestId !== "string" || typeof row.text !== "string" || !["queued", "processing", "completed", "failed", "uncertain"].includes(row.status) || !Number.isFinite(row.createdAt) || !Number.isFinite(row.updatedAt))) {
          throw new Error("Invalid dots relay history");
        }
        this.records = data;
        for (const row of this.records) {
          if (row.status === "queued" || row.status === "processing") {
            row.status = row.status === "processing" ? "uncertain" : "failed";
            row.error = "Bridge restarted; input was not automatically replayed";
            row.updatedAt = Date.now();
            delete row.lease;
          }
        }
        this.save(this.records);
      }
      this.timer = setInterval(() => this.expire(), 1e3);
      this.timer.unref();
    } catch (error) {
      this.releaseLock();
      throw error;
    }
  }
  path;
  timeoutMs;
  records = [];
  waiting;
  active;
  lastPoll = 0;
  closed = false;
  timer;
  releaseLock;
  listeners = /* @__PURE__ */ new Set();
  get status() {
    return {
      mode: "reverse-relay",
      workerOnline: !this.closed && (Boolean(this.active) || Boolean(this.waiting) || this.lastPoll > Date.now() - 45e3),
      queued: this.records.filter((row) => row.status === "queued").length,
      processing: Boolean(this.active)
    };
  }
  subscribe(listener) {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  }
  public(row) {
    const { lease: _lease, ...message } = row;
    return { ...message };
  }
  save(records) {
    mkdirSync(dirname(this.path), { recursive: true, mode: 448 });
    const tmp = `${this.path}.${randomUUID()}.tmp`;
    writeFileSync(tmp, JSON.stringify(records), { mode: 384 });
    renameSync(tmp, this.path);
  }
  update(row, patch) {
    const updated = { ...row, ...patch, updatedAt: Date.now() };
    const records = this.records.map((record) => record === row ? updated : record);
    this.save(records);
    this.records = records;
    for (const listener of this.listeners) listener(this.public(updated));
    return updated;
  }
  send(appId, requestId, text) {
    if (this.closed) throw new Error("Dots relay is closed");
    if (!/^[a-zA-Z0-9_-]{1,64}$/.test(appId) || !/^[a-zA-Z0-9_-]{1,128}$/.test(requestId) || typeof text !== "string" || !text.trim() || [...text].length > 12e3) {
      throw new Error("Invalid appId, requestId or text (maximum 12000 code points)");
    }
    const prior = this.records.find((row2) => row2.appId === appId && row2.requestId === requestId);
    if (prior) {
      if (prior.text !== text) throw new Error("requestId was already used with different text");
      return this.public(prior);
    }
    this.expire();
    if (!this.status.workerOnline) throw new Error("Dot worker is offline; input was not accepted");
    if (this.status.queued >= 16) throw new Error("Dots queue is full");
    const records = this.records.filter((row2) => ["queued", "processing"].includes(row2.status) || row2.updatedAt > Date.now() - 24 * 60 * 6e4);
    if (records.length >= 512) throw new Error("Dots history is full; retry after older entries expire");
    const row = {
      id: randomUUID(),
      appId,
      requestId,
      text,
      status: "queued",
      createdAt: Date.now(),
      updatedAt: Date.now()
    };
    this.save([...records, row]);
    this.records = [...records, row];
    this.deliver();
    return this.read(appId, requestId);
  }
  /** Accepted inputs retained by this Mac; does not replay any operation. */
  inputHistory() {
    return this.records.map((row) => this.public(row));
  }
  read(appId, requestId) {
    const row = this.records.find((record) => record.appId === appId && record.requestId === requestId);
    if (!row) throw new Error("Unknown message for this app");
    return this.public(row);
  }
  deliveryStatus(id) {
    const row = this.records.find((record) => record.id === id);
    if (!row) throw new Error("Unknown delivery");
    return { status: row.status, error: row.error };
  }
  async next(signal, waitMs = 25e3) {
    if (this.closed || signal.aborted) throw new Error("Dots relay is unavailable");
    this.expire();
    if (this.waiting || this.active) throw new Error("A dot worker is already waiting or processing");
    this.lastPoll = Date.now();
    return new Promise((resolve2) => {
      const abort = () => finish(null);
      const finish = (job) => {
        clearTimeout(timer);
        signal.removeEventListener("abort", abort);
        if (this.waiting?.finish === finish) this.waiting = void 0;
        if (!job && signal.aborted && !this.active) this.lastPoll = 0;
        resolve2(job);
      };
      const timer = setTimeout(() => finish(null), Math.min(25e3, Math.max(1, waitMs)));
      this.waiting = { finish };
      signal.addEventListener("abort", abort, { once: true });
      this.deliver();
    });
  }
  deliver() {
    if (!this.waiting || this.active || this.closed) return;
    const row = this.records.find((record) => record.status === "queued");
    if (!row) return;
    const lease = randomUUID();
    const waiting = this.waiting;
    this.update(row, { status: "processing", lease });
    this.active = row.id;
    waiting.finish({ id: row.id, text: row.text, lease });
  }
  reply(id, lease, text) {
    this.expire();
    if (this.closed || typeof text !== "string" || !text.trim() || [...text].length > 24e3) {
      throw new Error("Invalid reply (maximum 24000 code points)");
    }
    const row = this.records.find((record) => record.id === id && record.lease === lease);
    if (!row) throw new Error("Unknown or expired delivery lease");
    if (row.status === "completed" && row.reply === text) return;
    if (row.status !== "processing") throw new Error("Message no longer accepts a reply");
    this.update(row, { status: "completed", reply: text });
    this.active = void 0;
    this.lastPoll = Date.now();
  }
  abandon(id, lease, sent, reason) {
    const row = this.records.find((record) => record.id === id && record.lease === lease);
    if (!row || row.status !== "processing") throw new Error("Unknown or inactive delivery lease");
    this.update(row, {
      status: sent ? "uncertain" : "failed",
      lease: void 0,
      error: reason.slice(0, 1e3) || "Browser worker disconnected; input was not replayed"
    });
    this.active = void 0;
    this.lastPoll = 0;
  }
  expire() {
    for (const row of this.records) {
      const since = row.status === "processing" ? row.updatedAt : row.createdAt;
      if (!["queued", "processing"].includes(row.status) || since > Date.now() - this.timeoutMs) continue;
      this.update(row, {
        status: row.status === "processing" ? "uncertain" : "failed",
        error: "Timed out; input was not automatically replayed",
        lease: void 0
      });
      if (this.active === row.id) {
        this.active = void 0;
        this.lastPoll = 0;
      }
    }
  }
  close() {
    if (this.closed) return;
    this.closed = true;
    clearInterval(this.timer);
    this.waiting?.finish(null);
    this.listeners.clear();
    this.releaseLock();
  }
};

// bridge/src/dots-inbox.ts
import { existsSync as existsSync2, readFileSync as readFileSync2, renameSync as renameSync2, writeFileSync as writeFileSync2 } from "fs";
import { randomUUID as randomUUID2 } from "crypto";
var validDotSource = (id) => typeof id === "string" && id.length > 0 && id.length <= 512 && !/[\x00-\x1f]/.test(id);
var DotsInbox = class {
  constructor(path) {
    this.path = path;
    if (!existsSync2(path)) return;
    const data = JSON.parse(readFileSync2(path, "utf8"));
    if (data.version !== 1 || !Number.isSafeInteger(data.sequence) || data.sequence < 0 || !Array.isArray(data.items) || data.items.length > 1024 || !Array.isArray(data.seen) || data.seen.length > 4096 || data.seen.some((id) => !validDotSource(id)) || data.items.some((n, i) => !n || typeof n.id !== "string" || !validDotSource(n.sourceId) || typeof n.text !== "string" || !n.text.trim() || [...n.text].length > 24e3 || n.role !== void 0 && n.role !== "user" && n.role !== "assistant" || n.inputId !== void 0 && (!validDotSource(n.inputId) || n.role !== "user") || !Number.isSafeInteger(n.sequence) || n.sequence < 1 || n.sequence > data.sequence || i > 0 && n.sequence !== data.items[i - 1].sequence + 1 || !Number.isFinite(n.receivedAt)) || data.items.length && data.items.at(-1).sequence !== data.sequence) throw new Error("Invalid dots notification history");
    this.data = data;
  }
  path;
  data = { version: 1, sequence: 0, items: [], seen: [] };
  listeners = /* @__PURE__ */ new Set();
  save(data) {
    const temp = `${this.path}.${randomUUID2()}.tmp`;
    writeFileSync2(temp, JSON.stringify(data), { mode: 384 });
    renameSync2(temp, this.path);
    this.data = data;
  }
  seen(sourceId) {
    if (!validDotSource(sourceId)) throw new Error("Invalid notification sourceId");
    if (!this.data.seen.includes(sourceId)) this.save({ ...this.data, seen: [...this.data.seen, sourceId].slice(-4096) });
  }
  publish(sourceId, text, metadata = {}) {
    if (!validDotSource(sourceId) || typeof text !== "string" || !text.trim() || [...text].length > 24e3 || metadata.role !== void 0 && metadata.role !== "user" && metadata.role !== "assistant" || metadata.inputId !== void 0 && (!validDotSource(metadata.inputId) || metadata.role !== "user") || metadata.receivedAt !== void 0 && !Number.isFinite(metadata.receivedAt)) {
      throw new Error("Invalid dot notification");
    }
    if (this.data.seen.includes(sourceId)) return this.data.items.find((n) => n.sourceId === sourceId) ?? null;
    const item = {
      id: randomUUID2(),
      sequence: this.data.sequence + 1,
      sourceId,
      text,
      receivedAt: metadata.receivedAt ?? Date.now(),
      ...metadata.role === "user" ? { role: "user" } : {},
      ...metadata.inputId ? { inputId: metadata.inputId } : {}
    };
    this.save({
      version: 1,
      sequence: item.sequence,
      items: [...this.data.items, item].slice(-1024),
      seen: [...this.data.seen, sourceId].slice(-4096)
    });
    for (const listener of this.listeners) listener({ ...item });
    return { ...item };
  }
  sync(after = 0, limit = 100, includeInputs = true) {
    if (!Number.isSafeInteger(after) || after < 0 || after > this.data.sequence || !Number.isSafeInteger(limit) || limit < 1 || limit > 100) throw new Error("Invalid notification cursor or limit");
    const items = this.data.items.filter((n) => n.sequence > after && (includeInputs || n.role !== "user")).slice(0, limit).map((n) => ({ ...n }));
    const nextCursor = items.length < limit ? this.data.sequence : items.at(-1)?.sequence ?? after;
    const oldest = this.data.items[0]?.sequence ?? this.data.sequence + 1;
    return { items, nextCursor, hasMore: nextCursor < this.data.sequence, gap: after < oldest - 1 };
  }
  subscribe(listener) {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  }
};

// bridge/src/dots-conversation.ts
import { existsSync as existsSync3, readFileSync as readFileSync3, renameSync as renameSync3, writeFileSync as writeFileSync3 } from "fs";
import { randomUUID as randomUUID3 } from "crypto";
var CONVERSATION_BYTES = 240 * 1024;
var bytes = (items) => Buffer.byteLength(JSON.stringify(items));
function bounded(rows, count, budget) {
  let start = Math.max(0, rows.length - count), size = 2;
  for (let i = rows.length - 1; i >= start; i--) {
    size += Buffer.byteLength(JSON.stringify(rows[i])) + 1;
    if (size > budget) {
      start = i + 1;
      break;
    }
  }
  return rows.slice(start);
}
function validConversationRow(value) {
  const row = value;
  return !!row && validDotSource(row.sourceId) && typeof row.text === "string" && !!row.text.trim() && [...row.text].length <= 24e3 && (row.role === "user" || row.role === "assistant") && (row.inputId === void 0 || row.role === "user" && validDotSource(row.inputId)) && Object.keys(row).every((key) => ["sourceId", "text", "role", "inputId"].includes(key));
}
var DotsConversation = class {
  constructor(path) {
    this.path = path;
    if (!existsSync3(path)) return;
    const data = JSON.parse(readFileSync3(path, "utf8"));
    if (data.version !== 1 || !validDotSource(data.epoch) || !Number.isSafeInteger(data.revision) || data.revision < 0 || typeof data.ready !== "boolean" || typeof data.gap !== "boolean" || !Array.isArray(data.items) || data.items.length > 1024 || bytes(data.items) > 2 * 1024 * 1024 || new Set(data.items.map((row) => row.sourceId)).size !== data.items.length || data.items.some((row) => !row || !validConversationRow({
      sourceId: row.sourceId,
      text: row.text,
      role: row.role,
      ...row.inputId ? { inputId: row.inputId } : {}
    }) || row.id !== `dom:${row.sourceId}` || row.sequence !== 0 || !Number.isFinite(row.receivedAt))) {
      throw new Error("Invalid ordered Dot history");
    }
    this.data = data;
  }
  path;
  data = { version: 1, epoch: randomUUID3(), revision: 0, ready: false, gap: false, items: [] };
  listeners = /* @__PURE__ */ new Set();
  sync() {
    return {
      epoch: this.data.epoch,
      revision: this.data.revision,
      ready: this.data.ready,
      gap: this.data.gap,
      items: bounded(this.data.items, 100, CONVERSATION_BYTES).map((row) => ({ ...row }))
    };
  }
  capture(rows, latest) {
    if (!Array.isArray(rows) || !rows.length || rows.length > 100 || rows.some((row) => !validConversationRow(row)) || new Set(rows.map((row) => row.sourceId)).size !== rows.length || bytes(rows) > CONVERSATION_BYTES) throw new Error("Invalid conversation window");
    const incoming = rows, old = this.data.items;
    const positions = new Map(old.map((row, i) => [row.sourceId, i]));
    const anchors = incoming.flatMap((row) => positions.has(row.sourceId) ? [positions.get(row.sourceId)] : []);
    if (anchors.some((position, i) => i > 0 && position <= anchors[i - 1])) throw new Error("Conflicting conversation order");
    if (old.length && !anchors.length && !latest) return { applied: false, revision: this.data.revision };
    const known = new Map(old.map((row) => [row.sourceId, row]));
    const items = incoming.map((row) => ({
      ...row,
      inputId: row.inputId ?? known.get(row.sourceId)?.inputId,
      id: `dom:${row.sourceId}`,
      sequence: 0,
      receivedAt: known.get(row.sourceId)?.receivedAt ?? Date.now()
    }));
    const ids = new Set(items.map((row) => row.sourceId));
    const combined = anchors.length ? [
      ...old.slice(0, anchors[0]).filter((row) => !ids.has(row.sourceId)),
      ...items,
      ...old.slice(anchors.at(-1) + 1).filter((row) => !ids.has(row.sourceId))
    ] : items;
    const retained = bounded(combined, 1024, 2 * 1024 * 1024);
    const gap = this.data.gap || old.length > 0 && !anchors.length || retained.length < combined.length;
    if (this.data.ready && gap === this.data.gap && JSON.stringify(retained) === JSON.stringify(old)) return { applied: true, revision: this.data.revision };
    const data = { ...this.data, revision: this.data.revision + 1, ready: true, gap, items: retained };
    const temporary = `${this.path}.${randomUUID3()}.tmp`;
    writeFileSync3(temporary, JSON.stringify(data), { mode: 384 });
    renameSync3(temporary, this.path);
    this.data = data;
    for (const listener of this.listeners) listener(this.sync());
    return { applied: true, revision: data.revision };
  }
  subscribe(listener) {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  }
};

// bridge/src/dots-gateway.ts
var DOTS_WS_PATH = "/dots/ws";
var WORKER_PATH = "/dots/worker/";
var loopback = (address) => address === "127.0.0.1" || address === "::1" || address === "::ffff:127.0.0.1";
function dotsWorkerConfig(path, port2) {
  if (!Number.isInteger(port2) || port2 < 1 || port2 > 65535) throw new Error("Invalid dots port");
  const existing = existsSync4(path) ? JSON.parse(readFileSync4(path, "utf8")) : void 0;
  const token2 = existing?.token ?? randomBytes(32).toString("hex");
  if (typeof token2 !== "string" || !/^[a-f0-9]{64}$/.test(token2)) throw new Error("Invalid dots worker credential");
  mkdirSync2(dirname2(path), { recursive: true, mode: 448 });
  const tmp = `${path}.${process.pid}.tmp`;
  writeFileSync4(tmp, JSON.stringify({ baseUrl: `http://127.0.0.1:${port2}`, token: token2 }), { mode: 384 });
  renameSync4(tmp, path);
  return token2;
}
function object(value) {
  if (!value || typeof value !== "object" || Array.isArray(value)) throw new Error("Expected an object");
  return value;
}
function fields(value, allowed) {
  if (Object.keys(value).some((key) => !allowed.includes(key))) throw new Error("Unsupported parameter");
}
function errorText(error) {
  return error instanceof Error ? error.message : "Dots relay failed";
}
var DotsGateway = class {
  constructor(options) {
    this.options = options;
    this.relay = new DotsRelay(options.historyPath, options.timeoutMs);
    try {
      this.conversation = new DotsConversation(`${options.historyPath}.conversation.json`);
      this.inbox = new DotsInbox(`${options.historyPath}.notifications.json`);
      for (const input of this.relay.inputHistory()) this.inbox.publish(
        `relay-input:${input.id}`,
        input.text,
        { role: "user", inputId: input.id, receivedAt: input.createdAt }
      );
      this.workerToken = typeof options.workerToken === "function" ? options.workerToken() : options.workerToken;
      if (!this.workerToken) throw new Error("Dots worker credential is required");
    } catch (error) {
      this.relay.close();
      throw error;
    }
    this.server.on("connection", (socket) => this.accept(socket));
  }
  options;
  server = new WebSocketServer({ noServer: true, maxPayload: 128 * 1024 });
  clients = /* @__PURE__ */ new Set();
  workerToken;
  relay;
  inbox;
  conversation;
  get status() {
    return { enabled: true, path: DOTS_WS_PATH, protocol: 1, inputHistory: true, conversationHistory: true, ...this.relay.status };
  }
  handleUpgrade(request, socket, head) {
    this.server.handleUpgrade(request, socket, head, (client) => this.server.emit("connection", client));
  }
  accept(socket) {
    this.clients.add(socket);
    let appId = "";
    let notifications = false, includeInputs = false, conversation = false;
    const send = (message) => {
      if (socket.readyState !== WebSocket.OPEN) return;
      if (socket.bufferedAmount > 4 * 1024 * 1024) {
        socket.close(1013, "client is too slow");
        return;
      }
      socket.send(JSON.stringify(message));
    };
    const timer = setTimeout(() => socket.close(4401, "dots.hello required"), 5e3);
    const unsubscribe = this.relay.subscribe((message) => {
      if (appId && message.appId === appId) send({ type: "dots.message", message });
    });
    const unsubscribeInbox = this.inbox.subscribe((notification) => {
      if (appId && notifications && (includeInputs || notification.role !== "user")) send({ type: "dots.notification", notification });
    });
    const unsubscribeConversation = this.conversation.subscribe((history) => {
      if (appId && conversation) send({ type: "dots.history", history });
    });
    socket.on("close", () => {
      clearTimeout(timer);
      unsubscribe();
      unsubscribeInbox();
      unsubscribeConversation();
      this.clients.delete(socket);
    });
    socket.on("error", () => socket.close(1011, "socket error"));
    socket.on("message", (data, binary) => {
      let id;
      try {
        if (binary) throw new Error("JSON text frames required");
        const message = object(JSON.parse(data.toString()));
        if (!appId) {
          if (message.type !== "dots.hello" || message.version !== 1 || typeof message.appId !== "string" || !/^[a-zA-Z0-9_-]{1,64}$/.test(message.appId) || !this.options.tokenMatches(typeof message.token === "string" ? message.token : void 0)) {
            socket.close(4401, "unauthorized or incompatible");
            return;
          }
          appId = message.appId;
          clearTimeout(timer);
          send({ type: "dots.ready", version: 1, appId, ...this.status });
          return;
        }
        if (typeof message.id !== "string" && typeof message.id !== "number" || String(message.id).length > 128) throw new Error("Request id required");
        id = message.id;
        const params = object(message.params ?? {});
        let result;
        switch (message.method) {
          case "status":
            fields(params, []);
            result = this.status;
            break;
          case "message/send":
            fields(params, ["requestId", "text"]);
            if (typeof params.requestId !== "string" || typeof params.text !== "string") throw new Error("requestId and text required");
            const input = this.relay.send(appId, params.requestId, params.text);
            this.inbox.publish(`relay-input:${input.id}`, input.text, { role: "user", inputId: input.id, receivedAt: input.createdAt });
            result = input;
            break;
          case "message/read":
            fields(params, ["requestId"]);
            if (typeof params.requestId !== "string") throw new Error("requestId required");
            result = this.relay.read(appId, params.requestId);
            break;
          case "history/sync":
            fields(params, []);
            result = this.conversation.sync();
            conversation = true;
            break;
          case "notification/sync": {
            fields(params, ["after", "limit", "includeInputs"]);
            if (params.after !== void 0 && typeof params.after !== "number" || params.limit !== void 0 && typeof params.limit !== "number") throw new Error("Numeric notification cursor and limit required");
            if (params.includeInputs !== void 0 && typeof params.includeInputs !== "boolean") throw new Error("Boolean includeInputs required");
            includeInputs = params.includeInputs === true;
            const page = this.inbox.sync(params.after, params.limit, includeInputs);
            notifications = !page.hasMore;
            result = page;
            break;
          }
          default:
            throw new Error("Unsupported dots method");
        }
        send({ id, result });
      } catch (error) {
        send(id === void 0 ? { type: "dots.error", message: errorText(error) } : { id, error: { code: -32e3, message: errorText(error) } });
      }
    });
  }
  /** Must run before the bridge's general CORS handler. The worker is local-only. */
  handleHttp(request, response) {
    const path = new URL(request.url ?? "/", "http://localhost").pathname;
    if (!path.startsWith(WORKER_PATH)) return false;
    response.setHeader("Cache-Control", "no-store");
    const respond = (status, body) => {
      if (response.destroyed || response.writableEnded) return;
      response.writeHead(status, { "content-type": "application/json" });
      response.end(body === void 0 ? void 0 : JSON.stringify(body));
    };
    const header = request.headers.authorization;
    const candidate = Buffer.from(header?.startsWith("Bearer ") ? header.slice(7) : "");
    const expected = Buffer.from(this.workerToken);
    if (!loopback(request.socket.remoteAddress) || request.headers.origin || candidate.length !== expected.length || !timingSafeEqual(candidate, expected)) {
      respond(403, { error: "Local worker authorization required" });
      return true;
    }
    const abort = new AbortController();
    response.once("close", () => abort.abort());
    void (async () => {
      if (path === `${WORKER_PATH}status` && request.method === "GET") {
        respond(200, this.status);
        return;
      }
      if (request.method !== "POST") {
        respond(405, { error: "POST required" });
        return;
      }
      const chunks = [];
      let length = 0;
      const bodyTimeout = setTimeout(() => request.destroy(), 5e3);
      try {
        for await (const chunk of request) {
          length += Buffer.byteLength(chunk);
          if (length > (path === `${WORKER_PATH}history` ? CONVERSATION_BYTES + 8192 : 128 * 1024)) {
            respond(413, { error: "Body too large" });
            return;
          }
          chunks.push(Buffer.from(chunk));
        }
      } finally {
        clearTimeout(bodyTimeout);
      }
      const params = object(JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}"));
      if (path === `${WORKER_PATH}next`) {
        fields(params, []);
        const job = await this.relay.next(abort.signal);
        respond(job ? 200 : 204, job ?? void 0);
      } else if (path === `${WORKER_PATH}delivery`) {
        fields(params, ["id"]);
        if (typeof params.id !== "string") throw new Error("id required");
        respond(200, this.relay.deliveryStatus(params.id));
      } else if (path === `${WORKER_PATH}reply`) {
        fields(params, ["id", "lease", "text", "sourceId"]);
        if (typeof params.id !== "string" || typeof params.lease !== "string" || typeof params.text !== "string") {
          throw new Error("id, lease and text required");
        }
        if (params.sourceId !== void 0) {
          if (!validDotSource(params.sourceId)) throw new Error("Invalid sourceId");
          const job = this.relay.deliveryStatus(params.id);
          if (job.status !== "processing" && job.status !== "completed") throw new Error("Inactive delivery");
        }
        this.relay.reply(params.id, params.lease, params.text);
        if (typeof params.sourceId === "string") this.inbox.seen(params.sourceId);
        respond(200, { ok: true });
      } else if (path === `${WORKER_PATH}history`) {
        fields(params, ["items", "latest"]);
        if (typeof params.latest !== "boolean") throw new Error("Boolean latest required");
        respond(200, this.conversation.capture(params.items, params.latest));
      } else if (path === `${WORKER_PATH}notification`) {
        fields(params, ["sourceId", "text", "role", "inputId"]);
        if (typeof params.sourceId !== "string" || typeof params.text !== "string") throw new Error("sourceId and text required");
        if (params.role !== void 0 && params.role !== "user" && params.role !== "assistant") throw new Error("Invalid message role");
        if (params.inputId !== void 0 && (params.role !== "user" || !validDotSource(params.inputId))) throw new Error("Invalid inputId");
        const sourceId = params.role === "user" && typeof params.inputId === "string" ? `relay-input:${params.inputId}` : params.sourceId;
        const notification = this.inbox.publish(sourceId, params.text, { role: params.role, inputId: params.inputId });
        if (sourceId !== params.sourceId) this.inbox.seen(params.sourceId);
        respond(200, { notification });
      } else if (path === `${WORKER_PATH}abandon`) {
        fields(params, ["id", "lease", "sent", "reason"]);
        if (typeof params.id !== "string" || typeof params.lease !== "string" || typeof params.sent !== "boolean" || typeof params.reason !== "string") throw new Error("Invalid abandonment");
        this.relay.abandon(params.id, params.lease, params.sent, params.reason);
        respond(200, { ok: true });
      } else respond(404, { error: "Not found" });
    })().catch((error) => respond(409, { error: errorText(error) }));
    return true;
  }
  close() {
    this.relay.close();
    for (const socket of this.clients) socket.close(1001, "bridge shutdown");
    this.server.close();
  }
};

// bridge/src/dots-server.ts
var pairingPath = resolve(".dots-bridge/pairing.json");
var pairing = existsSync5(pairingPath) ? JSON.parse(readFileSync5(pairingPath, "utf8")) : {};
var token = process.env.DOTS_BRIDGE_TOKEN || pairing.token;
if (typeof token !== "string" || !token) throw new Error("Pairing token required; run pairing setup first");
var port = Number(process.env.DOTS_RELAY_PORT || 18798);
var host = process.env.DOTS_RELAY_HOST || "127.0.0.1";
var gateway = new DotsGateway({
  tokenMatches(candidate) {
    const actual = Buffer.from(candidate ?? "");
    const expected = Buffer.from(token);
    return actual.length === expected.length && timingSafeEqual2(actual, expected);
  },
  workerToken: () => dotsWorkerConfig(resolve(".dots-bridge/dots-worker.json"), port),
  historyPath: resolve(".dots-bridge/dots-messages.json")
});
var server = createServer((request, response) => {
  if (gateway.handleHttp(request, response)) return;
  response.setHeader("Cache-Control", "no-store");
  if ((request.url === "/" || request.url === "/dots") && request.method === "GET") {
    response.writeHead(200, {
      "content-type": "text/html; charset=utf-8",
      "Content-Security-Policy": "default-src 'self'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; img-src 'none'; frame-ancestors 'none'",
      "X-Content-Type-Options": "nosniff"
    });
    response.end(readFileSync5(resolve("browser/dots-bridge/phone.html")));
  } else if (request.url === "/health" && request.method === "GET") {
    response.writeHead(200, { "content-type": "application/json" });
    response.end(JSON.stringify({ ok: true, dots: gateway.status }));
  } else response.writeHead(404).end();
});
server.on("upgrade", (request, socket, head) => {
  if (new URL(request.url ?? "/", "http://localhost").pathname === DOTS_WS_PATH) {
    gateway.handleUpgrade(request, socket, head);
  } else {
    socket.write("HTTP/1.1 404 Not Found\r\n\r\n");
    socket.destroy();
  }
});
server.on("error", (error) => {
  console.error(error.message);
  gateway.close();
  process.exitCode = 1;
});
server.listen(port, host, () => {
  console.log("Dots text/notification worker ready");
  process.send?.({ type: "ready", kind: "relay", port });
});
for (const signal of ["SIGINT", "SIGTERM"]) process.on(signal, () => {
  gateway.close();
  server.close(() => process.exit(0));
  server.closeAllConnections();
  setTimeout(() => process.exit(0), 2e3).unref();
});
