// bridge/src/text-voice-server.ts
import { readFileSync as readFileSync3 } from "fs";
import { resolve as resolve2 } from "path";

// bridge/src/apple-speech-transcriber.ts
import { spawn } from "child_process";
import {
  existsSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync
} from "fs";
import { tmpdir } from "os";
import { join, resolve } from "path";
var MAX_AUDIO_BYTES = 16e3 * 2 * 10 * 60;
function parseSpeechEvent(line) {
  try {
    const value = JSON.parse(line);
    if (value.ready === true) return { ready: true };
    if (typeof value.text === "string") {
      return { text: value.text, final: value.final === true };
    }
    if (typeof value.error === "string") return { error: value.error };
  } catch {
  }
  return void 0;
}
var AppleSpeechTranscriber = class {
  appPath = process.env.DOTS_SPEECH_APP || resolve(process.cwd(), "bridge", "bin", "Dots Speech.app");
  binaryPath = resolve(
    this.appPath,
    "Contents",
    "MacOS",
    "dots-speech-transcribe"
  );
  session;
  ready = false;
  probeInFlight;
  async probe() {
    if (this.ready) return { ok: true, authorization: "authorized" };
    if (this.probeInFlight) return this.probeInFlight;
    if (!existsSync(this.binaryPath)) return { ok: false, authorization: "missing" };
    const probe = new Promise((resolveStatus) => {
      const child = spawn(this.binaryPath, ["status"], { stdio: ["ignore", "pipe", "pipe"] });
      let stdout = "";
      child.stdout.on("data", (chunk) => {
        stdout += chunk.toString();
      });
      child.once("error", () => resolveStatus({ ok: false, authorization: "unavailable" }));
      child.once("close", () => {
        try {
          const status = JSON.parse(stdout.trim().split("\n").at(-1) || "{}");
          const normalized = {
            ok: status.ok === true,
            authorization: status.authorization || "unknown"
          };
          if (normalized.ok) this.ready = true;
          resolveStatus(normalized);
        } catch {
          resolveStatus({ ok: false, authorization: "unknown" });
        }
      });
    });
    this.probeInFlight = probe;
    try {
      return await probe;
    } finally {
      if (this.probeInFlight === probe) this.probeInFlight = void 0;
    }
  }
  async start(threadId, onTranscript) {
    if (this.session) throw new Error("Another G2 microphone session is already active");
    const status = await this.probe();
    if (!status.ok) {
      throw new Error(`G2 speech recognition is ${status.authorization}`);
    }
    this.session = { threadId, chunks: [], byteLength: 0, onTranscript };
  }
  appendPcm(threadId, pcm) {
    const session = this.session;
    if (!session || session.threadId !== threadId || pcm.byteLength < 2) return false;
    const evenLength = pcm.byteLength - pcm.byteLength % 2;
    if (session.byteLength + evenLength > MAX_AUDIO_BYTES) return false;
    session.chunks.push(Buffer.from(pcm.subarray(0, evenLength)));
    session.byteLength += evenLength;
    return true;
  }
  async stop(threadId) {
    const session = this.requireSession(threadId);
    const temporaryDirectory = mkdtempSync(join(tmpdir(), "dots-g2-speech-"));
    const inputPath = join(temporaryDirectory, "input.pcm");
    const outputPath = join(temporaryDirectory, "output.jsonl");
    writeFileSync(inputPath, Buffer.concat(session.chunks, session.byteLength), { mode: 384 });
    try {
      await this.runSpeechHelper(inputPath, outputPath);
      const events = readFileSync(outputPath, "utf8").trim().split("\n").map(parseSpeechEvent).filter((event) => Boolean(event));
      const failure = [...events].reverse().find((event) => event.error)?.error;
      if (failure) throw new Error(failure);
      const transcript = [...events].reverse().find((event) => event.text !== void 0)?.text?.trim() ?? "";
      session.onTranscript?.(transcript);
      return transcript;
    } finally {
      if (this.session === session) this.session = void 0;
      rmSync(temporaryDirectory, { recursive: true, force: true });
    }
  }
  async cancel(threadId) {
    if (this.session?.threadId === threadId) this.session = void 0;
  }
  requireSession(threadId) {
    const session = this.session;
    if (!session || session.threadId !== threadId) {
      throw new Error("No matching G2 microphone session");
    }
    return session;
  }
  runSpeechHelper(inputPath, outputPath) {
    return new Promise((resolveRun, reject) => {
      const child = spawn(
        this.binaryPath,
        ["transcribe-file", inputPath, outputPath],
        { stdio: ["ignore", "ignore", "pipe"] }
      );
      let stderr = "";
      const timer = setTimeout(() => {
        child.kill("SIGTERM");
        reject(new Error("G2 speech recognition timed out"));
      }, 12e4);
      child.stderr.on("data", (chunk) => {
        stderr += chunk.toString();
      });
      child.once("error", (error) => {
        clearTimeout(timer);
        reject(error);
      });
      child.once("close", (code) => {
        clearTimeout(timer);
        if (code === 0 && existsSync(outputPath)) resolveRun();
        else reject(new Error(stderr.trim() || "G2 speech recognition failed"));
      });
    });
  }
};

// bridge/src/dots-echo-client.ts
import { randomUUID } from "crypto";
import { EventEmitter } from "events";
import { WebSocket } from "ws";
var DotsEchoClient = class extends EventEmitter {
  constructor(options) {
    super();
    this.options = options;
    const url = new URL(options.url);
    if (!["ws:", "wss:"].includes(url.protocol) || url.username || url.password) {
      throw new Error("Dots Echo URL must be a WebSocket URL without credentials");
    }
  }
  options;
  socket;
  running = false;
  authenticated = false;
  online = false;
  retry;
  heartbeat;
  rpcSequence = 0;
  requests = /* @__PURE__ */ new Map();
  turns = /* @__PURE__ */ new Map();
  get ready() {
    return this.authenticated && this.online;
  }
  start() {
    if (this.running) return;
    this.running = true;
    this.connect();
  }
  stop() {
    this.running = false;
    clearTimeout(this.retry);
    this.retry = void 0;
    this.socket?.terminate();
    this.disconnected();
  }
  updateOnline(online) {
    const previous = this.ready;
    this.online = online;
    if (previous !== this.ready) this.emit("status", this.ready);
  }
  connect() {
    if (!this.running) return;
    const socket = new WebSocket(this.options.url, { maxPayload: 128 * 1024 });
    this.socket = socket;
    const helloTimeout = setTimeout(() => socket.terminate(), 5e3);
    helloTimeout.unref();
    socket.on("open", () => socket.send(JSON.stringify({
      type: "dots.hello",
      version: 1,
      appId: this.options.appId ?? "dots-asr",
      token: this.options.token
    })));
    socket.on("message", (raw) => {
      if (socket !== this.socket) return;
      try {
        const message = JSON.parse(raw.toString());
        if (message.type === "dots.ready") {
          clearTimeout(helloTimeout);
          this.authenticated = true;
          this.updateOnline(message.workerOnline === true);
          this.emit("connected");
          this.heartbeat = setInterval(() => {
            void this.rpc("status", {}).then((status) => this.updateOnline(status.workerOnline === true)).catch(() => socket.terminate());
          }, 2e3);
          this.heartbeat.unref();
        } else if (message.type === "dots.message") {
          this.turns.get(message.message.requestId)?.(message.message);
        } else if (message.type === "dots.notification") {
          this.emit("notification");
        } else if (typeof message.id === "string") {
          const pending = this.requests.get(message.id);
          if (!pending) return;
          this.requests.delete(message.id);
          clearTimeout(pending.timer);
          if (message.error) pending.reject(new Error(message.error.message || "Dots request failed"));
          else pending.resolve(message.result);
        }
      } catch {
        socket.terminate();
      }
    });
    socket.on("error", () => void 0);
    socket.on("close", () => {
      clearTimeout(helloTimeout);
      if (socket !== this.socket) return;
      this.socket = void 0;
      this.disconnected();
      if (this.running) {
        this.retry = setTimeout(() => this.connect(), this.options.reconnectMs ?? 1e3);
        this.retry.unref();
      }
    });
  }
  disconnected() {
    const wasReady = this.ready;
    this.authenticated = false;
    this.online = false;
    clearInterval(this.heartbeat);
    this.heartbeat = void 0;
    const error = new Error("DOTS CONNECTION LOST // The dot may have received the message; it will not be sent again automatically");
    for (const pending of this.requests.values()) {
      clearTimeout(pending.timer);
      pending.reject(error);
    }
    this.requests.clear();
    for (const finish of [...this.turns.values()]) finish(void 0, error);
    if (wasReady) this.emit("status", false);
  }
  rpc(method, params) {
    const socket = this.socket;
    if (!this.authenticated || socket?.readyState !== WebSocket.OPEN) {
      return Promise.reject(new Error("DOTS BRIDGE IS OFFLINE"));
    }
    const id = `echo-${++this.rpcSequence}`;
    return new Promise((resolve3, reject) => {
      const timer = setTimeout(() => {
        this.requests.delete(id);
        reject(new Error("DOTS REQUEST TIMED OUT // It will not be sent again automatically"));
      }, this.options.rpcTimeoutMs ?? 5e3);
      timer.unref();
      this.requests.set(id, { resolve: resolve3, reject, timer });
      socket.send(JSON.stringify({ id, method, params }), (error) => {
        if (!error) return;
        const pending = this.requests.get(id);
        if (!pending) return;
        this.requests.delete(id);
        clearTimeout(timer);
        reject(error);
      });
    });
  }
  ask(text, signal) {
    if (signal.aborted) return Promise.reject(new DOMException("Aborted", "AbortError"));
    if (!this.ready) return Promise.reject(new Error("DOTS IS OFFLINE // Open the dot window and Dots Bridge Kit in Chrome"));
    const requestId = randomUUID();
    return new Promise((resolve3, reject) => {
      const finish = (message, error) => {
        if (!this.turns.has(requestId)) return;
        if (!error && message?.status !== "completed" && message?.status !== "failed" && message?.status !== "uncertain") return;
        this.turns.delete(requestId);
        clearTimeout(timer);
        signal.removeEventListener("abort", onAbort);
        if (error) reject(error);
        else if (message?.status === "completed" && message.reply?.trim()) resolve3(message.reply);
        else reject(new Error(message?.error || "DOTS returned no reply"));
      };
      const onAbort = () => finish(void 0, new DOMException("Aborted", "AbortError"));
      const timer = setTimeout(
        () => finish(
          void 0,
          new Error("DOTS REPLY TIMED OUT // The dot may still be answering; it will not be sent again automatically")
        ),
        this.options.turnTimeoutMs ?? 18e4
      );
      timer.unref();
      this.turns.set(requestId, finish);
      signal.addEventListener("abort", onAbort, { once: true });
      void this.rpc("message/send", { requestId, text }).then((message) => finish(message)).catch((error) => finish(void 0, error));
    });
  }
  notifications(after) {
    return this.rpc("notification/sync", { after, limit: 100 });
  }
};

// bridge/src/text-voice-service.ts
import { randomUUID as randomUUID3, timingSafeEqual } from "crypto";
import { createServer } from "http";
import { WebSocket as WebSocket2, WebSocketServer } from "ws";

// shared/protocol.ts
var PROTOCOL_VERSION = 16;

// bridge/src/transcript-review.ts
var TranscriptReview = class {
  turnId;
  enabled = false;
  draft;
  begin(turnId, enabled) {
    this.clear();
    this.turnId = turnId;
    this.enabled = enabled;
  }
  finish(draft) {
    if (draft.turnId !== this.turnId) return "stale";
    if (!draft.text.trim()) {
      this.clear();
      return "empty";
    }
    if (!this.enabled) {
      this.clear();
      return "submit";
    }
    this.draft = { ...draft, text: draft.text.trim() };
    return "review";
  }
  take(turnId) {
    if (!Number.isSafeInteger(turnId) || !this.draft || this.draft.turnId !== turnId) throw new Error("No matching ASR draft is awaiting confirmation");
    const draft = this.draft;
    this.clear();
    return draft;
  }
  clear() {
    this.turnId = void 0;
    this.enabled = false;
    this.draft = void 0;
  }
};

// bridge/src/dots-echo-notifications.ts
import { existsSync as existsSync2, mkdirSync, readFileSync as readFileSync2, renameSync, writeFileSync as writeFileSync2 } from "fs";
import { dirname } from "path";
import { randomUUID as randomUUID2 } from "crypto";
var DotsEchoNotifications = class {
  constructor(options) {
    this.options = options;
    if (existsSync2(options.path)) {
      const saved = JSON.parse(readFileSync2(options.path, "utf8"));
      if (!Number.isSafeInteger(saved.cursor) || saved.cursor < 0) throw new Error("Invalid Dots notification cursor");
      this.cursor = saved.cursor;
    }
  }
  options;
  cursor = 0;
  controller;
  running = false;
  wake;
  start() {
    if (this.running) return;
    this.running = true;
    const controller = new AbortController();
    this.controller = controller;
    void this.run(controller.signal);
  }
  stop() {
    this.running = false;
    this.controller?.abort();
    this.poke();
  }
  poke() {
    this.wake?.();
  }
  save(cursor) {
    mkdirSync(dirname(this.options.path), { recursive: true, mode: 448 });
    const temp = `${this.options.path}.${randomUUID2()}.tmp`;
    writeFileSync2(temp, JSON.stringify({ version: 1, cursor }), { mode: 384 });
    renameSync(temp, this.options.path);
    this.cursor = cursor;
  }
  pause(signal) {
    return new Promise((resolve3) => {
      const finish = () => {
        clearTimeout(timer);
        signal.removeEventListener("abort", finish);
        if (this.wake === finish) this.wake = void 0;
        resolve3();
      };
      const timer = setTimeout(finish, this.options.retryMs ?? 1e3);
      timer.unref();
      this.wake = finish;
      signal.addEventListener("abort", finish, { once: true });
      if (signal.aborted) finish();
    });
  }
  async run(signal) {
    while (this.running && !signal.aborted) {
      try {
        if (!this.options.canDeliver()) {
          await this.pause(signal);
          continue;
        }
        const page = await this.options.notifications(this.cursor);
        if (page.gap) this.options.onError?.(new Error("Older dot notifications have expired; delivering the remaining notifications"));
        if (!page.items.length && page.nextCursor > this.cursor) {
          this.save(page.nextCursor);
          continue;
        }
        let delivered = false;
        for (const item of page.items) {
          if (signal.aborted) break;
          if (item.role === "user") {
            this.save(item.sequence);
            delivered = true;
            continue;
          }
          if (!this.options.canDeliver()) break;
          if (!await this.options.deliver(item, signal)) break;
          this.save(item.sequence);
          delivered = true;
        }
        if (delivered) continue;
      } catch (error) {
        if (!signal.aborted) this.options.onError?.(error);
      }
      await this.pause(signal);
    }
  }
};

// bridge/src/text-voice-service.ts
function createTextVoiceService(options) {
  const sessions = /* @__PURE__ */ new Map();
  let activeRecording, asrReady = false, asrAuthorization = "checking";
  let probing;
  const probe = () => probing ??= options.speech.probe().then((status) => {
    asrReady = status.ok;
    asrAuthorization = status.authorization;
  }).catch(() => {
    asrReady = false;
    asrAuthorization = "unavailable";
  }).finally(() => {
    probing = void 0;
  });
  const send = (socket, value) => {
    if (socket.readyState !== WebSocket2.OPEN) return;
    if (socket.bufferedAmount > 8 * 1024 * 1024) {
      socket.close(1013, "slow client");
      return;
    }
    socket.send(JSON.stringify(value));
  };
  const state = (socket, session, phase, message) => {
    session.phase = phase;
    send(socket, { type: "echo.state", turnId: session.turn, phase, ...message ? { message } : {} });
  };
  const snapshot = (socket, session) => send(socket, {
    type: "echo.snapshot",
    snapshot: {
      sessionId: session.id,
      phase: session.phase,
      transcript: session.transcript,
      reply: session.reply,
      config: { dedicatedDots: true, dotsReady: options.dots.ready, transcriptReview: true, asrReady }
    }
  });
  const cancel = async (socket, session, notify = true) => {
    ++session.turn;
    ++session.generation;
    session.abort?.abort();
    session.abort = void 0;
    session.review.clear();
    session.receipt?.displayed(false);
    session.receipt = void 0;
    const recording = session.recording;
    session.recording = void 0;
    if (activeRecording === session) activeRecording = void 0;
    if (recording) await options.speech.cancel(recording).catch(() => {
    });
    session.phase = "idle";
    if (notify) state(socket, session, "idle");
  };
  const fail = (socket, session, turn, message) => {
    if (turn !== session.turn || socket.readyState !== WebSocket2.OPEN) return;
    state(socket, session, "error", message);
    send(socket, { type: "echo.error", turnId: turn, message, recoverable: true });
  };
  const ask = async (socket, session, text) => {
    const turn = session.turn, abort = new AbortController();
    session.abort = abort;
    state(socket, session, "thinking");
    try {
      const reply = await options.dots.ask(text, abort.signal);
      if (abort.signal.aborted || turn !== session.turn) return;
      session.reply = reply;
      send(socket, { type: "echo.reply", turnId: turn, text: reply, final: true });
      send(socket, { type: "echo.done", turnId: turn });
      state(socket, session, "idle");
    } catch (error) {
      if (!abort.signal.aborted) fail(socket, session, turn, error instanceof Error ? error.message : "Dot request failed");
    } finally {
      if (session.abort === abort) session.abort = void 0;
    }
  };
  const command = async (socket, session, message) => {
    switch (message.type) {
      case "echo.voice.start": {
        if (!options.dots.ready) throw new Error("Chrome\u306EDot\u30D6\u30EA\u30C3\u30B8\u3092\u78BA\u8A8D\u3057\u3066\u304F\u3060\u3055\u3044");
        if (!asrReady) throw new Error("\u97F3\u58F0\u8A8D\u8B58\u3092\u78BA\u8A8D\u3057\u3066\u304F\u3060\u3055\u3044: " + asrAuthorization);
        if (activeRecording && activeRecording !== session) throw new Error("\u5225\u306E\u7AEF\u672B\u304C\u9332\u97F3\u4E2D\u3067\u3059");
        if (!["idle", "error"].includes(session.phase)) throw new Error("\u524D\u306E\u5165\u529B\u30FB\u8FD4\u7B54\u3092\u5B8C\u4E86\u307E\u305F\u306F\u4E2D\u6B62\u3057\u3066\u304F\u3060\u3055\u3044");
        const turn = ++session.turn, recording = session.id + ":" + turn;
        session.recording = recording;
        activeRecording = session;
        session.transcript = "";
        session.reply = "";
        session.review.begin(turn, message.reviewTranscript === true);
        try {
          await options.speech.start(recording);
        } catch (error) {
          if (activeRecording === session) activeRecording = void 0;
          session.recording = void 0;
          throw error;
        }
        if (session.turn !== turn) {
          await options.speech.cancel(recording);
          return;
        }
        state(socket, session, "listening");
        return;
      }
      case "echo.voice.stop": {
        if (session.phase !== "listening" || activeRecording !== session || !session.recording) throw new Error("\u9332\u97F3\u306F\u958B\u59CB\u3055\u308C\u3066\u3044\u307E\u305B\u3093");
        const turn = session.turn, recording = session.recording;
        state(socket, session, "transcribing");
        let text;
        try {
          text = (await options.speech.stop(recording)).trim();
        } finally {
          if (activeRecording === session && session.turn === turn) activeRecording = void 0;
        }
        if (session.turn !== turn) return;
        session.recording = void 0;
        session.transcript = text;
        const disposition = session.review.finish({ turnId: turn, text });
        if (disposition === "stale") return;
        send(socket, { type: "echo.transcript", turnId: turn, text, final: true, ...disposition === "review" ? { awaitingConfirmation: true } : {} });
        if (!text) {
          state(socket, session, "idle", "NO SPEECH HEARD FROM G2");
          return;
        }
        if (disposition !== "review") void ask(socket, session, text);
        return;
      }
      case "echo.transcript.submit": {
        if (message.turnId !== session.turn || session.phase !== "transcribing") throw new Error("\u9001\u4FE1\u78BA\u8A8D\u4E2D\u306EASR\u7D50\u679C\u304C\u3042\u308A\u307E\u305B\u3093");
        if (!options.dots.ready) throw new Error("Chrome\u306EDot\u30D6\u30EA\u30C3\u30B8\u3092\u78BA\u8A8D\u3057\u3066\u304F\u3060\u3055\u3044");
        const draft = session.review.take(session.turn);
        void ask(socket, session, draft.text);
        return;
      }
      case "echo.text.submit": {
        const text = typeof message.text === "string" ? message.text.trim() : "";
        if (!text || Array.from(text).length > 12e3) throw new Error("Input must contain 1\u201312000 characters");
        if (!options.dots.ready || !["idle", "error"].includes(session.phase)) throw new Error("Dot is offline or a turn is still active");
        ++session.turn;
        session.transcript = text;
        send(socket, { type: "echo.transcript", turnId: session.turn, text, final: true });
        void ask(socket, session, text);
        return;
      }
      default:
        throw new Error("Unsupported text voice command");
    }
  };
  const wss = new WebSocketServer({ noServer: true, maxPayload: 64 * 1024, perMessageDeflate: false });
  wss.on("connection", (socket) => {
    const session = {
      id: randomUUID3(),
      turn: 0,
      generation: 0,
      phase: "idle",
      transcript: "",
      reply: "",
      authenticated: false,
      review: new TranscriptReview(),
      command: Promise.resolve()
    };
    sessions.set(socket, session);
    const timeout = setTimeout(() => socket.close(4401, "hello required"), 5e3);
    socket.on("message", (raw, binary) => {
      if (binary) {
        if (!session.authenticated || session.phase !== "listening" || activeRecording !== session || !session.recording) return;
        const bytes = Buffer.from(raw);
        if (!bytes.length || bytes.length % 2 || !options.speech.appendPcm(session.recording, bytes)) {
          void cancel(socket, session).then(() => fail(socket, session, session.turn, "\u9332\u97F3\u30C7\u30FC\u30BF\u304C\u4E0A\u9650\u306B\u9054\u3057\u307E\u3057\u305F"));
        }
        return;
      }
      let message;
      try {
        message = JSON.parse(raw.toString());
        if (!message || typeof message !== "object" || Array.isArray(message)) throw new Error();
      } catch {
        socket.close(4400, "invalid JSON");
        return;
      }
      if (!session.authenticated) {
        const actual = Buffer.from(typeof message.token === "string" ? message.token : ""), expected = Buffer.from(options.token);
        if (message.type !== "hello" || message.version !== PROTOCOL_VERSION || message.client !== "dots" || actual.length !== expected.length || !timingSafeEqual(actual, expected)) {
          socket.close(4401, "unauthorized");
          return;
        }
        clearTimeout(timeout);
        session.authenticated = true;
        snapshot(socket, session);
        return;
      }
      if (message.type === "echo.snapshot.request") {
        snapshot(socket, session);
        return;
      }
      if (message.type === "echo.cancel" || message.type === "echo.session.reset") {
        void cancel(socket, session);
        return;
      }
      if (message.type === "echo.notification.displayed") {
        const receipt = session.receipt;
        if (receipt && message.turnId === session.turn && message.notificationId === receipt.id) receipt.displayed(true);
        return;
      }
      const generation = session.generation;
      session.command = session.command.then(async () => {
        if (socket.readyState === WebSocket2.OPEN && session.generation === generation) await command(socket, session, message);
      }).catch((error) => {
        if (session.generation === generation) fail(socket, session, session.turn, error instanceof Error ? error.message : "Text voice command failed");
      });
    });
    socket.on("error", () => {
    });
    socket.once("close", () => {
      clearTimeout(timeout);
      sessions.delete(socket);
      void cancel(socket, session, false);
    });
  });
  const target = () => [...sessions].find(([, session]) => session.authenticated && session.phase === "idle" && !session.recording && !session.receipt);
  const notifications = options.cursorPath && options.dots.notifications ? new DotsEchoNotifications({
    path: options.cursorPath,
    notifications: (after) => options.dots.notifications(after),
    canDeliver: () => !!target(),
    deliver: async (notification, signal) => {
      const entry = target();
      if (!entry) return false;
      const [socket, session] = entry, turn = ++session.turn, id = "dots:" + notification.id;
      const controller = new AbortController();
      session.abort = controller;
      const abort = () => controller.abort();
      signal.addEventListener("abort", abort, { once: true });
      let displayed;
      const displayReceipt = new Promise((resolve3) => {
        displayed = resolve3;
      });
      session.receipt = { id, displayed };
      session.phase = "thinking";
      const timer = setTimeout(() => controller.abort(), 12e4);
      const cancelled = new Promise((resolve3) => controller.signal.addEventListener("abort", () => resolve3(false), { once: true }));
      try {
        const item = { turnId: turn, notificationId: id, content: notification.text, createdAt: notification.receivedAt };
        send(socket, { type: "echo.dots.incoming", ...item });
        send(socket, { type: "echo.notification", ...item });
        const shown = await Promise.race([displayReceipt, cancelled]);
        if (!shown || controller.signal.aborted || session.turn !== turn) return false;
        send(socket, { type: "echo.done", turnId: turn });
        state(socket, session, "idle");
        return socket.readyState === WebSocket2.OPEN;
      } finally {
        clearTimeout(timer);
        signal.removeEventListener("abort", abort);
        if (session.turn === turn) {
          session.receipt = void 0;
          session.abort = void 0;
          session.phase = "idle";
        }
      }
    },
    onError: () => console.error("Dot notification delivery will be retried")
  }) : void 0;
  const server = createServer((request, response) => {
    response.setHeader("Cache-Control", "no-store");
    if (request.method === "GET" && request.url === "/health") {
      response.writeHead(200, { "content-type": "application/json" });
      response.end(JSON.stringify({
        ok: true,
        protocol: PROTOCOL_VERSION,
        dotsReady: options.dots.ready,
        asrReady,
        asrAuthorization,
        clients: [...sessions.values()].filter((s) => s.authenticated).length
      }));
    } else response.writeHead(404).end();
  });
  server.on("upgrade", (request, socket, head) => {
    if (new URL(request.url ?? "/", "http://localhost").pathname !== "/ws") {
      socket.destroy();
      return;
    }
    wss.handleUpgrade(request, socket, head, (peer) => wss.emit("connection", peer));
  });
  const readiness = setInterval(() => {
    void probe().then(() => {
      for (const [socket, session] of sessions) if (session.authenticated) snapshot(socket, session);
    });
  }, 15e3);
  readiness.unref();
  notifications?.start();
  void probe();
  return { server, probe, async close() {
    clearInterval(readiness);
    notifications?.stop();
    await Promise.all([...sessions].map(([socket, session]) => cancel(socket, session, false)));
    for (const socket of sessions.keys()) socket.terminate();
    wss.close();
    server.closeAllConnections();
    if (server.listening) await new Promise((resolve3) => server.close(() => resolve3()));
  } };
}

// bridge/src/text-voice-server.ts
var pairing = JSON.parse(readFileSync3(resolve2(".dots-bridge/pairing.json"), "utf8"));
var port = Number(process.env.DOTS_TEXT_PORT || pairing.ports.text);
var relayPort = Number(process.env.DOTS_RELAY_PORT || pairing.ports.relay);
var dots = new DotsEchoClient({ url: "ws://127.0.0.1:" + relayPort + "/dots/ws", token: pairing.token, appId: "g2-text-voice" });
dots.start();
var service = createTextVoiceService({
  token: pairing.token,
  speech: new AppleSpeechTranscriber(),
  dots,
  cursorPath: resolve2(".dots-bridge/text-voice-notification-cursor.json")
});
service.server.on("error", (error) => {
  console.error(error.message);
  process.exitCode = 1;
  void service.close().finally(() => dots.stop());
});
service.server.listen(port, process.env.DOTS_TEXT_HOST || "127.0.0.1", () => {
  console.log("Dots ASR/text worker ready");
  process.send?.({ type: "ready", kind: "text", port });
});
for (const signal of ["SIGINT", "SIGTERM"]) process.on(signal, () => {
  void service.close().finally(() => {
    dots.stop();
    process.exit(0);
  });
});
