// dots-voice-bridge/src/server.ts
import { randomBytes, randomUUID as randomUUID3 } from "crypto";
import { existsSync as existsSync3, readFileSync as readFileSync2, writeFileSync as writeFileSync2, mkdirSync as mkdirSync3, unlinkSync as unlinkSync2 } from "fs";
import { createServer } from "http";
import { resolve as resolve3 } from "path";
import { WebSocket as WebSocket2, WebSocketServer } from "ws";

// dots-voice-bridge/src/browser-broker.ts
import { randomUUID } from "crypto";
import { WebSocket } from "ws";

// dots-voice-bridge/src/protocol.ts
var VOICE_PROTOCOL = 1;
function secretMatches(expected, actual) {
  if (typeof actual !== "string" || actual.length !== expected.length) return false;
  let difference = 0;
  for (let i = 0; i < expected.length; i++) difference |= expected.charCodeAt(i) ^ actual.charCodeAt(i);
  return difference === 0;
}
function parseSnapshot(value, url) {
  if (!value || typeof value !== "object") throw new Error("Invalid call state");
  const state = value;
  if (state.url !== url || !["idle", "connecting", "active", "unknown"].includes(state.state) || !(state.ownedSession === null || typeof state.ownedSession === "string" && /^[a-zA-Z0-9-]{1,80}$/.test(state.ownedSession)) || !(state.muted === null || typeof state.muted === "boolean")) throw new Error("Invalid call state or wrong dot");
  return { state: state.state, url, ownedSession: state.ownedSession, muted: state.muted };
}

// dots-voice-bridge/src/browser-broker.ts
var BrowserBroker = class {
  constructor(dotUrl, timeoutMs = 2e4) {
    this.dotUrl = dotUrl;
    this.timeoutMs = timeoutMs;
    this.watchdog = setInterval(() => {
      if (!this.worker) return;
      if (Date.now() - this.lastSeen > 12e3) {
        this.onDiagnostic?.("browser-transport-timeout", {});
        this.worker.terminate();
        return;
      }
      if (this.worker.readyState === WebSocket.OPEN) this.worker.ping();
      if (!this.snapshotStale && Date.now() - this.lastSnapshotAt > 12e3) {
        this.snapshotStale = true;
        this.onDiagnostic?.("browser-monitor-stale", {});
        this.onChange?.(void 0, "browser-monitor-stale");
      }
    }, 3e3);
    this.watchdog.unref();
  }
  dotUrl;
  timeoutMs;
  worker;
  pending = /* @__PURE__ */ new Map();
  lastSeen = 0;
  lastSnapshotAt = 0;
  snapshotStale = false;
  watchdog;
  snapshot;
  onChange;
  onDiagnostic;
  get online() {
    return this.worker?.readyState === WebSocket.OPEN && Date.now() - this.lastSeen < 12e3;
  }
  attach(worker) {
    if (this.worker) return false;
    this.worker = worker;
    this.lastSeen = this.lastSnapshotAt = Date.now();
    this.snapshotStale = false;
    this.onDiagnostic?.("browser-worker-connected", {});
    worker.on("pong", () => {
      if (this.worker === worker) this.lastSeen = Date.now();
    });
    worker.on("message", (data, binary) => {
      try {
        if (binary || Buffer.byteLength(data.toString()) > 8e3) throw new Error("Invalid worker frame");
        const message = JSON.parse(data.toString());
        if (message.type === "voice.state") {
          this.snapshot = parseSnapshot(message.snapshot, this.dotUrl);
          this.lastSeen = this.lastSnapshotAt = Date.now();
          this.snapshotStale = false;
          this.onChange?.(this.snapshot, `browser-state-${this.snapshot.state}`);
        } else if (message.type === "voice.result") {
          const item = this.pending.get(message.id);
          if (!item) return;
          this.pending.delete(message.id);
          clearTimeout(item.timer);
          this.lastSeen = Date.now();
          if (typeof message.error === "string") item.reject(new Error(message.error.slice(0, 1e3)));
          else {
            try {
              this.snapshot = parseSnapshot(message.snapshot, this.dotUrl);
              this.lastSnapshotAt = Date.now();
              this.snapshotStale = false;
              item.resolve(this.snapshot);
              this.onChange?.(this.snapshot, `browser-state-${this.snapshot.state}`);
            } catch (error) {
              item.reject(error);
              throw error;
            }
          }
        } else throw new Error("Unsupported worker message");
      } catch {
        this.onDiagnostic?.("browser-invalid-frame", {});
        worker.close(4400, "Invalid dot worker response");
      }
    });
    worker.on("error", () => worker.terminate());
    worker.once("close", (code) => {
      if (this.worker !== worker) return;
      this.worker = void 0;
      this.snapshot = void 0;
      for (const item of this.pending.values()) {
        clearTimeout(item.timer);
        item.reject(new Error("Dot browser disconnected"));
      }
      this.pending.clear();
      this.onDiagnostic?.("browser-worker-closed", { closeCode: code });
      this.onChange?.(void 0, "browser-disconnected");
    });
    return true;
  }
  command(action, sessionId) {
    if (!this.online || !this.worker) return Promise.reject(new Error("Dot browser is offline. Reload Dots Bridge Kit and the existing dot page."));
    if (this.pending.size >= 4) return Promise.reject(new Error("Too many pending call commands"));
    const id = randomUUID(), worker = this.worker;
    return new Promise((resolve4, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(id);
        this.onDiagnostic?.("browser-command-timeout", { stage: action });
        reject(new Error(`Dot ${action} confirmation timed out; command was not replayed`));
      }, this.timeoutMs);
      this.pending.set(id, { resolve: resolve4, reject, timer });
      worker.send(JSON.stringify({ type: "voice.command", id, action, sessionId, url: this.dotUrl }), (error) => {
        if (error && this.pending.delete(id)) {
          clearTimeout(timer);
          reject(error);
        }
      });
    });
  }
  close() {
    clearInterval(this.watchdog);
    this.worker?.terminate();
    for (const item of this.pending.values()) {
      clearTimeout(item.timer);
      item.reject(new Error("Voice bridge shutting down"));
    }
    this.pending.clear();
  }
};

// dots-voice-bridge/src/native-audio.ts
import { execFile as execFileCallback, spawn } from "child_process";
import { existsSync, readFileSync, writeFileSync, unlinkSync, renameSync, mkdirSync } from "fs";
import { dirname, resolve } from "path";
import { promisify } from "util";
var execFile = promisify(execFileCallback);
var NativeAudioError = class extends Error {
  constructor(message, code, stage, exitCode = null, signal = null) {
    super(message);
    this.code = code;
    this.stage = stage;
    this.exitCode = exitCode;
    this.signal = signal;
  }
  code;
  stage;
  exitCode;
  signal;
};
function nativeFailureDetails(error) {
  return error instanceof NativeAudioError ? { errorCode: error.code, stage: error.stage, exitCode: error.exitCode, signal: error.signal } : { errorCode: "capture-unknown", stage: "capture" };
}
var NativeAudioRoute = class {
  constructor(root2) {
    this.root = root2;
    this.journalPath = resolve(root2, ".state/audio-route.json");
    this.lockPath = resolve(root2, "../.dots-bridge/dots-voice-audio.lock");
    this.deviceTool = resolve(root2, "dist/dots-audio-device");
    this.captureTool = resolve(root2, "dist/DotsVoiceAudioCapture.app/Contents/MacOS/DotsVoiceAudioCapture");
    if (existsSync(this.journalPath)) {
      const value = JSON.parse(readFileSync(this.journalPath, "utf8"));
      if (typeof value.previousInput !== "string" || !value.previousInput) throw new Error("Invalid saved audio route");
      this.previousInput = value.previousInput;
    }
  }
  root;
  capture;
  previousInput;
  lockOwned = false;
  buffer = Buffer.alloc(0);
  droppedInputBytes = 0;
  onFailure;
  onDiagnostic;
  journalPath;
  lockPath;
  deviceTool;
  captureTool;
  get heldInput() {
    return Boolean(this.previousInput);
  }
  async device(...args) {
    return (await execFile(this.deviceTool, args, { timeout: 5e3 })).stdout.trim();
  }
  acquireLock() {
    mkdirSync(dirname(this.lockPath), { recursive: true, mode: 448 });
    if (existsSync(this.lockPath)) {
      const pid = Number(readFileSync(this.lockPath, "utf8"));
      if (!Number.isSafeInteger(pid) || pid < 1) throw new Error("Invalid audio route lock");
      try {
        process.kill(pid, 0);
        throw new Error("Another Dots audio route is running");
      } catch (error) {
        if (error.code !== "ESRCH") throw error;
      }
      unlinkSync(this.lockPath);
    }
    writeFileSync(this.lockPath, String(process.pid), { mode: 384, flag: "wx" });
    this.lockOwned = true;
  }
  async prepare(onAudio, signal) {
    if (process.platform !== "darwin") throw new Error("Dots audio routing currently requires macOS");
    if (this.previousInput) throw new Error("Confirm the previous call ended before reopening its audio route");
    if (!existsSync(this.deviceTool) || !existsSync(this.captureTool)) throw new Error("Build Dots native audio helpers first: npm run build:dots-voice:native");
    signal.throwIfAborted();
    this.acquireLock();
    this.previousInput = await this.device("current-input");
    if (!this.previousInput) throw new Error("Could not identify the current microphone");
    mkdirSync(dirname(this.journalPath), { recursive: true, mode: 448 });
    const temporary = `${this.journalPath}.tmp`;
    writeFileSync(temporary, JSON.stringify({ previousInput: this.previousInput }), { mode: 384 });
    renameSync(temporary, this.journalPath);
    if (this.previousInput !== "BlackHole2ch_UID") await this.device("set-input", "BlackHole 2ch");
    signal.throwIfAborted();
    await this.startCapture(onAudio, signal);
  }
  /** Restore only the audio helper, retaining the call, input route and lock. */
  async restart(onAudio, signal) {
    signal.throwIfAborted();
    if (!this.previousInput || !this.lockOwned) throw new NativeAudioError("The saved audio route is unavailable", "capture-route-unavailable", "restart");
    await this.stopCapture();
    signal.throwIfAborted();
    if (await this.device("current-input") !== "BlackHole2ch_UID") throw new NativeAudioError("The input device changed during the call", "capture-route-changed", "restart");
    signal.throwIfAborted();
    await this.startCapture(onAudio, signal);
  }
  async startCapture(onAudio, signal) {
    this.buffer = Buffer.alloc(0);
    this.droppedInputBytes = 0;
    const captureArgs = process.env.DOTS_AUDIO_CAPTURE_MODE === "process-tap" ? ["--process-tap"] : [];
    const child = spawn(this.captureTool, captureArgs, { stdio: ["pipe", "pipe", "pipe"] });
    this.capture = child;
    let failed = false;
    const failure = (error) => {
      if (!failed && this.capture === child) {
        failed = true;
        this.onFailure?.(error);
      }
    };
    child.stdin.on("error", (error) => failure(new NativeAudioError(error.message, "capture-stdin-failed", "stdin")));
    await new Promise((resolveReady, reject) => {
      let ready = false, diagnostic = "", diagnosticLine = "";
      const done = (error) => {
        clearTimeout(timer);
        signal.removeEventListener("abort", cancel);
        if (ready) return;
        ready = true;
        error ? reject(error) : resolveReady();
      };
      const cancel = () => done(new NativeAudioError("Audio preparation cancelled", "capture-aborted", "startup"));
      const timer = setTimeout(() => done(new NativeAudioError("Allow Screen & System Audio Recording for Dots Voice Audio Capture, then retry", "capture-ready-timeout", "startup")), 2e4);
      signal.addEventListener("abort", cancel, { once: true });
      child.stderr.on("data", (chunk) => {
        diagnostic = (diagnostic + chunk.toString()).slice(-2e3);
        diagnosticLine += chunk.toString();
        const lines = diagnosticLine.split("\n");
        diagnosticLine = lines.pop().slice(-2e3);
        for (const line of lines) {
          const match = /input-overflow-recovered droppedBytes=(\d+) bufferedBytes=(\d+)/.exec(line);
          if (match && this.capture === child) this.onDiagnostic?.("native-input-overflow-recovered", { droppedBytes: Number(match[1]), bufferedBytes: Number(match[2]) });
        }
        if (diagnostic.includes("[dots-voice-capture] ready:")) done();
      });
      child.stdout.on("data", (chunk) => {
        if (this.capture !== child) return;
        this.buffer = Buffer.concat([this.buffer, chunk]);
        const bytes = 48e3 * 2 * 2 * 0.04;
        while (this.buffer.length >= bytes) {
          const frame = Buffer.from(this.buffer.subarray(0, bytes));
          this.buffer = this.buffer.subarray(bytes);
          onAudio(frame);
        }
      });
      child.once("error", (error) => done(new NativeAudioError(error.message, "capture-spawn-failed", "startup")));
      child.once("exit", (code, exitSignal) => {
        const isCurrent = this.capture === child;
        const errorCode = diagnostic.includes("input overflow") ? "capture-input-overflow" : diagnostic.includes("capture stopped:") ? "capture-stream-stopped" : "capture-process-exited";
        const error = new NativeAudioError(diagnostic.trim() || "Dots audio capture stopped", errorCode, "exit", code, exitSignal);
        if (!ready) done(error);
        else if (isCurrent) failure(error);
        if (isCurrent) this.capture = void 0;
      });
    });
    if (signal.aborted || this.capture !== child || child.exitCode !== null) throw new NativeAudioError("Audio capture did not remain ready", "capture-not-running", "startup");
  }
  append(pcm) {
    const input = this.capture?.stdin;
    if (!input?.writable) throw new Error("Native audio input is unavailable");
    if (input.writableLength + pcm.length > 16e3) {
      if (!this.droppedInputBytes) this.onDiagnostic?.("native-input-congested", { bufferedBytes: input.writableLength, droppedBytes: pcm.length });
      this.droppedInputBytes += pcm.length;
      return false;
    }
    if (this.droppedInputBytes) {
      this.onDiagnostic?.("native-input-recovered", { bufferedBytes: input.writableLength, droppedBytes: this.droppedInputBytes });
      this.droppedInputBytes = 0;
    }
    input.write(pcm);
    return true;
  }
  async stopCapture() {
    const child = this.capture;
    this.capture = void 0;
    this.buffer = Buffer.alloc(0);
    if (child && child.exitCode === null && child.signalCode === null) await new Promise((resolveExit) => {
      const timer = setTimeout(() => {
        child.kill("SIGKILL");
        resolveExit();
      }, 1e3);
      child.once("exit", () => {
        clearTimeout(timer);
        resolveExit();
      });
      child.kill("SIGTERM");
    });
  }
  async stop(restoreInput) {
    await this.stopCapture();
    if (restoreInput && this.previousInput) {
      const current = await this.device("current-input");
      if (current === "BlackHole2ch_UID" && current !== this.previousInput) await this.device("set-input", this.previousInput);
      this.previousInput = void 0;
      if (existsSync(this.journalPath)) unlinkSync(this.journalPath);
    }
    this.releaseLock();
  }
  releaseLock() {
    if (this.lockOwned && existsSync(this.lockPath) && readFileSync(this.lockPath, "utf8") === String(process.pid)) unlinkSync(this.lockPath);
    this.lockOwned = false;
  }
};

// dots-voice-bridge/src/linux-audio.ts
import { spawn as spawn2 } from "child_process";
var LinuxAudioRoute = class {
  capture;
  playback;
  held = false;
  active = false;
  buffer = Buffer.alloc(0);
  onFailure;
  onDiagnostic;
  get heldInput() {
    return this.held;
  }
  async prepare(onAudio, signal) {
    signal.throwIfAborted();
    if (this.held) throw new Error("Confirm the previous call ended before reopening audio");
    this.held = true;
    const capture = spawn2("/usr/bin/parec", ["--raw", "--format=s16le", "--rate=48000", "--channels=2", "--device=bogdan_output.monitor", "--latency-msec=40"]);
    const playback = spawn2("/usr/bin/paplay", ["--raw", "--format=s16le", "--rate=16000", "--channels=1", "--device=bogdan_input", "--latency-msec=40"]);
    this.capture = capture;
    this.playback = playback;
    this.active = true;
    let reported = false;
    const failure = () => {
      if (this.active && this.capture === capture && !reported) {
        reported = true;
        this.onFailure?.(new Error("Linux audio stream stopped"));
      }
    };
    for (const child of [capture, playback]) {
      child.stderr.resume();
      child.stdout.on("error", failure);
      child.stdin.on("error", failure);
    }
    playback.stdout.resume();
    try {
      await new Promise((ready, reject) => {
        let settled = false;
        const done = (error) => {
          if (settled) return;
          settled = true;
          clearTimeout(timer);
          signal.removeEventListener("abort", abort);
          error ? reject(error) : ready();
        };
        const abort = () => done(new Error("Linux audio preparation cancelled"));
        const timer = setTimeout(() => done(new Error("Linux audio readiness timed out")), 8e3);
        signal.addEventListener("abort", abort, { once: true });
        for (const child of [capture, playback]) {
          child.once("error", () => {
            done(new Error("Linux audio process could not start"));
            failure();
          });
          child.once("exit", () => {
            done(new Error("Linux audio process exited"));
            failure();
          });
        }
        capture.stdout.on("data", (chunk) => {
          if (!this.active || this.capture !== capture) return;
          this.buffer = Buffer.concat([this.buffer, chunk]);
          while (this.buffer.length >= 7680) {
            const frame = Buffer.from(this.buffer.subarray(0, 7680));
            this.buffer = this.buffer.subarray(7680);
            done();
            onAudio(frame);
          }
        });
        if (signal.aborted) abort();
      });
      signal.throwIfAborted();
      if ([capture, playback].some((child) => child.exitCode !== null || child.signalCode !== null)) throw new Error("Linux audio did not remain ready");
    } catch (error) {
      await this.stop(false);
      throw error;
    }
  }
  append(pcm) {
    const input = this.playback?.stdin;
    if (!input?.writable) throw new Error("Linux microphone input is unavailable");
    if (input.writableLength + pcm.length > 16e3) return false;
    input.write(pcm);
    return true;
  }
  async stop(confirmedIdle) {
    this.active = false;
    this.buffer = Buffer.alloc(0);
    const stopped = await Promise.allSettled(["capture", "playback"].map(async (kind) => {
      const child = this[kind];
      if (!child) return;
      if (child.exitCode === null && child.signalCode === null) await new Promise((resolve4, reject) => {
        const exited = () => {
          clearTimeout(kill);
          clearTimeout(deadline);
          resolve4();
        };
        const kill = setTimeout(() => child.kill("SIGKILL"), 1e3);
        const deadline = setTimeout(() => {
          clearTimeout(kill);
          child.off("exit", exited);
          reject(new Error("Linux audio did not stop"));
        }, 3e3);
        child.once("exit", exited);
        child.kill("SIGTERM");
      });
      if (this[kind] === child) this[kind] = void 0;
    }));
    const failure = stopped.find((result) => result.status === "rejected");
    if (failure?.status === "rejected") throw failure.reason;
    if (confirmedIdle) this.held = false;
  }
};

// dots-voice-bridge/src/live-audio-output.ts
var OUTPUT_QUEUE_MS = 200;
var RESUME_QUEUE_MS = 40;
var METADATA_ALLOWANCE = 512;
function monoPcm16(pcm, channels) {
  if (channels === 1) return pcm;
  if (channels !== 2 || pcm.length % 4) throw new Error("Invalid stereo PCM");
  const mono = Buffer.allocUnsafe(pcm.length / 2);
  for (let i = 0; i < mono.length; i += 2) mono.writeInt16LE(Math.round((pcm.readInt16LE(i * 2) + pcm.readInt16LE(i * 2 + 2)) / 2), i);
  return mono;
}
var LiveAudioOutput = class {
  constructor(reset, record) {
    this.reset = reset;
    this.record = record;
  }
  reset;
  record;
  gaps = /* @__PURE__ */ new WeakMap();
  send(socket, pcm, packet) {
    if (socket.readyState !== 1) return false;
    const bytes = monoPcm16(pcm, packet.channels);
    const bytesPerSecond = packet.sampleRate * 2;
    const limit = Math.max(bytes.length, Math.ceil(bytesPerSecond * OUTPUT_QUEUE_MS / 1e3)) + METADATA_ALLOWANCE;
    let gap = this.gaps.get(socket);
    if (socket.bufferedAmount + bytes.length > limit || gap && socket.bufferedAmount > bytesPerSecond * RESUME_QUEUE_MS / 1e3) {
      if (!gap) {
        gap = { droppedBytes: 0, droppedFrames: 0 };
        this.gaps.set(socket, gap);
        this.record("client-output-congested", { bufferedBytes: socket.bufferedAmount, queueLimitMs: OUTPUT_QUEUE_MS });
      }
      gap.droppedBytes += bytes.length;
      gap.droppedFrames++;
      return false;
    }
    try {
      let streamId = packet.streamId;
      if (gap) {
        streamId = this.reset();
        this.record("client-output-recovered", { bufferedBytes: socket.bufferedAmount, ...gap });
        this.gaps.delete(socket);
      }
      socket.send(JSON.stringify({
        type: "audio.chunk",
        streamId,
        route: packet.route,
        format: "pcm_s16le",
        sampleRate: packet.sampleRate,
        channels: 1,
        byteLength: bytes.length
      }));
      socket.send(bytes);
      return true;
    } catch {
      this.record("client-output-send-failed", { bufferedBytes: socket.bufferedAmount });
      return false;
    }
  }
};

// dots-voice-bridge/src/session.ts
import { randomUUID as randomUUID2 } from "crypto";
var CALL_RECOVERY_GRACE_MS = 6e4;
var VoiceSession = class {
  constructor(options) {
    this.options = options;
    this.sessionId = options.recoveredSession;
    if (options.audio.heldInput || options.recoveredSession) this.phase = "needs-stop";
  }
  options;
  phase = "idle";
  sessionId;
  owner;
  inputEnabled = false;
  route = "original";
  streamId = randomUUID2();
  inputBytes = 0;
  outputBytes = 0;
  controller;
  queue = Promise.resolve();
  callAttempted = false;
  ownerResumeKey;
  clientRecoveryUntil = 0;
  browserRecoveryUntil = 0;
  audioRecoveryUntil = 0;
  audioRecoveryTimer;
  audioRecoveryAbort;
  audioRecoveryTask;
  audioFailureGeneration = 0;
  clientRecoveryTimer;
  browserRecoveryTimer;
  browserProbeTimer;
  browserProbeRunning = false;
  lastEnd;
  get status() {
    const deadline = Math.min(...[this.browserRecoveryUntil, this.clientRecoveryUntil, this.audioRecoveryUntil].filter(Boolean));
    return {
      phase: this.phase,
      sessionId: this.sessionId ?? null,
      owner: this.owner ?? null,
      inputEnabled: this.inputEnabled,
      route: this.route,
      streamId: this.streamId,
      browserOnline: this.options.browser.online,
      inputHeld: this.options.audio.heldInput,
      inputBytes: this.inputBytes,
      outputBytes: this.outputBytes,
      recovery: {
        browser: !!this.browserRecoveryUntil,
        client: !!this.clientRecoveryUntil,
        audio: !!this.audioRecoveryUntil,
        deadline: Number.isFinite(deadline) ? deadline : null
      },
      lastEnd: this.lastEnd ?? null
    };
  }
  serial(work) {
    const next = this.queue.then(work);
    this.queue = next.catch(() => {
    });
    return next;
  }
  start(owner, resumeKey) {
    if (this.phase !== "idle") return Promise.reject(new Error("A call is already active or requires confirmed cleanup"));
    this.phase = "starting";
    this.owner = owner;
    this.sessionId = randomUUID2();
    this.ownerResumeKey = resumeKey;
    this.record("call-starting");
    this.controller = new AbortController();
    this.callAttempted = false;
    this.publish();
    return this.serial(async () => {
      const signal = this.controller.signal;
      try {
        let before = await this.options.browser.command("status");
        signal.throwIfAborted();
        if (before.state === "unknown" && !before.ownedSession) {
          before = await this.options.browser.command("prepare");
          signal.throwIfAborted();
        }
        if (before.state !== "idle" || before.ownedSession) throw new Error("End the existing Dots call before starting a bridge call");
        signal.throwIfAborted();
        this.inputBytes = 0;
        this.outputBytes = 0;
        await this.options.audio.prepare((pcm) => this.sourceAudio(pcm), signal);
        signal.throwIfAborted();
        this.options.saveRecovery(this.sessionId);
        this.callAttempted = true;
        const after = await this.options.browser.command("start", this.sessionId);
        if (after.state !== "active" || after.ownedSession !== this.sessionId || after.muted !== false) throw new Error("Dot call readiness or microphone state could not be confirmed");
        signal.throwIfAborted();
        this.phase = "active";
        this.inputEnabled = false;
        this.resetOutput("session-start");
        this.publish();
        this.record("call-started");
        return this.status;
      } catch (error) {
        this.record("call-start-failed");
        await this.cleanup("start-failed");
        throw error;
      }
    });
  }
  stop(owner, reason = "client-request") {
    if (owner && this.owner && owner !== this.owner) return Promise.reject(new Error("Another client owns this call"));
    this.inputEnabled = false;
    if (reason !== "dots-ended") {
      this.controller?.abort();
      this.audioRecoveryAbort?.abort();
    }
    return this.serial(async () => {
      if (this.phase !== "idle" || this.options.audio.heldInput) {
        this.record("call-stop-requested", { reason });
        await this.cleanup(reason);
      }
      return this.status;
    });
  }
  setInput(owner, enabled) {
    if (this.phase !== "active" || owner !== this.owner) throw new Error("This client has no active call");
    if (enabled && (this.clientRecoveryUntil || this.browserRecoveryUntil || this.audioRecoveryUntil)) throw new Error("Call connection is recovering; release PTT and try again after recovery");
    if (enabled && !this.inputEnabled) {
      this.resetOutput("input-start");
    }
    this.inputEnabled = enabled;
    this.publish();
    return this.status;
  }
  append(owner, pcm) {
    if (this.phase !== "active" || owner !== this.owner || !this.inputEnabled) return;
    if (pcm.length === 0 || pcm.length % 2 || pcm.length > 6400) throw new Error("Input must be at most 200ms of 16kHz mono PCM16");
    if (this.options.audio.append(pcm) !== false) this.inputBytes += pcm.length;
  }
  resetForOutputGap() {
    this.resetOutput("output-backpressure");
    this.publish();
    return this.streamId;
  }
  audioFailed(error) {
    if (this.phase === "starting") {
      this.controller?.abort();
      return;
    }
    if (this.phase !== "active") return;
    this.audioFailureGeneration++;
    if (this.audioRecoveryUntil) return;
    this.inputEnabled = false;
    this.audioRecoveryUntil = Date.now() + CALL_RECOVERY_GRACE_MS;
    this.record("native-audio-recovery-started", { graceMs: CALL_RECOVERY_GRACE_MS, ...nativeFailureDetails(error) });
    this.options.emit({ type: "voice.notice", message: "Mac\u306E\u97F3\u58F0\u51E6\u7406\u3092\u5FA9\u65E7\u3057\u3066\u3044\u307E\u3059\u3002\u901A\u8A71\u306F\u7DAD\u6301\u3057\u3001\u30DE\u30A4\u30AF\u5165\u529B\u3092\u4E00\u6642\u505C\u6B62\u3057\u3066\u3044\u307E\u3059" });
    this.publish();
    const abort = new AbortController();
    this.audioRecoveryAbort = abort;
    this.audioRecoveryTimer = setTimeout(() => {
      if (this.audioRecoveryUntil && this.phase === "active") void this.stop(void 0, "native-audio-recovery-timeout").catch(() => {
      });
    }, CALL_RECOVERY_GRACE_MS);
    this.audioRecoveryTimer.unref();
    const task = this.recoverAudio(this.sessionId, abort.signal);
    this.audioRecoveryTask = task;
    void task.finally(() => {
      if (this.audioRecoveryTask === task) this.audioRecoveryTask = void 0;
    });
  }
  async recoverAudio(id, signal) {
    for (let attempt = 1; attempt <= 3; attempt++) {
      if (attempt > 1) await new Promise((resolve4) => {
        const finish = () => {
          clearTimeout(timer);
          signal.removeEventListener("abort", finish);
          resolve4();
        };
        const timer = setTimeout(finish, attempt === 2 ? 1e3 : 3e3);
        signal.addEventListener("abort", finish, { once: true });
        if (signal.aborted) finish();
      });
      if (signal.aborted || this.phase !== "active" || id !== this.sessionId) return;
      try {
        if (!this.options.audio.restart) throw new Error("Audio recovery is unavailable");
        this.record("native-audio-restart-attempt", { attempt });
        const generation = this.audioFailureGeneration;
        await this.options.audio.restart((pcm) => this.sourceAudio(pcm), signal);
        if (signal.aborted || this.phase !== "active" || id !== this.sessionId) return;
        if (generation !== this.audioFailureGeneration) throw new Error("Replacement audio helper failed before recovery completed");
        this.clearAudioRecovery(false);
        this.resetOutput("audio-recovered");
        this.record("native-audio-recovered", { attempt });
        this.publish();
        this.options.emit({ type: "voice.notice", message: "Mac\u306E\u97F3\u58F0\u304C\u5FA9\u65E7\u3057\u307E\u3057\u305F\u3002\u540C\u3058\u901A\u8A71\u3092\u7D9A\u3051\u3089\u308C\u307E\u3059\u3002\u3082\u3046\u4E00\u5EA6\u9577\u62BC\u3057\u3067\u8A71\u3057\u3066\u304F\u3060\u3055\u3044" });
        return;
      } catch (error) {
        if (signal.aborted) return;
        this.record("native-audio-restart-failed", { attempt, ...nativeFailureDetails(error) });
      }
    }
    this.options.emit({ type: "voice.notice", message: "Mac\u306E\u97F3\u58F0\u5FA9\u65E7\u3092\u5F85\u3063\u3066\u3044\u307E\u3059\u3002\u901A\u8A71\u306F\u7DAD\u6301\u3057\u307E\u3059\u304C\u300160\u79D2\u4EE5\u5185\u306B\u623B\u3089\u306A\u3044\u5834\u5408\u306F\u7D42\u4E86\u3057\u307E\u3059" });
  }
  clearAudioRecovery(cancel = true) {
    if (cancel) this.audioRecoveryAbort?.abort();
    clearTimeout(this.audioRecoveryTimer);
    this.audioRecoveryTimer = void 0;
    this.audioRecoveryUntil = 0;
    this.audioRecoveryAbort = void 0;
  }
  clientDisconnected(owner) {
    if (owner !== this.owner || !["active", "starting"].includes(this.phase) || this.clientRecoveryUntil) return;
    this.inputEnabled = false;
    this.clientRecoveryUntil = Date.now() + CALL_RECOVERY_GRACE_MS;
    this.record("client-recovery-started", { reason: "client-connection-lost", graceMs: CALL_RECOVERY_GRACE_MS });
    this.clientRecoveryTimer = setTimeout(() => {
      this.clientRecoveryTimer = void 0;
      if (this.owner === owner && this.clientRecoveryUntil && ["active", "starting"].includes(this.phase)) void this.stop(void 0, "client-recovery-timeout").catch(() => {
      });
    }, CALL_RECOVERY_GRACE_MS);
    this.clientRecoveryTimer.unref();
    this.publish();
  }
  resumeClient(owner, key) {
    if (!this.clientRecoveryUntil || Date.now() >= this.clientRecoveryUntil || !this.ownerResumeKey || !secretMatches(this.ownerResumeKey, key) || !["active", "starting"].includes(this.phase)) return false;
    this.owner = owner;
    this.clientRecoveryUntil = 0;
    clearTimeout(this.clientRecoveryTimer);
    this.clientRecoveryTimer = void 0;
    if (this.phase === "active") this.resetOutput("receiver-resume");
    this.record("client-recovered");
    this.publish();
    return true;
  }
  pauseInput(reason) {
    this.inputEnabled = false;
    this.record("input-paused", { reason });
    this.publish();
  }
  browserChanged(snapshot, reason = "browser-state-uncertain") {
    if (this.phase !== "active") return;
    if (snapshot?.state === "active" && snapshot.ownedSession === this.sessionId) {
      if (this.browserRecoveryUntil) {
        this.clearBrowserRecovery();
        this.record("browser-recovered");
        this.publish();
      }
      return;
    }
    this.inputEnabled = false;
    if (!this.browserRecoveryUntil) {
      this.browserRecoveryUntil = Date.now() + CALL_RECOVERY_GRACE_MS;
      this.record("browser-recovery-started", { reason, browserState: snapshot?.state ?? "offline", graceMs: CALL_RECOVERY_GRACE_MS });
      this.browserRecoveryTimer = setTimeout(() => {
        this.browserRecoveryTimer = void 0;
        if (this.phase === "active" && this.browserRecoveryUntil) void this.stop(void 0, "browser-recovery-timeout").catch(() => {
        });
      }, CALL_RECOVERY_GRACE_MS);
      this.browserRecoveryTimer.unref();
      this.publish();
    }
    this.scheduleBrowserProbe();
  }
  scheduleBrowserProbe() {
    if (this.browserProbeTimer || this.browserProbeRunning || !this.browserRecoveryUntil || this.phase !== "active") return;
    this.browserProbeTimer = setTimeout(() => {
      this.browserProbeTimer = void 0;
      void this.probeBrowser();
    }, 2e3);
    this.browserProbeTimer.unref();
  }
  async probeBrowser() {
    if (!this.browserRecoveryUntil || this.phase !== "active") return;
    this.browserProbeRunning = true;
    const id = this.sessionId;
    try {
      if (!this.options.browser.online) return;
      const snapshot = await this.options.browser.command("status");
      if (this.phase !== "active" || id !== this.sessionId || !this.browserRecoveryUntil) return;
      if (snapshot.state === "active" && snapshot.ownedSession === id) this.browserChanged(snapshot);
      else if (snapshot.state === "idle" && (!snapshot.ownedSession || snapshot.ownedSession === id)) await this.stop(void 0, "dots-ended");
    } catch {
      this.record("browser-recheck-failed");
    } finally {
      this.browserProbeRunning = false;
      this.scheduleBrowserProbe();
    }
  }
  clearBrowserRecovery() {
    clearTimeout(this.browserRecoveryTimer);
    clearTimeout(this.browserProbeTimer);
    this.browserRecoveryTimer = this.browserProbeTimer = void 0;
    this.browserRecoveryUntil = 0;
  }
  clearRecovery() {
    this.clearBrowserRecovery();
    clearTimeout(this.clientRecoveryTimer);
    this.clientRecoveryTimer = void 0;
    this.clientRecoveryUntil = 0;
    this.clearAudioRecovery();
  }
  record(event, detail = {}) {
    this.options.record?.(event, {
      phase: this.phase,
      sessionId: this.sessionId,
      clientId: this.owner,
      browserOnline: this.options.browser.online,
      inputBytes: this.inputBytes,
      outputBytes: this.outputBytes,
      ...detail
    });
  }
  sourceAudio(pcm) {
    if (this.phase !== "active") return;
    this.output(pcm, 48e3, 2);
  }
  output(pcm, rate, channels) {
    this.outputBytes += pcm.length;
    this.options.output(pcm, rate, channels, this.streamId);
  }
  resetOutput(reason) {
    this.streamId = randomUUID2();
    this.options.emit({ type: "audio.reset", streamId: this.streamId, reason });
  }
  publish() {
    this.options.emit({ type: "voice.state", ...this.status });
  }
  async cleanup(reason) {
    if (reason !== "dots-ended") {
      this.phase = "stopping";
      this.inputEnabled = false;
      this.publish();
    }
    let confirmedIdle = !this.callAttempted && !this.options.recoveredSession;
    try {
      const status = await this.options.browser.command("status");
      if (reason === "dots-ended" && status.state !== "idle") {
        this.phase = "active";
        this.record("browser-idle-not-confirmed", { browserState: status.state });
        this.browserChanged(status);
        this.publish();
        return;
      }
      if (status.state === "idle" && (!status.ownedSession || status.ownedSession === this.sessionId)) {
        if (status.ownedSession && this.sessionId) {
          this.record("browser-marker-release", { reason });
          await this.options.browser.command("stop", this.sessionId);
        }
        confirmedIdle = true;
      } else if (this.sessionId && status.ownedSession === this.sessionId) {
        this.record("browser-hangup-dispatched", { reason });
        confirmedIdle = (await this.options.browser.command("stop", this.sessionId)).state === "idle";
      }
    } catch (error) {
      if (reason === "dots-ended") {
        this.phase = "active";
        this.record("browser-idle-recheck-failed");
        this.scheduleBrowserProbe();
        this.publish();
        return;
      }
      this.record("call-end-unconfirmed", { reason });
      this.options.emit({ type: "voice.notice", message: `\u901A\u8A71\u306E\u7D42\u4E86\u78BA\u8A8D\u5F85\u3061\u3067\u3059: ${error.message}` });
    }
    this.phase = "stopping";
    this.inputEnabled = false;
    this.publish();
    this.audioRecoveryAbort?.abort();
    await this.audioRecoveryTask;
    try {
      await this.options.audio.stop(confirmedIdle);
    } catch (error) {
      confirmedIdle = false;
      this.options.emit({ type: "voice.notice", message: `\u97F3\u58F0\u5165\u529B\u306E\u5FA9\u5143\u3092\u78BA\u8A8D\u3067\u304D\u307E\u305B\u3093: ${error.message}` });
    }
    this.phase = confirmedIdle && !this.options.audio.heldInput ? "idle" : "needs-stop";
    this.clearRecovery();
    this.lastEnd = { reason, at: Date.now() };
    this.record("call-ended", { reason });
    if (this.phase === "idle") {
      this.options.saveRecovery(null);
      this.options.recoveredSession = void 0;
      this.sessionId = void 0;
      this.callAttempted = false;
    }
    this.owner = void 0;
    this.ownerResumeKey = void 0;
    this.resetOutput("session-stop");
    this.publish();
  }
};

// scripts/dots-voice-events.mjs
import { appendFileSync, chmodSync, existsSync as existsSync2, mkdirSync as mkdirSync2, renameSync as renameSync2, statSync } from "fs";
import { dirname as dirname2, resolve as resolve2 } from "path";
import { fileURLToPath } from "url";
var defaultPath = resolve2(dirname2(fileURLToPath(import.meta.url)), "../.dots-bridge/dots-voice-events.jsonl");
var fields = /* @__PURE__ */ new Set(["reason", "phase", "sessionId", "clientId", "browserState", "browserOnline", "closeCode", "graceMs", "bufferedBytes", "inputBytes", "outputBytes", "stage", "errorCode", "observedAt", "exitCode", "signal", "attempt", "droppedBytes", "droppedFrames", "queueLimitMs"]);
function createVoiceEventRecorder(path = defaultPath) {
  return (event, detail = {}) => {
    try {
      const data = { at: (/* @__PURE__ */ new Date()).toISOString(), event: String(event).replace(/[^a-z0-9_.-]/gi, "").slice(0, 80), pid: process.pid };
      for (const [key, value] of Object.entries(detail)) {
        if (!fields.has(key)) continue;
        if (typeof value === "number" && Number.isFinite(value) || typeof value === "boolean" || value === null) data[key] = value;
        else if (typeof value === "string") data[key] = value.replace(/[^a-z0-9_.:-]/gi, "").slice(0, 100);
      }
      mkdirSync2(dirname2(path), { recursive: true, mode: 448 });
      if (existsSync2(path) && statSync(path).size >= 1048576) renameSync2(path, `${path}.1`);
      appendFileSync(path, `${JSON.stringify(data)}
`, { mode: 384 });
      chmodSync(path, 384);
    } catch {
    }
  };
}
var recordVoiceEvent = createVoiceEventRecorder();

// dots-voice-bridge/src/server.ts
var workspace = process.cwd();
var root = resolve3(workspace, "dots-voice-bridge");
var recordVoiceEvent2 = createVoiceEventRecorder(resolve3(workspace, ".dots-bridge/dots-voice-events.jsonl"));
var stateDir = resolve3(root, ".state");
mkdirSync3(stateDir, { recursive: true, mode: 448 });
var port = Number(process.env.DOTS_VOICE_PORT || 18799);
var host = process.env.DOTS_VOICE_HOST || "127.0.0.1";
if (!Number.isSafeInteger(port) || port < 1 || port > 65535) throw new Error("Invalid Dots voice port");
var pairing = JSON.parse(readFileSync2(resolve3(workspace, ".dots-bridge/pairing.json"), "utf8"));
var token = process.env.DOTS_BRIDGE_TOKEN || pairing.token;
if (typeof token !== "string" || token.length < 16) throw new Error("Existing bridge pairing token is required");
var install = JSON.parse(readFileSync2(resolve3(workspace, ".dots-bridge/dots-browser-install.json"), "utf8"));
if (!/^https:\/\/chatgpt\.com\/dots\/(?:home|[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}(?:~[a-f0-9]{32})?)$/.test(install.dotUrl)) throw new Error("Configure the existing dot browser bridge first");
var workerPath = resolve3(workspace, ".dots-bridge/dots-voice-worker.json");
var workerToken = existsSync3(workerPath) ? JSON.parse(readFileSync2(workerPath, "utf8")).token : randomBytes(32).toString("hex");
if (typeof workerToken !== "string" || !/^[a-f0-9]{64}$/.test(workerToken)) throw new Error("Invalid local voice worker credential");
var recoveryPath = resolve3(stateDir, "call-recovery.json");
var recoveredSession = existsSync3(recoveryPath) ? JSON.parse(readFileSync2(recoveryPath, "utf8")).sessionId : void 0;
var broker = new BrowserBroker(install.dotUrl);
var audio = process.platform === "linux" ? new LinuxAudioRoute() : new NativeAudioRoute(root);
var clients = /* @__PURE__ */ new Map();
var wss = new WebSocketServer({ noServer: true, maxPayload: 16384, perMessageDeflate: false });
var workers = new WebSocketServer({ noServer: true, maxPayload: 8192, perMessageDeflate: false });
var alive = /* @__PURE__ */ new WeakSet();
var heartbeat = setInterval(() => {
  for (const socket of wss.clients) {
    if (!alive.has(socket)) {
      recordVoiceEvent2("client-heartbeat-timeout", { clientId: clients.get(socket)?.id });
      socket.terminate();
      continue;
    }
    alive.delete(socket);
    socket.ping();
  }
}, 15e3);
heartbeat.unref();
function send(socket, value) {
  if (socket.readyState === WebSocket2.OPEN) socket.send(JSON.stringify(value));
}
function broadcast(value) {
  for (const [socket, client] of clients) if (client.authenticated) send(socket, value);
}
var liveOutput = new LiveAudioOutput(() => session.resetForOutputGap(), (event, detail) => recordVoiceEvent2(event, { clientId: session.owner, ...detail }));
var session = new VoiceSession({
  browser: broker,
  audio,
  recoveredSession,
  record: recordVoiceEvent2,
  emit: broadcast,
  output(pcm, sampleRate, channels, streamId) {
    const entry = [...clients].find(([, client]) => client.id === session.owner);
    if (!entry) return;
    const [socket] = entry;
    liveOutput.send(socket, pcm, { streamId, route: session.route, sampleRate, channels });
  },
  saveRecovery(sessionId) {
    if (sessionId) writeFileSync2(recoveryPath, JSON.stringify({ sessionId }), { mode: 384 });
    else if (existsSync3(recoveryPath)) unlinkSync2(recoveryPath);
  }
});
broker.onDiagnostic = recordVoiceEvent2;
broker.onChange = (snapshot, reason) => {
  session.browserChanged(snapshot, reason);
  broadcast({ type: "browser.state", online: broker.online, snapshot: snapshot ?? null });
};
audio.onDiagnostic = (event, detail) => recordVoiceEvent2(event, { phase: session.phase, sessionId: session.sessionId, ...detail });
audio.onFailure = (error) => {
  recordVoiceEvent2("native-audio-failed", { phase: session.phase, sessionId: session.sessionId, ...nativeFailureDetails(error) });
  session.audioFailed(error);
};
workers.on("connection", (socket) => {
  const timeout = setTimeout(() => socket.close(4401, "Worker authentication required"), 5e3);
  socket.once("message", (data, binary) => {
    try {
      const hello = JSON.parse(data.toString());
      if (binary || hello.type !== "voice.worker.hello" || hello.url !== install.dotUrl || !secretMatches(workerToken, hello.token)) throw new Error("unauthorized");
      clearTimeout(timeout);
      if (!broker.attach(socket)) {
        socket.close(4409, "Another browser worker is attached");
        return;
      }
      send(socket, { type: "voice.worker.ready" });
    } catch {
      socket.close(4401, "Worker authentication failed");
    }
  });
  socket.on("error", () => socket.terminate());
  socket.once("close", () => clearTimeout(timeout));
});
wss.on("connection", (socket) => {
  if (clients.size >= 8) {
    socket.close(4429, "Too many clients");
    return;
  }
  const client = { id: randomUUID3(), authenticated: false, busy: false };
  clients.set(socket, client);
  alive.add(socket);
  socket.on("pong", () => alive.add(socket));
  const timer = setTimeout(() => socket.close(4401, "voice.hello required"), 5e3);
  socket.on("message", (data, binary) => {
    if (!client.authenticated) {
      try {
        const hello = JSON.parse(data.toString());
        if (binary || hello.type !== "voice.hello" || hello.version !== VOICE_PROTOCOL || !secretMatches(token, hello.token)) throw new Error("unauthorized");
        if (hello.resumeKey !== void 0 && (typeof hello.resumeKey !== "string" || !/^[a-f0-9]{64}$/.test(hello.resumeKey))) throw new Error("invalid resume key");
        client.resumeKey = hello.resumeKey;
        clearTimeout(timer);
        client.authenticated = true;
        session.resumeClient(client.id, client.resumeKey);
        send(socket, {
          type: "voice.ready",
          version: 1,
          clientId: client.id,
          input: { format: "pcm_s16le", sampleRate: 16e3, channels: 1 },
          state: session.status,
          dotUrl: install.dotUrl
        });
      } catch {
        socket.close(4401, "Unauthorized or incompatible client");
      }
      return;
    }
    if (binary) {
      try {
        session.append(client.id, Buffer.from(data));
      } catch (error) {
        session.pauseInput("input-transfer-failed");
        send(socket, { type: "voice.error", message: error.message });
      }
      return;
    }
    void (async () => {
      let id, acquired = false;
      try {
        const request = JSON.parse(data.toString());
        id = request.id;
        if (typeof id !== "string" || id.length > 80 || !id) throw new Error("Request id required");
        if (client.busy && !["status", "session.stop"].includes(request.method)) throw new Error("Previous command is still running");
        if (!client.busy) {
          client.busy = true;
          acquired = true;
        }
        let result;
        switch (request.method) {
          case "status":
            result = { ...session.status, browser: broker.snapshot ?? null };
            break;
          case "session.start":
            result = await session.start(client.id, client.resumeKey);
            break;
          case "session.stop":
            result = await session.stop(client.id);
            break;
          case "audio.input":
            if (typeof request.params?.enabled !== "boolean") throw new Error("enabled must be boolean");
            result = session.setInput(client.id, request.params.enabled);
            break;
          default:
            throw new Error("Unsupported voice method");
        }
        send(socket, { id, result });
      } catch (error) {
        send(socket, { id: typeof id === "string" ? id : null, error: { message: error.message } });
      } finally {
        if (acquired) client.busy = false;
      }
    })();
  });
  socket.on("error", () => socket.terminate());
  socket.once("close", (code) => {
    clearTimeout(timer);
    clients.delete(socket);
    recordVoiceEvent2("client-closed", { clientId: client.id, closeCode: code });
    session.clientDisconnected(client.id);
  });
});
var assets = {
  "/": ["index.html", "text/html"],
  "/voice": ["index.html", "text/html"],
  "/client.js": ["client.js", "text/javascript"],
  "/mic-worklet.js": ["mic-worklet.js", "text/javascript"]
};
var server = createServer((request, response) => {
  response.setHeader("Cache-Control", "no-store");
  response.setHeader("X-Content-Type-Options", "nosniff");
  response.setHeader("Content-Security-Policy", "default-src 'self'; script-src 'self'; style-src 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'");
  const pathname = new URL(request.url ?? "/", "http://localhost").pathname;
  if (request.method !== "GET") {
    response.writeHead(405).end();
    return;
  }
  if (pathname === "/health") {
    response.writeHead(200, { "content-type": "application/json" });
    response.end(JSON.stringify({ ok: true, version: "0.1.0", implementationVersion: "0.3.0", ...session.status }));
    return;
  }
  const asset = assets[pathname];
  if (!asset) {
    response.writeHead(404).end();
    return;
  }
  response.writeHead(200, { "content-type": `${asset[1]}; charset=utf-8` });
  response.end(readFileSync2(resolve3(root, "public", asset[0])));
});
server.on("upgrade", (request, socket, head) => {
  const pathname = new URL(request.url ?? "/", "http://localhost").pathname;
  const loopback = ["127.0.0.1", "::1", "::ffff:127.0.0.1"].includes(request.socket.remoteAddress ?? "");
  if (pathname === "/voice/ws") wss.handleUpgrade(request, socket, head, (client) => wss.emit("connection", client));
  else if (pathname === "/voice/worker" && loopback && !request.headers.origin) workers.handleUpgrade(request, socket, head, (client) => workers.emit("connection", client));
  else {
    socket.write("HTTP/1.1 404 Not Found\r\n\r\n");
    socket.destroy();
  }
});
server.listen(port, host, () => {
  writeFileSync2(workerPath, JSON.stringify({ url: `ws://127.0.0.1:${port}/voice/worker`, token: workerToken, dotUrl: install.dotUrl }), { mode: 384 });
  console.log("Dots call/audio worker ready");
  recordVoiceEvent2("bridge-started", { phase: session.phase });
  process.send?.({ type: "ready", kind: "voice", port });
});
server.on("error", (error) => {
  console.error(error.message);
  broker.close();
  process.exitCode = 1;
});
var closing = false;
for (const signal of ["SIGTERM", "SIGINT"]) process.on(signal, () => {
  if (closing) return;
  closing = true;
  clearInterval(heartbeat);
  recordVoiceEvent2("bridge-shutdown", { reason: signal, phase: session.phase });
  void session.stop(void 0, "bridge-shutdown").finally(() => {
    broker.close();
    for (const socket of clients.keys()) socket.terminate();
    wss.close();
    workers.close();
    server.close(() => process.exit(0));
    server.closeAllConnections();
  });
  setTimeout(() => process.exit(1), 3e4).unref();
});
