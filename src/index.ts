import { WebSocket } from "ws";
(global as any).WebSocket = WebSocket;

import { createRequire } from "node:module";
const require = createRequire(import.meta.url);
const InviteFlags = require("discord.js-selfbot-v13/src/util/InviteFlags.js");
InviteFlags.FLAGS.GUEST = InviteFlags.FLAGS.IS_GUEST_INVITE;

import { Client } from "discord.js-selfbot-v13";
import {
  Streamer,
  prepareStream,
  playStream,
  Utils,
  Encoders,
} from "@dank074/discord-video-stream";
import { readFileSync, existsSync } from "node:fs";
import { spawn, execSync, type ChildProcess } from "node:child_process";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";
import { Readable } from "node:stream";

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);

// Library-Bug: WebRTC-Peer-Connection-Race bei Stream-Stop/-Neustart.
// handleProtocolAck() kann auf einer bereits zerstörten Verbindung laufen.
process.on("uncaughtException", (err: Error) => {
  if (err.message?.includes("destroyed peer connection") || err.message?.includes("setRemoteDescription")) {
    console.warn("[WebRTC] Ignoring known library bug:", err.message);
    return;
  }
  console.error("[Uncaught Exception]", err);
});

process.on("unhandledRejection", (reason: unknown) => {
  console.error("[Unhandled Rejection]", reason);
});

// ─── Typen ────────────────────────────────────────────────────────────────────

interface Config {
  token: string;
  prefix: string;
  acceptedAuthors: string[];
  height: number;
  fps: number;
  bitrateVideo: number;
  bitrateVideoMax: number;
  videoCodec: string;
  includeAudio: boolean;
}

interface StreamSettings {
  height: number;
  fps: number;
  bitrateVideo: number;
  bitrateVideoMax: number;
}

interface QueueItem {
  url: string;
  type: "go-live" | "camera";
}

// ─── Konstanten ───────────────────────────────────────────────────────────────

// URLs (oder Teilstrings) die automatisch den Fußball-Liveticker aktivieren
const FOOTBALL_STREAM_URLS: string[] = [
  "38600_10301",   // Fritz!Box Fußball-Kanal
];

const QUALITY_PRESETS: Record<string, StreamSettings> = {
  "360p":    { height: 360,  fps: 30, bitrateVideo: 1000,  bitrateVideoMax: 1500  },
  "480p":    { height: 480,  fps: 30, bitrateVideo: 2500,  bitrateVideoMax: 3500  },
  "720p":    { height: 720,  fps: 30, bitrateVideo: 3000,  bitrateVideoMax: 4500  },
  "720p50":  { height: 720,  fps: 50, bitrateVideo: 4000,  bitrateVideoMax: 5500  },
  "720p60":  { height: 720,  fps: 60, bitrateVideo: 4500,  bitrateVideoMax: 6000  },
  "1080p":   { height: 1080, fps: 30, bitrateVideo: 5000,  bitrateVideoMax: 7500  },
  "1080p50": { height: 1080, fps: 50, bitrateVideo: 7000,  bitrateVideoMax: 10000 },
  "1080p60": { height: 1080, fps: 60, bitrateVideo: 8000,  bitrateVideoMax: 12000 },
  "4k":      { height: 2160, fps: 30, bitrateVideo: 20000, bitrateVideoMax: 30000 },
};

// ─── Konfiguration ────────────────────────────────────────────────────────────

const config: Config = JSON.parse(
  readFileSync(join(__dirname, "../config.json"), "utf-8")
);

// ─── Laufzeit-Zustand ─────────────────────────────────────────────────────────

let currentSettings: StreamSettings = {
  height:          config.height,
  fps:             config.fps,
  bitrateVideo:    config.bitrateVideo,
  bitrateVideoMax: config.bitrateVideoMax,
};

let currentCommand: any       = null;
let currentPreMux: ChildProcess | null = null;
let isStreaming                = false;
type Bookmark = QueueItem & { ms: number };
let paused: Bookmark | null = null;
let resuming = false;
let playbackDone: Promise<void> | null = null;
let pauseCleanup: Promise<void> | null = null;
let positionMs = 0;
let runningSince: number | null = null;
let waitingForMedia: ReturnType<typeof setInterval> | null = null;

function resetClock(): void {
  if (waitingForMedia !== null) clearInterval(waitingForMedia);
  waitingForMedia = null;
  runningSince = null;
  positionMs = 0;
}

function startClock(output: unknown, offset: string | null): void {
  resetClock();
  positionMs = (offset ?? "0").split(":").reduce((n, part) => n * 60 + Number(part), 0) * 1000;
  // Observe the first read without consuming bytes or changing stream flow.
  if (output instanceof Readable && output.readableDidRead === false) {
    waitingForMedia = setInterval(() => {
      if (!output.readableDidRead && !output.destroyed) return;
      if (waitingForMedia !== null) clearInterval(waitingForMedia);
      waitingForMedia = null;
      if (output.readableDidRead) runningSince = performance.now();
    }, 100);
  } else {
    runningSince = performance.now();
  }
}

function playbackMs(): number {
  if (paused) return paused.ms;
  return positionMs + (runningSince === null ? 0 : performance.now() - runningSince);
}
let streamGeneration = 0;
let lastStreamUrl: string | null          = null;
let lastStreamType: "go-live" | "camera" | null = null;
let currentVolume          = 100;
let loopEnabled            = false;
let seekPosition: string | null = null;
const videoQueue: QueueItem[] = [];

// Fußball-Liveticker
let tickerInterval: ReturnType<typeof setInterval> | null = null;
let tickerEnabled  = false;

// ─── Streamer ─────────────────────────────────────────────────────────────────

const streamer = new Streamer(new Client());

streamer.client.on("ready", () => {
  console.log(`[Bot] Logged in as ${streamer.client.user?.tag}`);
  console.log(`[Bot] Prefix: "${config.prefix}"`);
  console.log(`[Bot] Allowed user IDs: ${config.acceptedAuthors.join(", ")}`);
  console.log(`[Bot] Ready! Send "${config.prefix}help" to see all commands.`);
});

// ─── Nachrichten-Handler ──────────────────────────────────────────────────────

streamer.client.on("messageCreate", async (message: any) => {
  if (!config.acceptedAuthors.includes(message.author.id)) return;
  if (!message.content.startsWith(config.prefix)) return;
  if (!message.guildId) return;

  const parts = message.content.slice(config.prefix.length).trim().split(/\s+/);
  const cmd   = parts.shift()?.toLowerCase() ?? "";
  const args  = parts;

  try {
    switch (cmd) {

      // ── Voice ──────────────────────────────────────────────────────────────

      case "join": {
        const channelId = args[0] ?? message.member?.voice?.channelId;
        if (!channelId) {
          message.reply(`❌ Join a voice channel or enter a channel ID.\n\`${config.prefix}join <channel_id>\``);
          return;
        }
        await streamer.joinVoice(message.guildId, channelId);
        message.reply("✅ Joined the voice channel!");
        break;
      }

      case "leave": {
        await stopCurrentStream();
        try { streamer.leaveVoice(); } catch (_) {}
        message.reply("👋 Left the voice channel!");
        break;
      }

      case "invite":
      case "joinserver": {
        const inviteInput = args[0];
        if (!inviteInput) {
          message.reply(`❌ Enter an invite link or code.\nExample: \`${config.prefix}invite https://discord.gg/xxxxx\``);
          return;
        }
        const code = extractInviteCode(inviteInput);
        try {
          message.reply(`📥 Joining the server (Code: \`${code}\`)...`);
          const guild = await streamer.client.acceptInvite(code, { bypassOnboarding: false, bypassVerify: false });
          const name = guild && typeof guild === "object" && 'name' in guild ? (guild as any).name : `Server with invite code ${code}`;
          message.reply(`✅ Joined **${name}**`);
        } catch (err) {
          console.error("[Invite Error]", err);
          message.reply(`❌ Could not join the server: ${err instanceof Error ? err.message : String(err)}`);
        }
        break;
      }

      // ── Wiedergabe ─────────────────────────────────────────────────────────

      case "play":
      case "live": {
        const url = args.join(" ");
        if (!url) {
          message.reply(`❌ Enter a URL.\nExample: \`${config.prefix}play https://example.com/video.mp4\``);
          return;
        }
        await stopCurrentStream();
        message.reply(`▶️ Starting a Go Live stream...${seekInfo()}`);
        startStream(url, "go-live").catch(err => console.error("[Stream]", err));
        break;
      }

      case "cam": {
        const url = args.join(" ");
        if (!url) {
          message.reply(`❌ Enter a URL.\nExample: \`${config.prefix}cam https://example.com/video.mp4\``);
          return;
        }
        await stopCurrentStream();
        message.reply(`📹 Starting a camera stream...${seekInfo()}`);
        startStream(url, "camera").catch(err => console.error("[Stream]", err));
        break;
      }

      case "pause": {
        if (paused) {
          message.reply(resuming ? "⏳ Resuming playback." : "⏸️ Already paused.");
          return;
        }
        if (!isStreaming || !lastStreamUrl || !lastStreamType) {
          message.reply("❌ No active stream.");
          return;
        }
        const saved = { url: lastStreamUrl, type: lastStreamType, ms: Math.floor(playbackMs()) };
        await stopCurrentStream(saved);
        message.reply(`⏸️ Paused at **${formatSeek(String(saved.ms / 1000))}**.`);
        break;
      }

      case "skip":
      case "resume":
      case "unpause": {
        if (resuming) {
          message.reply("⏳ Already resuming.");
          return;
        }
        let saved = paused;
        if (cmd === "skip") {
          const time = normalizeTime(args[0] ?? "");
          const valid = /^(?:\d+(?:\.\d+)?|(?:\d+:)?\d{1,2}:\d{1,2}(?:\.\d+)?)$/.test(time);
          const seconds = time.split(":").reduce((total, part) => total * 60 + Number(part), 0);
          const extraMs = Math.round(seconds * 1000);
          const targetMs = Math.floor(playbackMs()) + extraMs;
          if (args.length !== 1 || !valid || extraMs <= 0 || !Number.isSafeInteger(targetMs)) {
            message.reply(`❌ Enter a positive duration, e.g. \`${config.prefix}skip 30s\` or \`${config.prefix}skip 1:30\`.`);
            return;
          }
          if (saved) {
            // The stream is already stopped. Keep its existing cleanup promise.
            saved = { ...saved, ms: targetMs };
            paused = saved;
          } else if (isStreaming && lastStreamUrl && lastStreamType) {
            saved = { url: lastStreamUrl, type: lastStreamType, ms: targetMs };
            await stopCurrentStream(saved);
            if (paused !== saved) return;
          } else {
            message.reply("❌ No active or paused stream.");
            return;
          }
        }
        if (!saved) {
          message.reply(isStreaming ? "▶️ Already playing." : "❌ No paused stream.");
          return;
        }
        resuming = true;
        const action = cmd === "skip" ? "⏩ Jumping to" : "▶️ Resuming at";
        message.reply(`${action} **${formatSeek(String(saved.ms / 1000))}**...`);
        // Let the old Discord stream finish its cleanup before opening another.
        const priorGeneration = streamGeneration;
        if (pauseCleanup) await pauseCleanup;
        if (streamGeneration !== priorGeneration || paused !== saved) return;
        const attempt = startStream(saved.url, saved.type, saved);
        const generation = streamGeneration;
        try {
          await attempt;
        } catch (error) {
          if (generation !== streamGeneration) return;
          console.error("[Resume]", error);
          await stopCurrentStream(saved);
          message.reply("❌ Could not restart playback. Your position is saved. Try again.");
        }
        break;
      }

      case "stop": {
        if (!isStreaming && !paused) {
          message.reply("❌ No stream is active.");
          return;
        }
        await stopCurrentStream();
        message.reply("⏹️ Stream stopped!");
        break;
      }

      case "replay":
      case "r": {
        if (!lastStreamUrl || !lastStreamType) {
          message.reply("❌ No previous stream to replay.");
          return;
        }
        await stopCurrentStream();
        message.reply(`🔁 Replaying the stream...${seekInfo()}`);
        startStream(lastStreamUrl, lastStreamType).catch(err => console.error("[Stream]", err));
        break;
      }

      // ── Lautstärke ─────────────────────────────────────────────────────────

      case "volume":
      case "vol":
      case "v": {
        const val = Number(args[0]);
        if (args.length === 0) {
          message.reply(`🔊 Volume: **${currentVolume}%**\nChange volume: \`${config.prefix}volume <0-200>\``);
          return;
        }
        if (isNaN(val) || val < 0 || val > 200) {
          message.reply("❌ Enter a volume between **0** and **200**.");
          return;
        }
        currentVolume = val;
        const emoji = val === 0 ? "🔇" : val < 50 ? "🔈" : val < 120 ? "🔉" : "🔊";
        message.reply(`${emoji} Volume set to **${val}%**.${activeStreamHint()}`);
        break;
      }

      // ── Seek ───────────────────────────────────────────────────────────────

      case "seek": {
        const time = normalizeTime(args[0] ?? "");
        if (!time || time === "reset" || time === "0") {
          seekPosition = null;
          message.reply("⏱️ Start time reset. Playback will start from the beginning.");
          return;
        }
        if (args.length > 1 || (!/^(\d+:)?(\d{1,2}:)?\d{1,2}(\.\d+)?$/.test(time) && isNaN(Number(time)))) {
          message.reply(
            "❌ Invalid time format.\n" +
            "Examples: `10:08:00` · `10h08m00s` · `10:03` · `10m03s` · `10m` · `3s` · `90` (seconds)\n" +
            `Reset: \`${config.prefix}seek reset\``
          );
          return;
        }
        seekPosition = isNaN(Number(time)) ? time : String(Number(time));
        message.reply(
          `⏩ Start time set to **${formatSeek(seekPosition)}**.\n` +
          `Applies the next time you use \`${config.prefix}play\` / \`${config.prefix}replay\`.`
        );
        break;
      }

      // ── Loop ───────────────────────────────────────────────────────────────

      case "loop": {
        loopEnabled = !loopEnabled;
        message.reply(loopEnabled
          ? "🔂 Loop **on**. The video will repeat automatically."
          : "➡️ Loop **off**."
        );
        break;
      }

      // ── Queue ──────────────────────────────────────────────────────────────

      case "queue":
      case "q": {
        await handleQueueCommand(args, message);
        break;
      }

      // Kurzformen für Queue
      case "qa": { args.unshift("add");  await handleQueueCommand(args, message); break; }
      case "ql": { await handleQueueCommand(["list"],  message); break; }
      case "qc": { await handleQueueCommand(["clear"], message); break; }
      case "qs": { await handleQueueCommand(["skip"],  message); break; }

      // ── Fußball-Ticker ─────────────────────────────────────────────────────

      case "ticker": {
        const leagueArg = args[0]?.toLowerCase();
        const p = config.prefix;

        if (leagueArg === "list") {
          const lines = Object.entries(TICKER_LEAGUES)
            .filter(([k]) => !["bl", "wm2026"].includes(k)) // Duplikate ausblenden
            .map(([k, v]) => `\`${p}ticker ${k}\` — ${v.label}`);
          message.reply("**⚽ Available competitions:**\n" + lines.join("\n"));
          break;
        }

        if (leagueArg && TICKER_LEAGUES[leagueArg]) {
          await startFootballTicker(leagueArg);
          const current = await fetchBundesligaTicker();
          message.reply(current
            ? `✅ Ticker **${TICKER_LEAGUES[leagueArg].label}**: ${current}`
            : `✅ Ticker **${TICKER_LEAGUES[leagueArg].label}** is on. No matches are live right now.`
          );
          break;
        }

        if (tickerEnabled) {
          stopFootballTicker();
          message.reply("⏹️ Live score ticker stopped.");
        } else {
          await startFootballTicker();
          const current = await fetchBundesligaTicker();
          message.reply(current
            ? `✅ Ticker is on (${TICKER_LEAGUES[tickerLeague]?.label}): ${current}`
            : `✅ Ticker is on. No live matches right now (\`${p}ticker list\` to see all competitions).`
          );
        }
        break;
      }

      // ── Quality ────────────────────────────────────────────────────────────

      case "quality": {
        await handleQualityCommand(args, message);
        break;
      }

      // ── Info ───────────────────────────────────────────────────────────────

      case "time":
      case "timestamp": {
        if (!isStreaming && !paused) {
          message.reply("❌ No active stream.");
          return;
        }
        const stamp = formatSeek(String(Math.floor(playbackMs() / 1000)));
        message.reply(`${resuming ? "⏳ Resuming" : paused ? "⏸️ Paused" : "⏱️ Position"} · **${stamp}**`);
        break;
      }

      case "np": {
        if (!lastStreamUrl) {
          message.reply("⚫ No current or previous stream.");
          return;
        }
        const s = currentSettings;
        const urlDisplay = lastStreamUrl.length > 60
          ? lastStreamUrl.slice(0, 57) + "..."
          : lastStreamUrl;
        message.reply(
          `**🎬 Now playing:**\n` +
          `\`${urlDisplay}\`\n\n` +
          `Mode: **${lastStreamType === "go-live" ? "Go-Live" : "Camera"}** · ` +
          `Status: **${resuming ? "⏳ Resuming" : paused ? "⏸️ Paused" : isStreaming ? "🔴 Playing" : "⚫ Stopped"}**\n` +
          `Quality: **${s.height}p** · **${s.fps} FPS** · **${s.bitrateVideo} kbps**\n` +
          `Volume: **${currentVolume}%** · ` +
          `Loop: **${loopEnabled ? "On" : "Off"}** · ` +
          `Queue: **${videoQueue.length}** video(s)\n` +
          (seekPosition ? `Seek: **${formatSeek(seekPosition)}**` : "")
        );
        break;
      }

      case "status": {
        const s = currentSettings;
        message.reply(
          `📊 **Status:** ${resuming ? "⏳ Resuming" : paused ? "⏸️ Paused" : isStreaming ? "🔴 Playing" : "⚫ Idle"} · ` +
          `Loop: ${loopEnabled ? "🔂 On" : "Off"} · ` +
          `Queue: ${videoQueue.length} video(s)\n` +
          `🎨 **Quality:** ${s.height}p · ${s.fps} FPS · ${s.bitrateVideo} kbps\n` +
          `🔊 **Volume:** ${currentVolume}%` +
          (seekPosition ? `\n⏩ **Seek:** ${formatSeek(seekPosition)}` : "")
        );
        break;
      }

      case "help": {
        const p = config.prefix;
        message.reply(
          "**🎬 Stream Bot — All commands:**\n\n" +
          "**▶️ Playback**\n" +
          `\`${p}play <url>\` · \`${p}cam <url>\` — Stream a URL via Go Live or camera\n` +
          `\`${p}pause\` · \`${p}resume\` (\`${p}unpause\`) — Save position and stop, or restart there\n` +
          `\`${p}stop\` — Stop the stream\n` +
          `\`${p}replay\` (\`${p}r\`) — Replay the last stream\n\n` +
          "**🎛️ Settings**\n" +
          `\`${p}volume [0-200]\` (\`${p}vol\`) — Volume (100 = normal)\n` +
          `\`${p}skip <time>\` — Jump forward and restart playback (30s, 1:30, 10m)\n` +
          `\`${p}seek <time>\` — Set the start time (10:03, 10h08m00s, 10m03s, 10m, 3s)\n` +
          `\`${p}loop\` — Toggle looping\n` +
          `\`${p}quality <preset>\` — Quality (360p/720p/1080p60/…)\n` +
          `\`${p}quality list\` — List all presets\n\n` +
          "**📋 Queue**\n" +
          `\`${p}queue add <url> [cam]\` (\`${p}qa\`) — Add a video to the queue\n` +
          `\`${p}queue list\` (\`${p}ql\`) — Show the queue\n` +
          `\`${p}queue skip\` (\`${p}qs\`) — Play the next video\n` +
          `\`${p}queue remove <number>\` — Remove a video from the queue\n` +
          `\`${p}queue clear\` (\`${p}qc\`) — Clear the queue\n\n` +
          "**⚽ Live scores**\n" +
          `\`${p}ticker\` — Toggle live scores · \`${p}ticker wm\` — 2026 World Cup · \`${p}ticker list\` — List all competitions\n\n` +
          "**ℹ️ Info**\n" +
          `\`${p}time\` · \`${p}timestamp\` — Show the current video position\n` +
          `\`${p}np\` — Show stream details\n` +
          `\`${p}status\` — Show a quick summary\n` +
          `\`${p}join [id]\` · \`${p}leave\` — Join or leave a voice channel\n` +
          `\`${p}invite <link>\` — Join a server using an invite link`
        );
        break;
      }
    }
  } catch (err) {
    console.error("[Error]", err);
    message.reply(`❌ Error: ${String(err)}`).catch(() => {});
  }
});

// ─── Queue-Handler ────────────────────────────────────────────────────────────

async function handleQueueCommand(args: string[], message: any): Promise<void> {
  const sub = args[0]?.toLowerCase();
  const p = config.prefix;

  switch (sub) {
    case "add": {
      const isCam = args[args.length - 1]?.toLowerCase() === "cam";
      const urlParts = isCam ? args.slice(1, -1) : args.slice(1);
      const url = urlParts.join(" ");
      if (!url) {
        message.reply(`❌ Enter a URL.\nExample: \`${p}queue add https://...\` or \`${p}queue add https://... cam\``);
        return;
      }
      const type: "go-live" | "camera" = isCam ? "camera" : "go-live";
      videoQueue.push({ url, type });
      message.reply(
        `✅ Added to the queue (#${videoQueue.length}): \`${truncate(url, 60)}\`\n` +
        `Mode: **${isCam ? "Camera" : "Go-Live"}** · Queue: **${videoQueue.length}** video(s)`
      );
      break;
    }

    case "list": {
      if (videoQueue.length === 0) {
        message.reply(`📋 The queue is empty.\nAdd a video: \`${p}queue add <url>\``);
        return;
      }
      const lines = videoQueue.map((item, i) =>
        `**${i + 1}.** [${item.type === "go-live" ? "Live" : "Cam"}] \`${truncate(item.url, 55)}\``
      );
      message.reply(`**📋 Queue (${videoQueue.length} video(s)):**\n${lines.join("\n")}`);
      break;
    }

    case "skip": {
      if (!isStreaming && !paused && videoQueue.length === 0) {
        message.reply("❌ The queue is empty and no stream is active.");
        return;
      }
      if (videoQueue.length === 0) {
        await stopCurrentStream();
        message.reply("⏭️ Stream stopped (queue empty).");
        return;
      }
      const next = videoQueue.shift()!;
      await stopCurrentStream();
      message.reply(`⏭️ Next video: \`${truncate(next.url, 60)}\``);
      startStream(next.url, next.type).catch(err => console.error("[Stream]", err));
      break;
    }

    case "remove": {
      const index = Number(args[1]) - 1;
      if (isNaN(index) || index < 0 || index >= videoQueue.length) {
        message.reply(`❌ Invalid position. The queue contains **${videoQueue.length}** video(s).\nExample: \`${p}queue remove 2\``);
        return;
      }
      const [removed] = videoQueue.splice(index, 1);
      message.reply(`🗑️ Removed (#${index + 1}): \`${truncate(removed.url, 60)}\``);
      break;
    }

    case "clear": {
      const count = videoQueue.length;
      videoQueue.length = 0;
      message.reply(count > 0 ? `🗑️ Queue cleared (${count} video(s) removed).` : "📋 The queue was already empty.");
      break;
    }

    default: {
      message.reply(
        `**📋 Queue commands:**\n` +
        `\`${p}queue add <url> [cam]\` — Add a video\n` +
        `\`${p}queue list\` — Show the queue\n` +
        `\`${p}queue skip\` — Next video\n` +
        `\`${p}queue remove <number>\` — Remove a video\n` +
        `\`${p}queue clear\` — Clear the queue`
      );
    }
  }
}

// ─── Quality-Handler ──────────────────────────────────────────────────────────

async function handleQualityCommand(args: string[], message: any): Promise<void> {
  const sub = args[0]?.toLowerCase();
  const p = config.prefix;

  if (!sub || sub === "list") {
    const lines = Object.entries(QUALITY_PRESETS).map(([name, s]) =>
      `\`${name.padEnd(7)}\` — ${String(s.height).padStart(4)}p · ${String(s.fps).padStart(2)} FPS · ${s.bitrateVideo} kbps`
    );
    message.reply(
      "**📋 Quality presets:**\n" + lines.join("\n") +
      `\n\n\`${p}quality <preset>\` — Set quality · \`${p}quality <preset> restart\` — Restart now`
    );
    return;
  }

  if (sub === "info") {
    const s = currentSettings;
    message.reply(
      `**⚙️ Current quality:**\n` +
      `Resolution: **${s.height}p** · FPS: **${s.fps}** · Bitrate: **${s.bitrateVideo} kbps** (max ${s.bitrateVideoMax}) · Codec: **${config.videoCodec}**`
    );
    return;
  }

  if (sub === "set") {
    const param = args[1]?.toLowerCase();
    const value = Number(args[2]);
    if (!param || isNaN(value) || value <= 0) {
      message.reply(
        `❌ Example: \`${p}quality set fps 60\` · \`${p}quality set res 1440\` · \`${p}quality set bitrate 6000\``
      );
      return;
    }
    switch (param) {
      case "fps":
        if (value < 1 || value > 120) { message.reply("❌ FPS: 1–120"); return; }
        currentSettings.fps = value;
        message.reply(`✅ FPS → **${value}**${activeStreamHint()}`);
        break;
      case "res": case "height":
        if (value < 144 || value > 4320) { message.reply("❌ Resolution: 144–4320"); return; }
        currentSettings.height = value;
        message.reply(`✅ Resolution → **${value}p**${activeStreamHint()}`);
        break;
      case "bitrate":
        currentSettings.bitrateVideo = value;
        if (currentSettings.bitrateVideoMax < value) currentSettings.bitrateVideoMax = Math.round(value * 1.5);
        message.reply(`✅ Bitrate → **${value} kbps**${activeStreamHint()}`);
        break;
      case "maxbitrate":
        currentSettings.bitrateVideoMax = value;
        message.reply(`✅ Maximum bitrate → **${value} kbps**${activeStreamHint()}`);
        break;
      default:
        message.reply(`❌ Unknown setting: \`${param}\` · Available settings: fps, res, bitrate, maxbitrate`);
    }
    return;
  }

  const preset = QUALITY_PRESETS[sub];
  if (!preset) {
    message.reply(`❌ Unknown preset: \`${sub}\`\n\`${p}quality list\` to see all presets.`);
    return;
  }

  const shouldRestart = args[1]?.toLowerCase() === "restart";
  currentSettings = { ...preset };
  const s = currentSettings;

  if (shouldRestart && lastStreamUrl && lastStreamType) {
    await stopCurrentStream();
    message.reply(`✅ Quality → **${sub}** (${s.height}p · ${s.fps} FPS · ${s.bitrateVideo} kbps)\n🔄 Restarting...`);
    startStream(lastStreamUrl, lastStreamType).catch(err => console.error("[Stream]", err));
  } else {
    message.reply(
      `✅ Quality → **${sub}** (${s.height}p · ${s.fps} FPS · ${s.bitrateVideo} kbps)\n` +
      (isStreaming ? `💡 Use \`${p}quality ${sub} restart\` to restart now.` : `💡 Applies to the next stream.`)
    );
  }
}

// ─── Stream-Logik ─────────────────────────────────────────────────────────────

// ─── Fußball-Liveticker ───────────────────────────────────────────────────────

// Wählbare Liga-Quellen
const TICKER_LEAGUES: Record<string, { label: string; fetch: () => Promise<string | null> }> = {};

// ESPN-API (WM 2026, Champions League, …)
async function fetchEspnScores(slug: string): Promise<string | null> {
  try {
    const res = await fetch(
      `https://site.api.espn.com/apis/site/v2/sports/soccer/${slug}/scoreboard`
    );
    if (!res.ok) return null;
    const data = await res.json() as any;
    const live = (data.events ?? []).filter((e: any) => e.status?.type?.state === "in");
    if (live.length === 0) return null;
    return "⚽ " + live.map((e: any) => {
      const comp = e.competitions?.[0];
      const home = comp?.competitors?.find((c: any) => c.homeAway === "home");
      const away = comp?.competitors?.find((c: any) => c.homeAway === "away");
      if (!home || !away) return e.shortName ?? e.name;
      return `${home.team.abbreviation} ${home.score}:${away.score} ${away.team.abbreviation}`;
    }).join("  |  ");
  } catch {
    return null;
  }
}

// OpenLigaDB (Bundesliga 1+2)
interface OLDBMatch {
  matchDateTimeUTC: string;
  matchIsFinished: boolean;
  team1: { shortName: string };
  team2: { shortName: string };
  matchResults: Array<{ resultTypeID: number; pointsTeam1: number; pointsTeam2: number }>;
}

async function fetchOpenLigaScores(leagues: string[]): Promise<string | null> {
  try {
    const results = await Promise.all(
      leagues.map(l => fetch(`https://api.openligadb.de/getmatchdata/${l}`).then(r => r.json() as Promise<OLDBMatch[]>))
    );
    const now = Date.now();
    const live = results.flat().filter(m => {
      if (m.matchIsFinished) return false;
      const diff = (now - new Date(m.matchDateTimeUTC).getTime()) / 60000;
      return diff >= -2 && diff <= 110;
    });
    if (live.length === 0) return null;
    return "⚽ " + live.map(m => {
      const r = m.matchResults.at(-1);
      const score = r ? `${r.pointsTeam1}:${r.pointsTeam2}` : "vs";
      return `${m.team1.shortName} ${score} ${m.team2.shortName}`;
    }).join("  |  ");
  } catch {
    return null;
  }
}

// Bekannte Ligen
TICKER_LEAGUES["bundesliga"] = { label: "Bundesliga 1+2",        fetch: () => fetchOpenLigaScores(["bl1", "bl2"]) };
TICKER_LEAGUES["bl"]         = TICKER_LEAGUES["bundesliga"];
TICKER_LEAGUES["wm"]         = { label: "2026 World Cup",               fetch: () => fetchEspnScores("fifa.world") };
TICKER_LEAGUES["wm2026"]     = TICKER_LEAGUES["wm"];
TICKER_LEAGUES["cl"]         = { label: "Champions League",      fetch: () => fetchEspnScores("uefa.champions") };
TICKER_LEAGUES["em"]         = { label: "UEFA Euro",             fetch: () => fetchEspnScores("uefa.euro") };
TICKER_LEAGUES["dfb"]        = { label: "DFB-Pokal",             fetch: () => fetchOpenLigaScores(["dfb-pokal"]) };

let tickerLeague = "bundesliga";

async function fetchBundesligaTicker(): Promise<string | null> {
  return TICKER_LEAGUES[tickerLeague]?.fetch() ?? null;
}

async function startFootballTicker(league?: string): Promise<void> {
  if (league && TICKER_LEAGUES[league]) tickerLeague = league;
  stopFootballTicker();
  tickerEnabled = true;
  const update = async () => {
    if (!tickerEnabled) return;
    const ticker = await fetchBundesligaTicker();
    if (ticker) streamer.client.user?.setActivity(ticker, { type: "WATCHING" });
  };
  await update();
  tickerInterval = setInterval(update, 60_000);
  console.log(`[Ticker] Live score ticker started — ${TICKER_LEAGUES[tickerLeague]?.label ?? tickerLeague}`);
}

function stopFootballTicker(): void {
  tickerEnabled = false;
  if (tickerInterval) {
    clearInterval(tickerInterval);
    tickerInterval = null;
  }
  try { streamer.client.user?.setActivity(undefined as any); } catch (_) {}
}

// ─── IPTV-Hilfsfunktionen ────────────────────────────────────────────────────

// Liest eine IPTV-M3U-Playlist und extrahiert die erste Stream-URL (z.B. rtsp://).
async function parseM3uStreamUrl(m3uUrl: string): Promise<string | null> {
  try {
    const res = await fetch(m3uUrl);
    if (!res.ok) return null;
    const text = await res.text();
    for (const line of text.split("\n")) {
      const t = line.trim();
      if (t && !t.startsWith("#")) return t;
    }
    return null;
  } catch {
    return null;
  }
}

// Parst HLS-Master-Manifest und gibt die URL der Standard-Audio-Rendition zurück.
// Notwendig, weil FFmpeg bei HLS mit separaten Audio-Renditions (EXT-X-MEDIA)
// die Audio-URL als eigenständigen Input braucht — -map 0:a schlägt fehl.
async function fetchHlsAudioUrl(masterUrl: string): Promise<string | null> {
  try {
    const res = await fetch(masterUrl);
    if (!res.ok) return null;
    const text = await res.text();

    let defaultUri: string | null = null;
    let anyUri: string | null = null;

    for (const line of text.split("\n")) {
      if (!line.startsWith("#EXT-X-MEDIA:") || !line.includes("TYPE=AUDIO")) continue;
      const m = line.match(/URI="([^"]+)"/);
      if (!m) continue;
      if (!anyUri) anyUri = m[1];
      if (line.includes("DEFAULT=YES") && !defaultUri) defaultUri = m[1];
    }

    const rel = defaultUri ?? anyUri;
    return rel ? new URL(rel, masterUrl).href : null;
  } catch {
    return null;
  }
}

function getYtDlpBinary(): string {
  const isWin = process.platform === "win32";
  const localBinary = isWin ? "yt-dlp.exe" : "yt-dlp";
  const localPath = join(__dirname, "../", localBinary);
  if (existsSync(localPath)) {
    if (process.platform !== "win32") {
      try {
        execSync(`chmod +x "${localPath}"`);
      } catch (_) {}
    }
    return localPath;
  }
  return "yt-dlp";
}

async function extractStreamUrl(url: string): Promise<string> {
  const isDirect = /\.m3u8(\?|$)/i.test(url) || 
                   /\.mp4(\?|$)/i.test(url) || 
                   /\.mkv(\?|$)/i.test(url) ||
                   url.includes("/hls/");
  
  if (isDirect) {
    return url;
  }

  // IPTV M3U-Playlists direkt parsen — yt-dlp unterstützt kein rtsp://
  const isPlainM3u = /\.m3u(\?|$)/i.test(url) && !isDirect;
  if (isPlainM3u && (url.startsWith("http://") || url.startsWith("https://"))) {
    const extracted = await parseM3uStreamUrl(url);
    if (extracted) {
      console.log(`[M3U] Stream URL: ${extracted.slice(0, 100)}`);
      return extracted;
    }
  }

  return new Promise((resolve, reject) => {
    console.log(`[yt-dlp] Extracting stream URL for ${url}...`);
    const args = [
      "--js-runtimes", "node",
      "-f", "bv[height<=1080][fps<=30][vcodec^=avc1]+ba/b[height<=1080][fps<=30]",
      "-g", url
    ];
    const binary = getYtDlpBinary();
    const child = spawn(binary, args);

    let stdout = "";
    let stderr = "";

    child.stdout.on("data", (data) => {
      stdout += data.toString();
    });

    child.stderr.on("data", (data) => {
      stderr += data.toString();
    });

    child.on("close", (code) => {
      if (code === 0) {
        const resolvedUrl = stdout.trim();
        if (resolvedUrl) {
          resolve(resolvedUrl);
        } else {
          reject(new Error("yt-dlp returned no URL"));
        }
      } else {
        reject(new Error(`yt-dlp exited with code ${code}: ${stderr.trim()}`));
      }
    });

    child.on("error", (err) => {
      reject(err);
    });
  });
}

async function startStream(url: string, type: "go-live" | "camera", bookmark?: Bookmark): Promise<void> {
  lastStreamUrl  = url;
  lastStreamType = type;
  const generation = ++streamGeneration;

  // A resume has its own offset. Leave any pending manual seek for the next video.
  const consumedSeek = bookmark ? (bookmark.ms / 1000).toFixed(3) : seekPosition;
  if (!bookmark) seekPosition = null;

  let resolvedUrl = url;
  try {
    resolvedUrl = await extractStreamUrl(url);
  } catch (e) {
    console.warn(`[yt-dlp] Extraction failed. Using the original URL:`, e instanceof Error ? e.message : e);
  }

  if (generation !== streamGeneration) return;
  // Fußball-Ticker: Auto-Start wenn URL einem konfigurierten Kanal entspricht
  if (FOOTBALL_STREAM_URLS.some(p => url.includes(p))) {
    startFootballTicker().catch(() => {});
  }

  const encoder = Encoders.software({
    x264: { preset: "veryfast" },
    x265: { preset: "superfast" },
  });


  const extractedUrls = resolvedUrl
      .split(/\r?\n/)
      .map(s => s.trim())
      .filter(Boolean);

  const separateAudioUrl = extractedUrls[1] ?? null;
  resolvedUrl = extractedUrls[0] ?? url;

  const isHls  = /\.m3u8(\?|$)/i.test(resolvedUrl) || resolvedUrl.includes("/hls/");
  const isHttp = resolvedUrl.startsWith("http://") || resolvedUrl.startsWith("https://");
  const isRtsp = resolvedUrl.startsWith("rtsp://") || resolvedUrl.startsWith("rtsps://");

  let streamInput: string | Readable = resolvedUrl;

  if (separateAudioUrl) {
    console.log("[YouTube] Combining separate video and audio");

    const httpOpts = [
      "-reconnect", "1",
      "-reconnect_streamed", "1",
      "-reconnect_delay_max", "5",
    ];

    const args = ["-loglevel", "error"];

    args.push(...httpOpts);
    if (consumedSeek) args.push("-ss", consumedSeek);
    args.push("-i", resolvedUrl);

    args.push(...httpOpts);
    if (consumedSeek) args.push("-ss", consumedSeek);
    args.push("-i", separateAudioUrl);

    args.push(
        "-map", "0:v:0",
        "-map", "1:a:0",
        "-c", "copy",
        "-f", "matroska",
        "pipe:1"
    );

    currentPreMux = spawn("ffmpeg", args, {
      stdio: ["ignore", "pipe", "inherit"]
    });

    currentPreMux.on("error", err => {
      console.error("[YouTube PreMux]", err);
    });

    currentPreMux.on("exit", (code, signal) => {
      if (code !== 0 && code !== null) {
        console.warn(
            `[YouTube PreMux] Exit: ${code}, ${signal}`
        );
      }
    });

    if (currentPreMux.stdout) {
      streamInput = currentPreMux.stdout;
    }

  } else if (isHls) {
    const audioUrl = await fetchHlsAudioUrl(resolvedUrl);
    if (generation !== streamGeneration) return;
    console.log(`[HLS] Audio rendition: ${audioUrl ?? "not found, using fallback"}`);

    if (audioUrl) {
      const httpOpts = [
        "-protocol_whitelist", "file,http,https,tcp,tls,crypto",
        "-reconnect", "1", "-reconnect_streamed", "1", "-reconnect_delay_max", "5",
      ];

      const args = ["-y", "-loglevel", "error", ...httpOpts];
      if (consumedSeek) args.push("-ss", consumedSeek);
      args.push("-i", resolvedUrl);

      args.push(...httpOpts);
      if (consumedSeek) args.push("-ss", consumedSeek);
      args.push("-i", audioUrl,
        "-map", "0:v:0", "-map", "1:a:0",
        "-c", "copy", "-f", "mpegts", "-");

      currentPreMux = spawn("ffmpeg", args, { stdio: ["ignore", "pipe", "inherit"] });
      currentPreMux.on("exit", (code, signal) => {
        if (signal !== "SIGINT" && signal !== "SIGTERM" && code !== 0 && code !== null) {
          console.warn(`[PreMux] FFmpeg exited: code=${code} signal=${signal}`);
        }
      });
      if (currentPreMux.stdout) {
        streamInput = currentPreMux.stdout;
      } else {
        console.warn("[HLS] Could not read PreMux stdout. Using the fallback URL");
        streamInput = resolvedUrl;
      }
    } else {
      streamInput = resolvedUrl;
    }
  }

  const inputOptions: string[] = [];
  if (isRtsp) {
    // RTSP direkt an die Library. RTP-Buffer minimieren (default 5 MB ≈ mehrere Sekunden Lag).
    inputOptions.push(
      "-fflags", "+discardcorrupt",
      "-max_delay", "500000",
      "-rtbufsize", "2M",
      "-analyzeduration", "1000000",
      "-probesize", "2000000",
      "-protocol_whitelist", "file,http,https,tcp,tls,crypto,rtsp,rtp,udp"
    );
  } else if (isHttp && !isHls && !separateAudioUrl) {
    inputOptions.push("-protocol_whitelist", "file,http,https,tcp,tls,crypto");
  }
  if (typeof streamInput === "string" && consumedSeek) {
    inputOptions.push("-ss", consumedSeek);
  }

  const outputOptions: string[] = [];
  if (config.includeAudio && currentVolume !== 100) {
    outputOptions.push("-af", `volume=${(currentVolume / 100).toFixed(2)}`);
  }

  const { command, output } = prepareStream(streamInput as any, {
    encoder,
    height:             currentSettings.height,
    frameRate:          currentSettings.fps,
    bitrateVideo:       currentSettings.bitrateVideo,
    bitrateVideoMax:    currentSettings.bitrateVideoMax,
    videoCodec:         Utils.normalizeVideoCodec(config.videoCodec),
    includeAudio:       config.includeAudio ?? true,
    customInputOptions: inputOptions,
    customFfmpegFlags:  outputOptions,
  });

  currentCommand = command;
  isStreaming    = true;
  paused = null;
  resuming = false;
  startClock(output, consumedSeek);

  let failed = false;
  command.on("error", (err: Error) => {
    const msg = err?.message ?? "";
    const isNormal = msg.includes("ffmpeg was killed") || msg.includes("SIGINT") ||
                     msg.includes("SIGKILL") || msg.includes("signal 2") || msg.includes("code 255");
    if (!isNormal) { failed = true; console.error("[FFmpeg]", msg); }
  });
  const logLabel = `${type} | ${currentSettings.height}p${currentSettings.fps} | vol:${currentVolume}%` +
    (consumedSeek ? ` | seek:${consumedSeek}` : "");
  console.log(`[Stream] Start — ${logLabel}`);

  playbackDone = playStream(output, streamer, { type })
    .then(() => console.log(`[Stream] Ended — ${logLabel}`))
    .catch((err: Error) => {
      failed = true;
      const msg = err?.message ?? "";
      if (!msg.includes("ffmpeg was killed") && !msg.includes("SIGINT") && !msg.includes("SIGKILL")) {
        console.error("[Stream Error]", msg);
      }
    })
    .finally(() => {
      // An older stream may finish after its replacement has started.
      if (generation !== streamGeneration) return;
      playbackDone = null;
      releasePlayback(failed);
      stopFootballTicker();
      if (failed && bookmark) {
        paused = bookmark;
        return;
      }
      playNextOrLoop();
    });
}

function playNextOrLoop(): void {
  if (videoQueue.length > 0) {
    const next = videoQueue.shift()!;
    console.log(`[Queue] Playing next: ${truncate(next.url, 80)}`);
    startStream(next.url, next.type).catch(err => console.error("[Stream]", err));
  } else if (loopEnabled && lastStreamUrl && lastStreamType) {
    console.log(`[Loop] Repeating: ${truncate(lastStreamUrl, 80)}`);
    startStream(lastStreamUrl, lastStreamType).catch(err => console.error("[Stream]", err));
  }
}

function releasePlayback(interrupt: boolean): void {
  resetClock();
  const encoder = currentCommand?.ffmpegProc ?? currentCommand;
  for (const child of [currentPreMux, encoder]) {
    if (!child) continue;
    if (interrupt || child === currentPreMux) {
      try { child.kill("SIGINT"); } catch (_) {}
    }
  }
  currentPreMux = null;
  currentCommand = null;
  isStreaming = false;
  paused = null;
  resuming = false;
}

async function stopCurrentStream(saved: Bookmark | null = null): Promise<void> {
  ++streamGeneration;
  const previous = playbackDone;
  playbackDone = null;
  // Bound the wait in case a disconnected transport never settles.
  pauseCleanup = saved && previous ? Promise.race([
    previous,
    new Promise<void>(resolve => setTimeout(resolve, 2000)),
  ]) : null;
  releasePlayback(true);
  paused = saved;
  stopFootballTicker();
  try { streamer.stopStream(); } catch (_) {}
}

// ─── Hilfsfunktionen ──────────────────────────────────────────────────────────

function activeStreamHint(): string {
  return isStreaming
    ? `\n💡 Use \`${config.prefix}replay\` to restart with the new settings.`
    : "";
}

function seekInfo(): string {
  return seekPosition ? ` (starting at ${formatSeek(seekPosition)})` : "";
}

function normalizeTime(time: string): string {
  // Normalize compact timestamps before validation, playback and clock tracking.
  const compact = time?.match(/^(?:(\d+)h)?(?:([0-5]?\d)m)?(?:([0-5]?\d(?:\.\d+)?)s)?$/i);
  if (compact && time) {
    const [, hours = "0", minutes = "0", seconds = "0"] = compact;
    const [whole, fraction] = seconds.split(".");
    time = [hours, minutes, whole].map(part => part.padStart(2, "0")).join(":")
      + (fraction ? "." + fraction : "");
  }
  return time;
}

function formatSeek(pos: string): string {
  const sec = Number(pos);
  if (!isNaN(sec) && !pos.includes(":")) {
    const h = Math.floor(sec / 3600);
    const m = Math.floor((sec % 3600) / 60);
    const s = Math.floor(sec % 60);
    return [h, m, s].map(n => String(n).padStart(2, "0")).join(":");
  }
  return pos;
}

function truncate(str: string, max: number): string {
  return str.length > max ? str.slice(0, max - 3) + "..." : str;
}

function extractInviteCode(input: string): string {
  const cleanInput = input.split("?")[0].trim();
  const parts = cleanInput.split("/").filter(p => p.length > 0);
  return parts.length > 0 ? parts[parts.length - 1] : cleanInput;
}

// ─── Login ────────────────────────────────────────────────────────────────────

streamer.client.login(config.token);
