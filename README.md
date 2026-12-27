# 🎬 Discord Video Stream Selfbot

Stream a video into a Discord voice channel as a Go Live screen share or camera feed. Control playback from a server text channel.

> [!WARNING]
> Discord prohibits automating user accounts. Running a selfbot can result in a permanent account ban. Keep your user token private and never commit a populated `config.json`.

## Features

- Stream local MP4 and MKV files, direct URLs, HLS playlists, and sources supported by [yt-dlp](https://github.com/yt-dlp/yt-dlp), including YouTube and Twitch.
- Combine separate video and audio tracks with FFmpeg when the source provides them separately.
- Pause and resume seekable videos, choose a start time, queue videos, or loop playback.
- Set the output resolution, frame rate, bitrate, and volume.
- Show live football scores in the account’s Discord activity.

## Setup

1. Install Node.js 20 or later, [FFmpeg](https://ffmpeg.org/download.html), and [yt-dlp](https://github.com/yt-dlp/yt-dlp#installation). Make sure FFmpeg is on your `PATH`. The bot looks for `yt-dlp` or `yt-dlp.exe` in the project root before checking `PATH`.

   On Ubuntu or Debian, you can install the media tools with the following command.

   ```bash
   sudo apt install ffmpeg yt-dlp
   ```

2. Install the project dependencies from the repository root.

   ```bash
   npm install
   ```

3. Create `config.json` in the project root. Replace the placeholders and list only trusted users in `acceptedAuthors`. These users can ask the bot to open files and URLs accessible from the host.

   ```json
   {
     "token": "YOUR_DISCORD_USER_TOKEN",
     "prefix": "$",
     "acceptedAuthors": ["YOUR_DISCORD_USER_ID"],
     "height": 1080,
     "fps": 30,
     "bitrateVideo": 5000,
     "bitrateVideoMax": 7500,
     "videoCodec": "H264",
     "includeAudio": true
   }
   ```

4. Build and start the bot.

   ```bash
   npm run build
   npm start
   ```

   For development, run `npm run dev` to restart automatically when the code changes.

## Try pause and resume

Join a voice channel, then send each command separately in a server text channel. Replace the sample path with a video on the bot’s host. Wait for playback to start before sending `$pause`.

```text
$join
$play /srv/videos/example.mp4
$pause
$time
$status
$resume
$stop
```

**Pause** saves the source, mode and estimated position in memory, ends the video stream and stays in voice. Check the saved time with `$time`. Pausing leaves the queue intact and prevents looping until playback resumes.

**Resume** with `$resume` or `$unpause`. The bot opens the original source again and starts a fresh stream at the saved position. Startup can take a few seconds and viewers may need to rejoin the stream. A pending `$seek` is reserved for the next ordinary start, so it does not override the saved position.

**Jump forward** with `$skip <duration>`. At 00:12:34, sending `$skip 1m30s` stops the stream and restarts the same video at 00:14:04. If paused, the bot adds the duration to the saved position and starts playback. A pending `$seek` stays available for your next ordinary start. Use `$qs` to move to the next queued video instead.

**Discard the saved position** with `$stop`, `$leave`, `$replay`, a skip or a new video. Restarting the bot also clears it.

This works best with seekable files and on-demand videos. Live feeds and servers that reject seeking may restart at the live edge or fail. The saved position uses the playback clock, so buffering can shift the restart point slightly.

## Command reference

The default prefix is `$`. Only users listed in `acceptedAuthors` can issue commands. The bot ignores direct messages. Angle brackets mark required arguments and square brackets mark optional ones.

### Playback and voice

| Command | Action |
| --- | --- |
| `$join [channel_id]` | Join your voice channel or the channel with the specified ID. |
| `$play <url>` or `$live <url>` | Share a URL or local video path via Go Live. |
| `$cam <url>` | Stream the video as a camera feed. |
| `$pause` | Save the position and stop streaming while staying in voice. |
| `$skip <duration>` | Jump forward from the current or paused position and replay immediately. Examples include `30`, `30s`, `1:30`, and `10m03s`. |
| `$resume` or `$unpause` | Restart the video at the saved position. |
| `$stop` | End playback and stay in the voice channel. |
| `$replay` or `$r` | Restart the last stream in its original mode. |
| `$leave` | Stop playback and disconnect from voice. |

### Settings

Volume and quality changes apply when a stream starts. To apply them to the current video, restart it with `$replay`. Resuming a paused video also applies updated settings.

| Command | Action |
| --- | --- |
| `$volume [0-200]`, `$vol`, `$v` | Show the volume or set a percentage. The default is 100. |
| `$seek <time>` | Set a one-time start position for the next stream. Use `10:08:00`, `10h08m00s`, `1:30`, or seconds. |
| `$seek reset` | Clear the pending start position. |
| `$loop` | Toggle automatic replay. Queued videos play first. |
| `$quality list` | List output presets and bitrates. |
| `$quality info` | Show the selected output settings and codec. |
| `$quality <preset> [restart]` | Select a preset. For example, `$quality 720p restart` restarts the last stream immediately. |
| `$quality set <param> <value>` | Set `fps` (1–120), `res` or `height` (144–4320 pixels), `bitrate`, or `maxbitrate` (kbps). |

`$seek 10h08m00s` and `$seek 10:08:00` both start the next video at 10 hours and 8 minutes. Omit any unused units and keep the remaining units in order without spaces. For example, `$seek 10m03s` equals `$seek 10:03`, `$seek 10m` equals `$seek 600`, and `$seek 3s` equals `$seek 03`. Then send `$play` or `$replay`.

Available presets are `360p`, `480p`, `720p`, `720p50`, `720p60`, `1080p`, `1080p50`, `1080p60`, and `4k`. The 4K preset uses 30 FPS. The current yt-dlp selector requests up to 1080p at 30 FPS. Higher output settings cannot restore detail or frames missing from the source.

### Queue

| Command | Action |
| --- | --- |
| `$queue add <url> [cam]` or `$qa` | Append a video. Include `cam` for camera mode. |
| `$queue list` or `$ql` | Show the numbered queue. |
| `$queue skip` or `$qs` | Play the next item or stop if the queue is empty. |
| `$queue remove <number>` | Remove an item by its position, starting at 1. |
| `$queue clear` or `$qc` | Remove all waiting items. |

Use `$q` as a shortcut for `$queue`. Adding a video to an idle queue does not start playback. Send `$qs` to play the first item.

### Check the current video position

Send `$time` or `$timestamp` during playback. For example, **⏱️ Position · 00:12:34** means 12 minutes and 34 seconds into the video. The position freezes while paused and resets when a new video starts. A start time applied with `$seek` is included. Setting a seek for the next video leaves the current position unchanged.

The bot estimates position from elapsed playback time. Buffering and Discord latency can cause a difference from what viewers see. For live sources, the time is relative to the stream session.

### Status and server commands

| Command | Action |
| --- | --- |
| `$time` or `$timestamp` | Show the estimated playback position in `HH:MM:SS`. |
| `$status` | Show playback state, loop mode, queue length, and selected settings. |
| `$np` | Show the current or most recent source, mode, playback state, and settings. |
| `$help` | Show the in-chat command summary. |
| `$invite <link>` or `$joinserver <link>` | Join a server with an invite link or code. |
| `$ticker` | Toggle live football scores in the account’s activity. |
| `$ticker list` | List available competitions. |
| `$ticker <league>` | Start a ticker for a competition, such as `$ticker cl` for the Champions League. |

## Troubleshooting

- **The bot ignores commands.** Check the prefix, confirm your user ID is in `acceptedAuthors`, and send the command in a server channel.
- **Pause reports no active stream.** Wait for playback to start. URL extraction may still be running.
- **YouTube playback fails.** Check the console for yt-dlp errors and update the executable the bot uses. On Linux, check that a local copy is executable with `ls -l ./yt-dlp`. If needed, run `chmod +x ./yt-dlp`.
- **An invite returns `CAPTCHA_SOLVER_NOT_IMPLEMENTED`.** Open the invite in the official Discord client and join manually.
- **The console logs `[WebRTC] Ignoring known library bug: destroyed peer connection`.** This can happen when stopping or replacing a stream. If the next stream plays normally, no action is needed.

## Credits

The bot uses [discord-video-stream](https://github.com/Discord-RE/Discord-video-stream) for Discord streaming, [FFmpeg](https://ffmpeg.org/) for media processing, and [yt-dlp](https://github.com/yt-dlp/yt-dlp) for URL extraction.
