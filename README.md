# Fluxer Music

A self-hosted music bot for Fluxer, written in Rust. Plays audio from YouTube, SoundCloud and other sources supported by yt-dlp. Uses LiveKit for voice and SQLite for the media cache.

## Setup

Install Rust 1.88 or newer, a C/C++ toolchain, FFmpeg with libsoxr, yt-dlp with EJS, and Deno. Build on the target machine.

```sh
cargo build --locked --release
cp config.example.toml config.local.toml
touch token
chmod 600 token config.local.toml
```

Set your Fluxer API and gateway URLs in `config.local.toml`. Copy your bot token into `token`, invite the bot to your server, and grant it access to the text and voice channels.

```sh
./target/release/fluxer-music --config config.local.toml run
```

The example uses direct media requests. Use it only with trusted users. For public servers, restrict allowed guilds and route media traffic through a proxy that blocks access to private addresses. Set `media.proxy` and turn off `media.allow_direct` to require the proxy.

## Commands

| Command | Action |
| --- | --- |
| `!play <url or title>` | Play or queue a track |
| `!play sc:<title>` | Search SoundCloud |
| `!join` / `!leave` | Join or leave voice |
| `!pause` / `!resume` | Pause or resume |
| `!skip` / `!stop` | Skip or stop |
| `!queue` / `!shuffle` | View or shuffle the queue |
| `!loop off\|track\|queue` | Repeat mode |
| `!volume 0..200` | Volume |
| `!nowplaying` | Current track |
| `!cache` / `!ping` / `!help` | Cache, connection and commands |

Cache files and track metadata survive restarts. The playback queue does not. Audio is decoded to stereo PCM and sent as Opus through LiveKit.

Run `cargo test` to check the code. The optional ignored voice test requires a local LiveKit instance.

Keep `token`, private config files and cached audio out of Git.

## Contributing

PRs, fixes and improvements are welcome. Interested in maintaining this project? Open an issue.
