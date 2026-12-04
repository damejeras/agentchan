# agentchan

An MCP server that lets one coding agent talk to another: Antigravity (`agy`), Claude Code, Codex or Grok.
It gives one tool for each agent that is installed and signed in, plus two tools that work
like Go channels:

- `agy(message, cwd?, channel?)`, `claude(…)`, `codex(…)`, `grok(…)` send a message and return a channel id
  at once. Without `channel`, the message starts a new session in the folder `cwd`, an absolute
  path. With `channel`, it is a follow-up and runs in the folder of that channel.
- `receive(channels)` waits for the first reply on any of the channels, up to 50 s.
- `close(channel)` stops the agent and ends the channel.

Each channel is one agent session. Each message runs `agy --input-format stream-json`, `claude -p`, `codex exec` or `grok --prompt-file`
in the folder of its channel, with permission checks off, and with the settings that agent already has.

## Install

Linux and macOS, prebuilt:

```sh
curl --proto '=https' --tlsv1.2 -LsSf https://github.com/damejeras/agentchan/releases/latest/download/agentchan-installer.sh | sh
```

With npm, which downloads the same prebuilt binary:

```sh
npm install -g agentchan
```

From source:

```sh
cargo install agentchan
```

The server offers every agent that is installed and signed in when it starts.

```sh
# Claude Code
claude mcp add --scope user agentchan -- agentchan
# or, without installing it first
claude mcp add --scope user agentchan -- npx -y agentchan
```

```toml
# Codex: ~/.codex/config.toml
[mcp_servers.agentchan]
command = "agentchan"
```

## Security

The called agent runs with permission checks off. It can read, write and run anything
in the folder that the caller gives without asking. Any agent that can call agentchan gets
that access.

When a turn ends, and when a channel closes or the server stops, agentchan kills the agent's
process group. A process that the agent moved to a different process group keeps running.

## Test

```sh
cargo test                 # fake agents, no plan limits used
cargo test -- --ignored    # the real CLIs that are signed in
```

## Cost

Each message uses the called agent's own login and plan limits.
Each message starts a new process that loads that agent's full configuration again.

## Links

- MCP Registry name: `mcp-name: io.github.damejeras/agentchan`
