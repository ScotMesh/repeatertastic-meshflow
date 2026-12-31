# AGENTS.md

Guidance for coding agents (and humans) working on repeatertastic-meshflow.

## What this is

A RepeaterTastic plugin (Plugin API v1, `github.com/ScotMesh/RepeaterTastic/pluginsdk`) that makes
each radio's relay persona a Meshflow feeder. It stands in for meshflow-bot, so the wire format
must match what meshflow-bot sends: meshflow-api is the judge.

## Layout

```
cmd/repeatertastic-meshflow   entry point and plugin.yaml (embedded; copied into the bundle)
internal/meshflow             meshflow-api client: packet JSON (MessageToDict shape), node upsert v3, WebSocket commands
internal/feeder               one reporter per radio: filtering, queue, retries, node change tracking, status
assets/logo.png               Meshflow logo (used with permission)
scripts/bundle.sh             the installable zip
```

## Commands

- `make test`: vet plus race tests. `gofmt -l .` must be empty.
- `make bundle`: the plugin zip. `make image`: the attached-mode container.

## Rules

- **Wire compatibility first.** Packet bodies copy the Meshtastic Python library's dict (camelCase,
  enum names, base64 bytes, `fromId`/`toId`, `decoded.<name>`) after meshflow-bot's sanitising.
  Node bodies use v3 `meshtastic_*` fields. Check changes against
  `meshflow-api/Meshflow/packets/serializers.py` and add a test.
- **Report only what the feeder identity would hear.** That's the radio's "Report as" identity,
  or else its relay persona. Upload a packet only when that identity is in `holders` and the
  packet is addressed to broadcast or to it. Build nodes only from those packets (and its own
  node), never from `ListNodes`/`NodeEvent`: the host's node database is shared by every
  identity. A packet from another of the site's own nodes counts once somebody repeats it (`echo`),
  not when it is sent: Meshflow's "heard" count must mean heard over the air.
- **Don't flood.** Traceroutes go through RepeaterTastic's budget. Don't add retries that transmit.
- **Never log the API key.** It travels in the WebSocket query; use `redact`.
- Commits end with the attribution lines the session asks for. `go.mod` pins a RepeaterTastic release
  tag (`github.com/ScotMesh/RepeaterTastic`); move it forward when the Plugin API gains what you need.
