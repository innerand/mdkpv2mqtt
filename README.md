# mdkpv2mqtt

Host daemon bridging the [mdk-pv](https://github.com/innerand/mkd-pv) dongle
to MQTT / Home Assistant. 

--- 
## No Slop 

### Control PowerView Gen.2 Shades via Home Assistant

#### Requirements 

- PowerView Gen.2 shades paired to a remote 'Pebble' remote control (Hunter
  Douglas, Leha, Luxaflex,..)
- [Makerdiary nRF52840 MDK USB Dongle](https://wiki.makerdiary.com/nrf52840-mdk-usb-dongle/purchase/)
- MQTT Message Broker (e.g. Eclipse Mosquitto) connected to Home Assistant
- A host for the MDK USB Dongle (near the shades to control) 

#### How To
1. Plug in the MDK USB Dongle and press its button twice to bring it into
   bootloader mode 
2. Flash the latest firmware release from [mdk-pv](https://github.com/innerand/mkd-pv) by 
   copying it to the USB mass storage device of the MDK bootloader mode
3. Setup `mdkpv2mqtt` on the host
   - Copy the configuration file to `/etc/mdkpv2mqtt/` and make your settings
   - Copy the systemd service file to `/etc/systemd/system/` (adapt it to your
     needs)
   - Copy the mdkpv2mqtt binary to `/usr/local/bin`
   - Start the mdkpv2mqtt service
4. A device 'PV Blinds Bridge' should now show up at Home Assistant at the MQTT
   Integration
   - Active the provision mode of the 'PV Blinds Bridge'. The green LED of the
     MDK USB Dongle should now blink fast 
   - Press the stop button of the 'Pebble' Remote a few times until a blue LED 
     blinks at the Dongle 
   - If the red led blinks (without blue LEDs) syncing failed, try again 
5. You should now be able to control the shades via Home Assistant 
6. You should still use the pebble remote from time to time to keep them in sync

#### Things to Know 
- The MDK Dongle mimics the pebble remote by using its addresses (those seen
  during provisioning) 
- There are counters in the remote messages which are increased when buttons
  are pressed 
- The shades remember the counter value seen last. If they counter in the
  messages diverge too far from what the shades have seen, they will drop that
  message
- Counters of the remote and the dongle therefore have to be kept in sync
- The dongle does that by always listening for commands of the remote
- The remote does not sync itself with the dongle

#### Troubleshooting 
- My Remote stopped working 
  - Check the batteries
  - Maybe its counters fall behind too far 
    - Press some buttons so its counters catch up 
    - If that does not work repair them with the shades
- The Dongle Stopped working
  - Make sure it is not too far away from the shades 
  - Eventually its counters are out of sync. Press some buttons of the remote 
  - Provision the Dongle again
---



## How it works

```
Home Assistant ──MQTT──> mdkpv2mqtt ──USB CDC serial──> mdk-pv dongle ──RF──> blinds
```

- Commands arrive on `mdkpv2mqtt/.../set|command` topics, are strictly
  validated (allowlisted payloads, configured groups only), then sent
  to the dongle as ASCII lines (`TX open 1`, `LEDS off`, `SCAN 30`).
- State is published retained so HA has full state immediately; the
  hub publishes `offline` via MQTT LWT when it stops, so HA entities
  show as unavailable.

## Quick start (dev machine)

```sh
cargo run -- --config mdkpv2mqtt.toml.example --state-file ./state.toml
```

For production install see [deploy/README.md](deploy/README.md)
(dedicated user, hardened systemd unit, mosquitto with auth).

## Configuration

Copy `mdkpv2mqtt.toml.example` and edit. Reference:

| Key | Default | Meaning |
|---|---|---|
| `serial_port` | — | Dongle device; prefer `/dev/serial/by-id/...` |
| `mqtt.host` / `mqtt.port` | `127.0.0.1` / `1883` | Broker address |
| `mqtt.username` / `mqtt.password` | none | Broker credentials (production: always set) |
| `hass.discovery_prefix` | `homeassistant` | HA discovery topic prefix |
| `[groups]` | — | `1 = { name = "..." }` per cover (groups 1..6) |
| `state_file` | `/var/lib/mdkpv2mqtt/state.toml` | Persisted mirror of cover states + settings |

## Entities

| Topic | Dir | Payload | Notes |
|---|---|---|---|
| `mdkpv2mqtt/status` | ← | `online` / `offline` | retained, LWT; republished on every MQTT (re)connect |
| `mdkpv2mqtt/cover/<g>/command` | → | `OPEN`/`CLOSE`/`STOP` | stateless (assumed_state in HA) |
| `mdkpv2mqtt/cover/<g>/button/<b>/press` | → | `PRESS` | b = `favorite` / `slow-open` / `slow-close` |
| `mdkpv2mqtt/all/command` | → | `OPEN`/`CLOSE`/`STOP` | one frame, groups 1..=6 (remote all-mode) |
| `mdkpv2mqtt/all/button/<b>/press` | → | `PRESS` | b = `favorite` / `slow-open` / `slow-close` |
| `mdkpv2mqtt/leds/set` / `leds/state` | → / ← | `ON` / `OFF` | dongle LEDs; restored on reconnect |
| `mdkpv2mqtt/provision/set` | → | `scan [secs]` | clamp 5..=120, default 30 |
| `mdkpv2mqtt/provision/state` | ← | `idle` / `armed N` / `timeout` / `adopted ...` / `provisioned` / `unprovisioned` | retained |
| `mdkpv2mqtt/sniff/set` / `sniff/state` | → / ← | `ON`/`OFF` / always `OFF` | **reserved, no-op** |

## Tradeoffs & limitations

- **Cover state is unknown, deliberately.** The blinds send no position
  feedback, so the cover entities carry no state topic and run with
  `optimistic: false` — HA marks them `assumed_state` and keeps BOTH
  direction controls always enabled. The card acts as a plain
  always-usable remote; state and position stay `unknown`.
- **Sniff switch is a no-op** (always reports `OFF`), reserved for a
  future firmware `SNIFF` command.
- **Provisioning first-press-wins.** During a scan window, the first
  groups-addressed press heard by the dongle is adopted permanently.
  Broker credentials are the authorization boundary here.
- **Slow commands (`open-slow`/`close-slow`) are unverified over the
  air** — the frames build; if a blind ignores a slow variant, treat
  that button as unverified.
- **Group numbers are the shared namespace**: blinds move only if the
  hub's `[groups]` matches the dongle's stored group mask; a mismatch
  is warned about at connect (`CFG?` re-check on every reconnect).
- Changing group numbers later orphans old HA entities (HA keys them
  by `unique_id`) — remove them via the HA UI.

## Power / resource footprint

Event-driven (tokio): measured idle draw of the daemon is
**0% CPU** (0 scheduler ticks over a 20 s window), ~**10.7 MB RSS**,
2 threads, ~0.2 wakeups/s. On an always-on host this is negligible —
even a modest 1 W of always-on CPU costs roughly €2–3/yr at typical
residential rates; this daemon contributes effectively zero to that.

## Testing

```sh
cargo test        # 8 unit tests: parsing, validation, state transitions
```
