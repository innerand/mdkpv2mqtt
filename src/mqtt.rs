//! MQTT link: rumqttc AsyncClient, LWT, HA discovery, subscriptions
//! (Step H3). Topic map lives in PLAN.md; prefix `mdkpv2mqtt/`.

use crate::config::Config;
use anyhow::Result;
use rumqttc::{AsyncClient, Event, MqttOptions, Packet, QoS};
use tokio::sync::mpsc;

pub const TOPIC_PREFIX: &str = "mdkpv2mqtt";

/// TX power options (dBm) the nRF52840 radio supports (firmware's
/// `POWER` command accepts exactly these).
pub const TX_POWER_OPTIONS: [&str; 14] = [
    "-40", "-20", "-16", "-12", "-8", "-4", "0", "2", "3", "4", "5", "6", "7", "8",
];

/// Outgoing requests from the event loop to the MQTT task.
#[derive(Debug)]
pub enum MqttRequest {
    /// Publish a retained state payload.
    Publish { topic: String, payload: String },
}

/// Inbound: a payload arrived on a subscribed command topic.
#[derive(Debug)]
pub struct MqttCommand {
    pub topic: String,
    pub payload: String,
}

/// Inbound: the MQTT connection was (re)established. The hub must
/// republish its retained world — the broker forgets session state on
/// a clean-session reconnect, and a same-client-ID takeover (e.g.
/// systemd restart overlap) aborts the old connection and fires its
/// LWT, leaving a stale retained `offline` behind. Subscriptions are
/// re-issued inside the mqtt task; retained publishes belong to the
/// hub, hence this event.
#[derive(Debug)]
pub struct MqttConnected;

/// Spawn the MQTT client. Returns (request sender, command receiver).
/// Owns the rumqttc eventloop; publishes are fire-and-forget queued.
pub fn spawn(
    cfg: &Config,
) -> Result<(
    mpsc::Sender<MqttRequest>,
    mpsc::Receiver<MqttCommand>,
    mpsc::Receiver<MqttConnected>,
)> {
    // Client id: unique per serial port (a fixed id would let a second
    // instance flap the first's connection — review finding #8).
    let client_id = format!(
        "mdkpv2mqtt-{}",
        slug(cfg.serial_port.rsplit('/').next().unwrap_or("x"))
    );
    let mut opts = MqttOptions::new(client_id, &cfg.mqtt.host, cfg.mqtt.port);
    // LWT: broker publishes `offline` on status if we die ungracefully.
    opts.set_last_will(rumqttc::LastWill::new(
        status_topic(),
        "offline",
        QoS::AtLeastOnce,
        true,
    ));
    if let (Some(u), Some(p)) = (&cfg.mqtt.username, &cfg.mqtt.password) {
        opts.set_credentials(u, p);
    }

    let (client, mut eventloop) = AsyncClient::new(opts, 64);
    let (req_tx, mut req_rx) = mpsc::channel::<MqttRequest>(256);
    let (cmd_tx, cmd_rx) = mpsc::channel::<MqttCommand>(256);
    let (conn_tx, conn_rx) = mpsc::channel::<MqttConnected>(8);

    tokio::spawn(async move {
        // Subscriptions are (re-)established on every ConnAck:
        // rumqttc 0.24 uses clean sessions by default and re-queues
        // only in-flight publishes on reconnect — subscribes must be
        // re-issued or inbound commands die after a broker restart
        // (review finding #1).
        const SUBSCRIBE_TOPICS: [&str; 7] = [
            "mdkpv2mqtt/cover/+/command",
            "mdkpv2mqtt/cover/+/button/+/press",
            "mdkpv2mqtt/all/command",
            "mdkpv2mqtt/all/button/+/press",
            "mdkpv2mqtt/leds/set",
            "mdkpv2mqtt/provision/set",
            "mdkpv2mqtt/tx_power/set",
        ];

        loop {
            // Serve the eventloop and the request queue; both are
            // mandatory for progress, so a plain select with both
            // arms continuing is fine.
            //
            // NOTE: `poll()` cancellation in this select can, per
            // rumqttc's read-batch-then-flush-acks flow, drop the
            // PUBACK for an inbound QoS 1 command after it was read
            // but before acks flush; the broker then redelivers and
            // the command runs twice. All current commands are
            // idempotent (OPEN/CLOSE/STOP/LEDS are absolute, not
            // relative), so this is accepted; a future non-
            // idempotent command must not rely on this loop
            // (review finding #12).
            tokio::select! {
                req = req_rx.recv() => {
                    let Some(req) = req else { break; };
                    match req {
                        MqttRequest::Publish { topic, payload } => {
                            if let Err(e) = client
                                .publish(&topic, QoS::AtLeastOnce, true, payload.as_bytes())
                                .await
                            {
                                tracing::warn!("publish {topic} failed: {e:#}");
                            }
                        }
                    }
                }
                ev = eventloop.poll() => {
                    match ev {
                        Ok(Event::Incoming(Packet::ConnAck(_))) => {
                            tracing::info!("mqtt connected; (re)subscribing");
                            for t in SUBSCRIBE_TOPICS {
                                if let Err(e) = client.subscribe(t, QoS::AtLeastOnce).await {
                                    tracing::warn!("subscribe {t} failed: {e:#}");
                                }
                            }
                            // Tell the hub AFTER subscribes are queued:
                            // republishing status/discovery/states must
                            // not overtake the subscription setup.
                            let _ = conn_tx.send(MqttConnected).await;
                        }
                        Ok(Event::Incoming(Packet::Publish(p))) => {
                            let payload = String::from_utf8_lossy(&p.payload).into_owned();
                            let _ = cmd_tx
                                .send(MqttCommand { topic: p.topic.clone(), payload })
                                .await;
                        }
                        Ok(_) => {}
                        Err(e) => {
                            // rumqttc reconnects internally on next poll;
                            // log and keep polling.
                            tracing::warn!("mqtt eventloop error: {e:#}");
                        }
                    }
                }
            }
        }
        tracing::info!("mqtt task exiting");
    });

    Ok((req_tx, cmd_rx, conn_rx))
}

pub fn status_topic() -> String {
    format!("{TOPIC_PREFIX}/status")
}

// ---------------------------------------------------------------------------
// HA discovery payloads (retained). Standard MQTT discovery schema.
// ---------------------------------------------------------------------------

/// Entity name helper: "Left blind" → unique suffix "left-blind".
/// Also used by config validation to reject slug collisions and
/// topic-hostile characters (#7).
pub fn slug(name: &str) -> String {
    name.trim().to_lowercase().replace(' ', "-")
}

/// Build all discovery configs for the configured groups.
pub fn discovery_payloads(cfg: &Config) -> Vec<(String, String)> {
    let prefix = &cfg.hass.discovery_prefix;
    let mut out = Vec::new();

    for (num, g) in &cfg.groups {
        let name = &g.name;
        let s = slug(name);
        let base = format!("{TOPIC_PREFIX}/cover/{num}");
        let uid = format!("{TOPIC_PREFIX}_cover_{s}");

        // Stateless cover entity (no position feedback — user
        // decision, option A): no state_topic / position_topic and
        // optimistic: false → HA marks the entity assumed_state, which
        // keeps BOTH up and down controls always enabled (frontend
        // disables them only on fully-open/closed/opening/closing when
        // NOT assumed). Publishing a constant state was tried first
        // ("opening") but `opening` greys out the up button.
        out.push((
            format!("{prefix}/cover/{TOPIC_PREFIX}/cover_{s}/config"),
            serde_json::json!({
                "name": name,
                "unique_id": uid,
                "command_topic": format!("{base}/command"),
                "payload_open": "OPEN",
                "payload_close": "CLOSE",
                "payload_stop": "STOP",
                "optimistic": false,
                "availability_topic": status_topic(),
                "device": device_info(cfg),
                "child_device": {
                    "identifiers": [format!("{TOPIC_PREFIX}_blind_{num}")],
                    "name": name,
                },
            })
            .to_string(),
        ));

        // Buttons for the commands that have no cover-card
        // equivalent (favorite/slow-open/slow-close). Up/down/stop are
        // always enabled on the assumed_state cover card — dedicated
        // buttons for them would be duplicates.
        for (bn, label) in [
            ("favorite", "Favorite"),
            ("slow-open", "Slow open"),
            ("slow-close", "Slow close"),
        ] {
            out.push((
                format!("{prefix}/button/{TOPIC_PREFIX}/cover_{s}_{bn}/config"),
                serde_json::json!({
                    "name": format!("{name} {label}"),
                    "unique_id": format!("{uid}_{bn}"),
                    "command_topic": format!("{base}/button/{bn}/press"),
                    "payload_press": "PRESS",
                    "availability_topic": status_topic(),
                    "device": device_info(cfg),
                    "child_device": {
                        "identifiers": [format!("{TOPIC_PREFIX}_blind_{num}")],
                        "name": name,
                    },
                })
                .to_string(),
            ));
        }
    }

    // All-blinds pseudo-group: stateless cover (same assumed_state
    // recipe as the per-group covers) + always-available buttons.
    // The firmware's `TX <cmd> all` serial shorthand transmits ONE
    // frame listing groups 1..=6 — what the physical remote sends in
    // all-mode. Favorite included (cover card has no favorite).
    {
        let base = format!("{TOPIC_PREFIX}/all");
        let uid = format!("{TOPIC_PREFIX}_cover_all");
        out.push((
            format!("{prefix}/cover/{TOPIC_PREFIX}/cover_all/config"),
            serde_json::json!({
                "name": "All blinds",
                "unique_id": uid,
                "command_topic": format!("{base}/command"),
                "payload_open": "OPEN",
                "payload_close": "CLOSE",
                "payload_stop": "STOP",
                "optimistic": false,
                "availability_topic": status_topic(),
                "device": device_info(cfg),
                "child_device": {
                    "identifiers": [format!("{TOPIC_PREFIX}_blind_all")],
                    "name": "All blinds",
                },
            })
            .to_string(),
        ));
        // Buttons for the all-blinds commands that have no
        // cover-card equivalent — same rationale as per-group.
        for (bn, label) in [
            ("favorite", "Favorite"),
            ("slow-open", "Slow open"),
            ("slow-close", "Slow close"),
        ] {
            out.push((
                format!("{prefix}/button/{TOPIC_PREFIX}/cover_all_{bn}/config"),
                serde_json::json!({
                    "name": format!("All blinds {label}"),
                    "unique_id": format!("{uid}_{bn}"),
                    "command_topic": format!("{base}/button/{bn}/press"),
                    "payload_press": "PRESS",
                    "availability_topic": status_topic(),
                    "device": device_info(cfg),
                    "child_device": {
                        "identifiers": [format!("{TOPIC_PREFIX}_blind_all")],
                        "name": "All blinds",
                    },
                })
                .to_string(),
            ));
        }
    }

    // LEDs switch (dark mode).
    out.push((
        format!("{prefix}/switch/{TOPIC_PREFIX}_leds/config"),
        serde_json::json!({
            "name": "Dongle LEDs",
            "unique_id": format!("{TOPIC_PREFIX}_leds"),
            "state_topic": format!("{TOPIC_PREFIX}/leds/state"),
            "command_topic": format!("{TOPIC_PREFIX}/leds/set"),
            "payload_on": "ON",
            "payload_off": "OFF",
            "state_on": "ON",
            "state_off": "OFF",
            "availability_topic": status_topic(),
            "device": device_info(cfg),
            "entity_category": "config",
        })
        .to_string(),
    ));

    // Reserved sniff switch: publishes but is a documented no-op.
    out.push((
        format!("{prefix}/switch/{TOPIC_PREFIX}_sniff/config"),
        serde_json::json!({
            "name": "Sniff (reserved)",
            "unique_id": format!("{TOPIC_PREFIX}_sniff"),
            "state_topic": format!("{TOPIC_PREFIX}/sniff/state"),
            "command_topic": format!("{TOPIC_PREFIX}/sniff/set"),
            "payload_on": "ON",
            "payload_off": "OFF",
            "state_on": "ON",
            "state_off": "OFF",
            "availability_topic": status_topic(),
            "device": device_info(cfg),
            "entity_category": "config",
        })
        .to_string(),
    ));

    // TX power select: maps to the dongle's POWER <dbm> command.
    // State comes from the dongle's `power: <dbm> dBm` replies.
    out.push((
        format!("{prefix}/select/{TOPIC_PREFIX}_tx_power/config"),
        serde_json::json!({
            "name": "TX power",
            "unique_id": format!("{TOPIC_PREFIX}_tx_power"),
            "state_topic": format!("{TOPIC_PREFIX}/tx_power/state"),
            "command_topic": format!("{TOPIC_PREFIX}/tx_power/set"),
            "options": TX_POWER_OPTIONS,
            "availability_topic": status_topic(),
            "device": device_info(cfg),
            "entity_category": "config",
        })
        .to_string(),
    ));

    // Provision state sensor.
    out.push((
        format!("{prefix}/sensor/{TOPIC_PREFIX}_provision/config"),
        serde_json::json!({
            "name": "Provision state",
            "unique_id": format!("{TOPIC_PREFIX}_provision"),
            "state_topic": format!("{TOPIC_PREFIX}/provision/state"),
            "availability_topic": status_topic(),
            "device": device_info(cfg),
            "entity_category": "diagnostic",
        })
        .to_string(),
    ));

    // Provision scan button.
    out.push((
        format!("{prefix}/button/{TOPIC_PREFIX}_provision_scan/config"),
        serde_json::json!({
            "name": "Provision scan",
            "unique_id": format!("{TOPIC_PREFIX}_provision_scan"),
            "command_topic": format!("{TOPIC_PREFIX}/provision/set"),
            "payload_press": "scan",
            "availability_topic": status_topic(),
            "device": device_info(cfg),
            "entity_category": "config",
        })
        .to_string(),
    ));

    out
}

fn device_info(_cfg: &Config) -> serde_json::Value {
    serde_json::json!({
        // Neutral product name (trademark hygiene: the repo is planned
        // for public release — descriptive prose about PowerView stays
        // in README/docs, but the device identity shown in HA users'
        // UIs carries no third-party mark).
        "name": "PV Blinds Bridge",
        "identifiers": [format!("{TOPIC_PREFIX}_dongle")],
        "manufacturer": "mdk-pv",
        "model": "mdk-pv dongle bridge",
        "sw_version": env!("MDKPV2MQTT_VERSION"),
    })
}

// ---------------------------------------------------------------------------
// Provision/set payload validation (security boundary: MQTT → serial).
// ---------------------------------------------------------------------------

/// Validate a `provision/set` payload. Returns the serial command to
/// send, or None if the payload must be dropped (logged, not sent).
/// Allowed: `scan` or `scan <secs>`; secs clamped to 5..=120.
pub fn validate_provision(payload: &str) -> Option<String> {
    let p = payload.trim();
    let mut parts = p.split_ascii_whitespace();
    match (parts.next(), parts.next(), parts.next()) {
        (Some("scan"), None, None) => Some("SCAN 30".to_string()),
        (Some("scan"), Some(n), None) => {
            let secs: u64 = n.parse().ok()?;
            let clamped = secs.clamp(5, 120);
            Some(format!("SCAN {clamped}"))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(groups: &[(u8, &str)]) -> Config {
        use serde::Deserialize;
        let mut raw = String::from("serial_port = \"/dev/x\"\n[groups]\n");
        for (n, name) in groups {
            raw.push_str(&format!("{n} = {{ name = \"{name}\" }}\n"));
        }
        Config::deserialize(toml::Deserializer::new(raw.as_str())).unwrap()
    }

    #[test]
    fn provision_allowlist() {
        assert_eq!(validate_provision("scan"), Some("SCAN 30".into()));
        assert_eq!(validate_provision("scan 45"), Some("SCAN 45".into()));
        // clamp
        assert_eq!(validate_provision("scan 500"), Some("SCAN 120".into()));
        assert_eq!(validate_provision("scan 1"), Some("SCAN 5".into()));
        // rejects
        assert_eq!(validate_provision("scan abc"), None);
        assert_eq!(validate_provision("SCAN"), None);
        assert_eq!(validate_provision("reboot"), None);
        assert_eq!(validate_provision(""), None);
        assert_eq!(validate_provision("scan 10 extra"), None);
        assert_eq!(validate_provision("scan -3"), None);
    }

    #[test]
    fn discovery_topics_are_wellformed() {
        let c = cfg(&[(1, "Left blind"), (2, "Right blind")]);
        let payloads = discovery_payloads(&c);
        // 2 covers + 2×3 cover buttons + all-cover + 3 all buttons
        // + leds + sniff + provision sensor + scan btn + tx power
        // select = 17
        assert_eq!(payloads.len(), 17);
        for (topic, json) in &payloads {
            assert!(topic.starts_with("homeassistant/"), "{topic}");
            assert!(serde_json::from_str::<serde_json::Value>(json).is_ok());
        }
        // Stateless cover entities: no state topics + optimistic false
        // → assumed_state, both directions always enabled.
        let cover = payloads
            .iter()
            .find(|(t, _)| t == "homeassistant/cover/mdkpv2mqtt/cover_left-blind/config")
            .expect("cover entity present");
        let cv: serde_json::Value = serde_json::from_str(&cover.1).unwrap();
        assert_eq!(cv["optimistic"], false);
        assert!(cv.get("state_topic").is_none());
        assert!(cv.get("position_topic").is_none());
        assert!(payloads
            .iter()
            .any(|(t, _)| t == "homeassistant/button/mdkpv2mqtt/cover_left-blind_favorite/config"));
        assert!(payloads
            .iter()
            .any(|(t, _)| t == "homeassistant/select/mdkpv2mqtt_tx_power/config"));
        // All-blinds pseudo-group: stateless cover + buttons incl. favorite.
        let all = payloads
            .iter()
            .find(|(t, _)| t == "homeassistant/cover/mdkpv2mqtt/cover_all/config")
            .expect("all-cover entity present");
        let av: serde_json::Value = serde_json::from_str(&all.1).unwrap();
        assert_eq!(av["optimistic"], false);
        assert!(av.get("state_topic").is_none());
        assert!(payloads
            .iter()
            .any(|(t, _)| t == "homeassistant/button/mdkpv2mqtt/cover_all_favorite/config"));
        // Up/down/stop buttons are gone — duplicated by the
        // assumed_state cover card controls.
        for t in payloads.iter().map(|(t, _)| t.as_str()) {
            assert!(!t.contains("_up/config") && !t.contains("_down/config"));
        }
        // Child devices: per-group entities live under their blind's
        // child device; all-blinds under its own.
        for t in [
            "homeassistant/cover/mdkpv2mqtt/cover_left-blind/config",
            "homeassistant/button/mdkpv2mqtt/cover_left-blind_favorite/config",
            "homeassistant/cover/mdkpv2mqtt/cover_all/config",
            "homeassistant/button/mdkpv2mqtt/cover_all_favorite/config",
        ] {
            let (_, p) = payloads.iter().find(|(x, _)| x == t).unwrap();
            let v: serde_json::Value = serde_json::from_str(p).unwrap();
            assert!(v["child_device"]["identifiers"].is_array(), "{t}");
        }
        let (_, p) = payloads
            .iter()
            .find(|(x, _)| x == "homeassistant/sensor/mdkpv2mqtt_provision/config")
            .unwrap();
        let v: serde_json::Value = serde_json::from_str(p).unwrap();
        assert_eq!(v["entity_category"], "diagnostic");
        for t in [
            "homeassistant/switch/mdkpv2mqtt_leds/config",
            "homeassistant/button/mdkpv2mqtt_provision_scan/config",
        ] {
            let (_, p) = payloads.iter().find(|(x, _)| x == t).unwrap();
            let v: serde_json::Value = serde_json::from_str(p).unwrap();
            assert_eq!(v["entity_category"], "config", "{t}");
        }
    }
}
