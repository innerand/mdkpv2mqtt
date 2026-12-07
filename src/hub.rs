//! Command/state glue (Step H4): MQTT command → serial TX mapping,
//! optimistic state publish, state file persistence.

use crate::config::Config;
use crate::mqtt::{self, MqttRequest};
use crate::serial::SerialWriter;
use crate::state::State;
use std::path::PathBuf;
use tokio::sync::mpsc;

/// Hub event loop state: everything the glue needs to function.
pub struct Hub {
    pub cfg: Config,
    pub state: State,
    pub state_path: PathBuf,
    pub serial: SerialWriter,
    pub mqtt: mpsc::Sender<MqttRequest>,
}

impl Hub {
    pub fn new(
        cfg: Config,
        state: State,
        state_path: PathBuf,
        serial: SerialWriter,
        mqtt: mpsc::Sender<MqttRequest>,
    ) -> Self {
        Self { cfg, state, state_path, serial, mqtt }
    }

    /// An inbound MQTT command arrived. Payload validation is the
    /// security boundary: nothing unvalidated reaches the serial port.
    pub fn mqtt_sender(&self) -> &mpsc::Sender<MqttRequest> {
        &self.mqtt
    }

    /// Publish helper (retained).
    pub async fn publish(&self, topic: &str, payload: &str) {
        let _ = self
            .mqtt
            .send(MqttRequest::Publish {
                topic: topic.to_string(),
                payload: payload.to_string(),
            })
            .await;
    }

    pub async fn handle_mqtt(&mut self, topic: &str, payload: &str) {
        if let Some(rest) = topic.strip_prefix(&format!("{}/cover/", mqtt::TOPIC_PREFIX)) {
            // rest: "<g>/command", "<g>/button/<name>/press", or an
            // "all/..." pseudo-group (no <g> in the toml, addressed by
            // the firmware's group-list serial form).
            if let Some(cmd) = rest.strip_suffix("/command") {
                self.cover_command(cmd, payload).await;
            } else if let Some((g, name)) = split_button(rest) {
                self.button_press(g, name).await;
            }
        } else if topic == format!("{}/all/command", mqtt::TOPIC_PREFIX) {
            self.all_command(payload).await;
        } else if let Some(rest) =
            topic.strip_prefix(&format!("{}/all/button/", mqtt::TOPIC_PREFIX))
        {
            // rest: "<name>/press"
            if let Some(name) = rest.strip_suffix("/press") {
                self.all_button(name).await;
            }
        } else if topic == format!("{}/leds/set", mqtt::TOPIC_PREFIX) {
            self.leds_set(payload).await;
        } else if topic == format!("{}/sniff/set", mqtt::TOPIC_PREFIX) {
            // Reserved future hook: accept HA toggles but stay OFF.
            tracing::debug!("sniff/set ignored (reserved no-op)");
            let _ = self
                .mqtt
                .send(MqttRequest::Publish {
                    topic: format!("{}/sniff/state", mqtt::TOPIC_PREFIX),
                    payload: "OFF".into(),
                })
                .await;
        } else if topic == format!("{}/tx_power/set", mqtt::TOPIC_PREFIX) {
            self.tx_power_set(payload).await;
        } else if topic == format!("{}/provision/set", mqtt::TOPIC_PREFIX) {
            match mqtt::validate_provision(payload) {
                Some(serial_cmd) => {
                    tracing::info!("provision scan armed via MQTT: {payload:?}");
                    self.send_serial(&serial_cmd);
                }
                None => tracing::warn!("dropped invalid provision payload {payload:?}"),
            }
        } else {
            tracing::debug!("unhandled topic: {topic}");
        }
    }

    /// tx_power/set: payload is a dBm string from TX_POWER_OPTIONS.
    /// Forwarded to the dongle as `POWER <dbm>`; the dongle's
    /// `power: <dbm> dBm` reply updates tx_power/state (authoritative).
    async fn tx_power_set(&mut self, payload: &str) {
        let dbm = payload.trim();
        if !mqtt::TX_POWER_OPTIONS.contains(&dbm) {
            tracing::warn!("dropped invalid tx power {dbm:?}");
            return;
        }
        if self.send_serial(&format!("POWER {dbm}")) {
            // Optimistic echo so the select snaps immediately; the
            // dongle reply re-publishes the same value (or the last
            // valid one if the radio rejected it).
            self.publish(&format!("{}/tx_power/state", mqtt::TOPIC_PREFIX), dbm)
                .await;
        }
    }

    /// cover/<g>/command: payload OPEN | CLOSE | STOP. Stateless: we
    /// publish no cover state (blinds give no feedback), so the
    /// command just forwards to serial.
    async fn cover_command(&mut self, group_str: &str, payload: &str) {
        let Some(group) = self.parse_group(group_str) else {
            tracing::warn!("command for unconfigured group {group_str:?}");
            return;
        };
        let serial_cmd = match payload {
            "OPEN" => "open",
            "CLOSE" => "close",
            "STOP" => "stop",
            other => {
                tracing::warn!("dropped invalid cover payload {other:?} for group {group}");
                return;
            }
        };
        self.send_serial(&format!("TX {serial_cmd} {group}"));
    }

    /// cover/<g>/button/<name>/press: any payload accepted (HA sends
    /// the configured payload_press); the name selects the command.
    async fn button_press(&mut self, group_str: &str, name: &str) {
        let Some(group) = self.parse_group(group_str) else {
            tracing::warn!("button for unconfigured group {group_str:?}");
            return;
        };
        let serial_cmd = match name {
            "favorite" => "favorite",
            "slow-open" => "open-slow",
            "slow-close" => "close-slow",
            other => {
                tracing::warn!("unknown button {other:?} for group {group}");
                return;
            }
        };
        // Buttons don't change open/closed state (favorite/slow are
        // partial moves) — state stays as-is, except we mark stopped?
        // Plan decision: buttons don't update cover state.
        self.send_serial(&format!("TX {serial_cmd} {group}"));
    }

    /// all/command: stateless all-blinds cover (HA `all` entity).
    /// Payload OPEN|CLOSE|STOP → the firmware's `all` serial group
    /// shorthand, which transmits ONE frame listing groups 1..=6 —
    /// exactly what the physical remote sends in all-mode.
    async fn all_command(&mut self, payload: &str) {
        let serial_cmd = match payload {
            "OPEN" => "open",
            "CLOSE" => "close",
            "STOP" => "stop",
            other => {
                tracing::warn!("dropped invalid all payload {other:?}");
                return;
            }
        };
        self.send_serial(&format!("TX {serial_cmd} all"));
    }

    /// all/button/<name>/press: buttons for the all-blinds commands
    /// that have no cover-card equivalent (favorite/slow).
    async fn all_button(&mut self, name: &str) {
        let serial_cmd = match name {
            "favorite" => "favorite",
            "slow-open" => "open-slow",
            "slow-close" => "close-slow",
            other => {
                tracing::warn!("unknown all button {other:?}");
                return;
            }
        };
        self.send_serial(&format!("TX {serial_cmd} all"));
    }

    /// leds/set: payload ON | OFF → serial `LEDS on|off`, mirror +
    /// publish leds/state, persist. settings.leds mirrors dark mode:
    /// true = LEDs off.
    async fn leds_set(&mut self, payload: &str) {
        let on = match payload {
            "ON" => true,
            "OFF" => false,
            other => {
                tracing::warn!("dropped invalid leds payload {other:?}");
                return;
            }
        };
        if !self.send_serial(if on { "LEDS on" } else { "LEDS off" }) {
            return;
        }
        self.state.settings.leds = !on;
        self.save_state();
        let _ = self
            .mqtt
            .send(MqttRequest::Publish {
                topic: format!("{}/leds/state", mqtt::TOPIC_PREFIX),
                payload: if on { "ON" } else { "OFF" }.into(),
            })
            .await;
    }

    /// Serial line handler (H4 additions): `leds: on|off` reports,
    /// `TX ok:` confirmations (state already set optimistically).
    pub async fn handle_serial(&mut self, line: &str) {
        if let Some(rest) = line.strip_prefix("power: ") {
            // `power: <dbm> dBm` — authoritative TX power from the
            // dongle (reply to POWER set/query and the boot report).
            let dbm = rest.trim().trim_end_matches(" dBm").to_string();
            if mqtt::TX_POWER_OPTIONS.contains(&dbm.as_str()) {
                self.publish(&format!("{}/tx_power/state", mqtt::TOPIC_PREFIX), &dbm)
                    .await;
            } else {
                tracing::debug!("unparseable power line: {line}");
            }
        } else if let Some(rest) = line.strip_prefix("leds: ") {
            let on = rest.trim() == "on";
            // Firmware reports the current LED state; sync the mirror.
            // settings.leds = dark mode = !on.
            if self.state.settings.leds != !on {
                self.state.settings.leds = !on;
                self.save_state();
            }
            let _ = self
                .mqtt
                .send(MqttRequest::Publish {
                    topic: format!("{}/leds/state", mqtt::TOPIC_PREFIX),
                    payload: if on { "ON" } else { "OFF" }.into(),
                })
                .await;
        } else if line.starts_with("TX ok:") {
            tracing::debug!("serial confirm: {line}");
        }
        // Everything else (ver/cfg/scan/NET=) stays in main::handle_line
        // H2/H3 logic; H4 owns only leds + TX ok handling.
    }

    /// Called on every serial (re)connect: reapplies the dark-mode
    /// mirror and republishes the re-derived provision state, so a
    /// dongle reboot cannot leave a stale retained `armed N`
    /// (review finding #10).
    pub async fn on_serial_connected(&mut self) {
        if self.state.settings.leds {
            let _ = self.serial.send("LEDS off");
        }
        let _ = self.serial.send("CFG?");
        // Query TX power so the select shows the real value (the
        // dongle also prints it at boot, but a reconnect query keeps
        // the state fresh and clears any stale retained value).
        let _ = self.serial.send("POWER?");
        let _ = self
            .mqtt
            .send(MqttRequest::Publish {
                topic: format!("{}/provision/state", mqtt::TOPIC_PREFIX),
                payload: "idle".into(),
            })
            .await;
    }

    /// MQTT connection (re)established: republish the whole retained
    /// world. A clean-session reconnect or a same-client-ID takeover
    /// (systemd restart overlap) drops queued publishes and fires the
    /// old connection's LWT, leaving a stale retained `offline` —
    /// republishing here is the only thing that repairs that from
    /// inside.
    pub async fn on_mqtt_connected(&self, provision_state: &str) {
        self.publish(&mqtt::status_topic(), "online").await;
        for (topic, payload) in mqtt::discovery_payloads(&self.cfg) {
            self.publish(&topic, &payload).await;
        }
        self.publish(
            &format!("{}/provision/state", mqtt::TOPIC_PREFIX),
            provision_state,
        )
        .await;
        self.publish_states().await;
    }

    fn parse_group(&self, s: &str) -> Option<u8> {
        let n: u8 = s.parse().ok()?;
        self.cfg.groups.contains_key(&n).then_some(n)
    }

    fn send_serial(&self, cmd: &str) -> bool {
        match self.serial.send(cmd) {
            Ok(()) => {
                tracing::info!("serial → {cmd}");
                true
            }
            Err(e) => {
                tracing::warn!("serial send failed: {e:#}");
                false
            }
        }
    }

    fn save_state(&self) {
        if let Err(e) = self.state.save(&self.state_path) {
            tracing::warn!("state save failed: {e:#}");
        }
    }

    /// Publish all current states (used at startup after discovery).
    pub async fn publish_states(&self) {
        // Cover states: none — the cover entities are stateless (no
        // state_topic; optimistic false → assumed_state in HA, which
        // keeps both direction controls enabled).
        // The TX power state is filled in by the dongle's `power:`
        let _ = self
            .mqtt
            .send(MqttRequest::Publish {
                topic: format!("{}/leds/state", mqtt::TOPIC_PREFIX),
                payload: if self.state.settings.leds { "OFF" } else { "ON" }.into(),
            })
            .await;
        let _ = self
            .mqtt
            .send(MqttRequest::Publish {
                topic: format!("{}/sniff/state", mqtt::TOPIC_PREFIX),
                payload: "OFF".into(),
            })
            .await;
    }
}

/// Split "3/button/favorite/press" → (group, name).
fn split_button(rest: &str) -> Option<(&str, &str)> {
    let (g, tail) = rest.split_once("/button/")?;
    let name = tail.strip_suffix("/press")?;
    Some((g, name))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hub(groups: &[(u8, &str)]) -> Hub {
        use serde::Deserialize;
        let mut raw = String::from("serial_port = \"/dev/null\"\n[groups]\n");
        for (n, name) in groups {
            raw.push_str(&format!("{n} = {{ name = \"{name}\" }}\n"));
        }
        let cfg: Config = Config::deserialize(toml::Deserializer::new(raw.as_str())).unwrap();
        Hub {
            cfg,
            state: State::default(),
            state_path: PathBuf::from("/dev/null"),
            serial: crate::serial::SerialWriter::connected_for_test(),
            mqtt: tokio::sync::mpsc::channel(64).0,
        }
    }

    #[test]
    fn split_button_paths() {
        assert_eq!(
            split_button("3/button/favorite/press"),
            Some(("3", "favorite"))
        );
        assert_eq!(
            split_button("2/button/slow-open/press"),
            Some(("2", "slow-open"))
        );
        assert_eq!(split_button("2/command"), None);
        assert_eq!(split_button("button/x/press"), None);
    }

    #[test]
    fn parse_group_only_configured() {
        let h = hub(&[(1, "Left"), (2, "Right")]);
        assert_eq!(h.parse_group("1"), Some(1));
        assert_eq!(h.parse_group("3"), None);
        assert_eq!(h.parse_group("abc"), None);
    }

    #[tokio::test]
    async fn all_command_sends_tx_all() {
        let mut h = hub(&[(1, "Left")]);
        h.handle_mqtt("mdkpv2mqtt/all/command", "OPEN").await;
        h.handle_mqtt("mdkpv2mqtt/all/command", "STOP").await;
        h.handle_mqtt("mdkpv2mqtt/all/command", "down; rm -rf /")
            .await;
        let sent = h.serial.sent_lines();
        assert_eq!(sent, vec!["TX open all", "TX stop all"]);
    }

    #[tokio::test]
    async fn all_button_sends_tx_all() {
        let mut h = hub(&[(1, "Left")]);
        h.handle_mqtt("mdkpv2mqtt/all/button/favorite/press", "PRESS")
            .await;
        h.handle_mqtt("mdkpv2mqtt/all/button/unknown/press", "PRESS")
            .await;
        let sent = h.serial.sent_lines();
        assert_eq!(sent, vec!["TX favorite all"]);
    }

    #[tokio::test]
    async fn cover_command_sends_tx_and_stays_stateless() {
        let mut h = hub(&[(1, "Left")]);
        h.cover_command("1", "CLOSE").await;
        h.cover_command("1", "STOP").await;
        h.cover_command("1", "OPEN").await;
        // Stateless: commands never touch cover_states.
        assert!(!h.state.cover_states.contains_key(&1));
        // Invalid payload: dropped.
        h.cover_command("1", "OPEN; rm -rf /").await;
        // Unconfigured group: ignored.
        h.cover_command("9", "OPEN").await;
        assert!(!h.state.cover_states.contains_key(&9));
    }

    #[tokio::test]
    async fn leds_set_mirrors_dark_mode() {
        let mut h = hub(&[(1, "Left")]);
        h.leds_set("OFF").await; // LEDs off → dark mode true
        assert!(h.state.settings.leds);
        h.leds_set("ON").await;
        assert!(!h.state.settings.leds);
        h.leds_set("GARBAGE").await; // dropped, mirror unchanged
        assert!(!h.state.settings.leds);
    }

    /// Security boundary regression (#14): whatever arrives on any
    /// topic with any payload, only allowlisted serial lines may ever
    /// leave for the dongle.
    #[tokio::test]
    async fn mqtt_boundary_only_allowlisted_serial_lines() {
        let mut h = hub(&[(1, "Left"), (2, "Right")]);
        // Valid commands produce the expected lines.
        h.handle_mqtt("mdkpv2mqtt/cover/1/command", "OPEN").await;
        h.handle_mqtt("mdkpv2mqtt/cover/2/command", "CLOSE").await;
        h.handle_mqtt("mdkpv2mqtt/cover/1/button/favorite/press", "PRESS")
            .await;
        h.handle_mqtt("mdkpv2mqtt/cover/1/button/slow-open/press", "PRESS")
            .await;
        h.handle_mqtt("mdkpv2mqtt/leds/set", "ON").await;
        h.handle_mqtt("mdkpv2mqtt/provision/set", "scan 45").await;
        // Attacker-ish inputs: unknown topics, unconfigured groups,
        // garbage payloads, injection attempts.
        h.handle_mqtt("mdkpv2mqtt/cover/9/command", "OPEN\nTX favorite 1")
            .await;
        h.handle_mqtt("mdkpv2mqtt/cover/1/command", "OPEN; rm -rf /").await;
        h.handle_mqtt("mdkpv2mqtt/cover/1/button/favorite/press", "../../..")
            .await;
        h.handle_mqtt("mdkpv2mqtt/leds/set", "on\nTX open 1").await;
        h.handle_mqtt("mdkpv2mqtt/provision/set", "scan; reboot").await;
        h.handle_mqtt("mdkpv2mqtt/sniff/set", "ON").await; // reserved no-op
        h.handle_mqtt("mdkpv2mqtt/totally/unknown", "TX favorite 1").await;
        h.handle_mqtt("homeassistant/cover/x/config", "{}").await;

        let sent = h.serial.sent_lines();
        let expected = [
            "TX open 1",
            "TX close 2",
            "TX favorite 1",
            "TX open-slow 1",
            "LEDS on",
            "SCAN 45",
        ];
        for line in &sent {
            assert!(
                expected.contains(&line.as_str()),
                "unexpected serial line: {line:?}"
            );
            assert!(!line.contains('\n') && !line.contains(';'));
        }
        for e in expected {
            assert!(sent.iter().any(|l| l == e), "missing: {e}, got {sent:?}");
        }
    }

    /// #2 regression: commands must not update state while the
    /// serial link is down (send errors, guard fires).
    #[tokio::test]
    async fn commands_dropped_while_serial_disconnected() {
        let mut h = hub(&[(1, "Left")]);
        h.serial = crate::serial::SerialWriter::disconnected_for_test();
        h.handle_mqtt("mdkpv2mqtt/cover/1/command", "OPEN").await;
        assert!(!h.state.cover_states.contains_key(&1),
            "state must not update for a command that never left the host");
        h.handle_mqtt("mdkpv2mqtt/leds/set", "OFF").await;
        assert!(!h.state.settings.leds, "leds mirror must not flip either");
    }

    /// #10 regression: a dongle reboot mid-scan must not leave the
    /// retained provision state lying about an armed scan.
    #[tokio::test]
    async fn serial_reconnect_resets_stale_armed_provision() {
        let mut h = hub(&[(1, "Left")]);
        let (tx, mut rx) = tokio::sync::mpsc::channel::<MqttRequest>(64);
        h.mqtt = tx;
        h.on_serial_connected().await; // hook: publishes re-derived state
                                       // drain the mqtt channel: expect provision idle republished
        let mut seen_idle = false;
        while let Ok(req) = rx.try_recv() {
            let MqttRequest::Publish { topic, payload } = req;
            if topic.ends_with("provision/state") && payload == "idle" {
                seen_idle = true;
            }
        }
        assert!(seen_idle);
    }
}
