//! mdkpv2mqtt: host daemon bridging the mdk-pv PowerView dongle
//! (USB CDC serial) to MQTT / Home Assistant.

mod config;
mod hub;
mod mqtt;
mod serial;
mod state;

use anyhow::{Context, Result};
use clap::Parser;
use std::path::PathBuf;
use tokio::sync::mpsc;
use tracing_subscriber::EnvFilter;

/// Default paths for the systemd deployment (see deploy/).
const DEFAULT_CONFIG: &str = "/etc/mdkpv2mqtt/mdkpv2mqtt.toml";
const DEFAULT_STATE: &str = "/var/lib/mdkpv2mqtt/state.toml";

#[derive(Parser, Debug)]
#[command(
    name = "mdkpv2mqtt",
    version = env!("MDKPV2MQTT_VERSION"),
    about = "Bridge the mdk-pv PowerView dongle to MQTT / Home Assistant"
)]
struct Args {
    /// Path to the TOML config file.
    #[arg(long, default_value = DEFAULT_CONFIG, global = true)]
    config: PathBuf,

    /// Path to the state file (overrides the config's `state_file`).
    #[arg(long, global = true)]
    state_file: Option<PathBuf>,
}

fn main() -> Result<()> {
    // Logging: RUST_LOG env or a sane default (info for us, warn for deps).
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("info,rumqttc=warn")),
        )
        .init();

    let args = Args::parse();

    let cfg = config::load(&args.config)
        .with_context(|| format!("loading config from {}", args.config.display()))?;
    tracing::info!(
        serial_port = %cfg.serial_port,
        mqtt = %format!("{}:{}", cfg.mqtt.host, cfg.mqtt.port),
        "config loaded from {}",
        args.config.display()
    );

    // State file path resolution: CLI > config > default.
    let state_path = args
        .state_file
        .or_else(|| cfg.state_file.clone())
        .unwrap_or_else(|| PathBuf::from(DEFAULT_STATE));

    let st = match state::State::load(&state_path) {
        Ok(st) => st,
        Err(e) => {
            // A corrupt state file must not brick the daemon (#5):
            // it is advisory, not authoritative. Quarantine and
            // continue with defaults.
            let quarantine = state_path.with_extension("toml.corrupt");
            tracing::warn!(
                "state file unreadable ({e:#}); moving it to {} and starting fresh",
                quarantine.display()
            );
            let _ = std::fs::rename(&state_path, &quarantine);
            state::State::default()
        }
    };
    tracing::info!(
        state_file = %state_path.display(),
        covers = st.cover_states.len(),
        "state loaded"
    );

    // Serial link (H2) + MQTT link (H3) + glue (H4).
    let (mut serial_rx, serial_writer) = serial::spawn(cfg.serial_port.clone());

    let mut provision_state = String::from("idle");

    let run_result = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("building tokio runtime")?
        .block_on(async {
            let (mqtt_req, mut mqtt_cmd, mut mqtt_conn) = match mqtt::spawn(&cfg) {
                Ok(v) => v,
                Err(e) => return Err(e),
            };

            let mut hub = hub::Hub::new(
                cfg.clone(),
                st.clone(),
                state_path.clone(),
                serial_writer,
                mqtt_req.clone(),
            );

            // Birth + discovery + initial states (retained). The
            // first ConnAck also triggers on_mqtt_connected (below),
            // which republishes all of this — harmless duplicates
            // (same retained payloads), and the two paths can't
            // diverge because both go through the same code.
            hub.publish(&mqtt::status_topic(), "online").await;
            for (topic, payload) in mqtt::discovery_payloads(&cfg) {
                hub.publish(&topic, &payload).await;
            }
            hub.publish(
                &format!("{}/provision/state", mqtt::TOPIC_PREFIX),
                &provision_state,
            )
            .await;
            hub.publish_states().await;

            // systemd stops the unit with SIGTERM (and interactive
            // runs use ctrl-C); handle both so the retained `offline`
            // always gets published on a graceful stop.
            #[cfg(unix)]
            let mut term = {
                use tokio::signal::unix::{signal, SignalKind};
                signal(SignalKind::terminate()).expect("installing SIGTERM handler")
            };
            let sig = tokio::signal::ctrl_c();
            use tokio::pin;
            pin!(sig);
            loop {
                tokio::select! {
                    _ = &mut sig => {
                        // Graceful shutdown: publish retained `offline`
                        // ourselves — a clean DISCONNECT does not fire
                        // the LWT, so HA would otherwise keep showing
                        // the entities as available (#4).
                        tracing::info!("shutting down");
                        hub.publish(&mqtt::status_topic(), "offline").await;
                        // Give the mqtt task a moment to flush.
                        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                        return Ok(());
                    }
                    _ = term.recv() => {
                        tracing::info!("SIGTERM received; shutting down");
                        hub.publish(&mqtt::status_topic(), "offline").await;
                        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                        return Ok(());
                    }
                    ev = serial_rx.recv() => {
                        let Some(ev) = ev else { return Ok(()); };
                        match ev {
                            serial::SerialEvent::Connected => {
                                tracing::info!("dongle connected");
                                hub.on_serial_connected().await;
                            }
                            serial::SerialEvent::Disconnected => {
                                tracing::warn!("dongle disconnected");
                            }
                            serial::SerialEvent::Line(l) => {
                                handle_line(&l, &mut provision_state, hub.mqtt_sender());
                                hub.handle_serial(&l).await;
                            }
                        }
                    }
                    cmd = mqtt_cmd.recv() => {
                        let Some(cmd) = cmd else { return Ok(()); };
                        hub.handle_mqtt(&cmd.topic, &cmd.payload).await;
                    }
                    _ = mqtt_conn.recv() => {
                        // MqttConnected — republish retained world
                        // (repair stale `offline` after a takeover or
                        // broker restart).
                        tracing::info!("mqtt (re)connected: republishing retained world");
                        hub.on_mqtt_connected(&provision_state).await;
                    }
                }
            }
        });

    run_result?;

    Ok(())
}

/// Parse interesting dongle lines: log VER/CFG, note group selection.
/// Sniffed press lines (`NET=...`) are logged at trace level only.
/// Provision report lines update `provision_state` and are republished.
fn handle_line(
    line: &str,
    provision_state: &mut String,
    mqtt_req: &mpsc::Sender<mqtt::MqttRequest>,
) {
    // Provision report lines (firmware scan flow) → provision/state.
    // `scan: armed for <n>s` — extract the trailing integer with a
    // digit scan instead of `split('s')`, so firmware wording tweaks
    // ("45 secs", "(45s)") can't corrupt the parsed value (#11).
    let provision_update = if let Some(rest) = line.strip_prefix("scan: armed") {
        let secs: String = rest
            .chars()
            .skip_while(|c| !c.is_ascii_digit())
            .take_while(|c| c.is_ascii_digit())
            .collect();
        if secs.is_empty() {
            None
        } else {
            Some(format!("armed {secs}"))
        }
    } else if let Some(rest) = line.strip_prefix("cfg: adopted ") {
        Some(rest.trim().to_string())
    } else if line.starts_with("scan: timed out") {
        Some("timeout".to_string())
    } else if line == "cfg: none (run SCAN)" {
        Some("unprovisioned".to_string())
    } else if line.starts_with("cfg: net=") {
        // Provisioned config banner (boot + every `CFG?` reply,
        // which on_serial_connected sends on each serial connect).
        // Without this branch a provisioned dongle would show `idle`
        // forever — only the `none`/adopted/armed/timeout lines were
        // mapped, so the normal operating state was never published.
        Some("provisioned".to_string())
    } else {
        None
    };
    if let Some(p) = provision_update {
        tracing::info!("provision: {p}");
        *provision_state = p.clone();
        let _ = mqtt_req.try_send(mqtt::MqttRequest::Publish {
            topic: format!("{}/provision/state", mqtt::TOPIC_PREFIX),
            payload: p,
        });
    }

    if let Some(rest) = line.strip_prefix("ver: ") {
        tracing::info!("dongle firmware: {rest}");
    } else if let Some(rest) = line.strip_prefix("cfg: ") {
        // e.g. `cfg: net=bfde remote=ef5f groups=1`
        // NOTE: `groups=` is the REMOTE'S CURRENT SELECTION (the
        // dongle's group learning), not the set of valid groups —
        // `TX <cmd> <n>` with explicit groups works regardless. Do
        // NOT warn about configured groups missing here (that fired
        // false alarms); the firmware should report the remote's
        // selection under a separate, explicit key — tracked in
        // PLAN.md (serial-protocol change, major bump).
        if let Some(g) = rest.strip_prefix("net=") {
            if g.find(" groups=").is_some() {
                tracing::info!("dongle config: {g}");
            }
        }
    } else if line.starts_with("NET=") {
        // Decoded remote press — trace only, never forwarded (plan decision).
        tracing::trace!("sniffed: {line}");
    } else {
        tracing::debug!("serial: {line}");
    }
}
