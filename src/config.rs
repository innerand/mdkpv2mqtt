//! Config file (`mdkpv2mqtt.toml`) schema and loading.

use anyhow::{Context, Result};
use serde::{Deserialize, Deserializer};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::str::FromStr;

/// TOML maps have string keys; parse u8 group keys from strings.
fn groups_from_strings<'de, D: Deserializer<'de>>(
    d: D,
) -> Result<BTreeMap<u8, GroupConfig>, D::Error> {
    let raw: BTreeMap<String, GroupConfig> = BTreeMap::deserialize(d)?;
    raw.into_iter()
        .map(|(k, v)| {
            u8::from_str(&k)
                .map(|k| (k, v))
                .map_err(|_| serde::de::Error::custom(format!("bad group key {k:?}")))
        })
        .collect()
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Serial device path (stable, e.g. `/dev/serial/by-id/...`).
    pub serial_port: String,
    #[serde(default)]
    pub mqtt: MqttConfig,
    #[serde(default)]
    pub hass: HassConfig,
    /// Covers: one per group number (1..=6), with a human-readable name.
    #[serde(deserialize_with = "groups_from_strings")]
    pub groups: BTreeMap<u8, GroupConfig>,
    /// Optional override for the state file location.
    pub state_file: Option<PathBuf>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MqttConfig {
    pub host: String,
    pub port: u16,
    pub username: Option<String>,
    pub password: Option<String>,
}

impl Default for MqttConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".into(),
            port: 1883,
            username: None,
            password: None,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HassConfig {
    /// HA MQTT discovery prefix (`homeassistant` by default).
    pub discovery_prefix: String,
}

impl Default for HassConfig {
    fn default() -> Self {
        Self {
            discovery_prefix: "homeassistant".into(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GroupConfig {
    pub name: String,
}

pub fn load(path: &Path) -> Result<Config> {
    let raw =
        std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    load_from_str(&raw).with_context(|| format!("parsing {}", path.display()))
}

fn load_from_str(raw: &str) -> Result<Config> {
    let cfg: Config = toml::from_str(raw).context("parsing config")?;
    validate(&cfg)?;
    Ok(cfg)
}

fn validate(cfg: &Config) -> Result<()> {
    if cfg.serial_port.trim().is_empty() {
        anyhow::bail!("serial_port must not be empty");
    }
    if cfg.groups.is_empty() {
        anyhow::bail!("at least one [[groups]] entry is required");
    }
    // Discovery keys entities by a slug of the group name; duplicate
    // slugs would produce identical unique_ids and HA would silently
    // drop one entity (#7). Also reject topic-wildcard and separator
    // characters the slug doesn't strip.
    let mut seen_slugs = std::collections::BTreeSet::new();
    for (num, g) in &cfg.groups {
        if !(1..=6).contains(num) {
            anyhow::bail!("group numbers must be 1..=6, got {num}");
        }
        if g.name.trim().is_empty() {
            anyhow::bail!("group {num}: name must not be empty");
        }
        if g.name.contains(['/', '#', '+', '\\']) {
            anyhow::bail!(
                "group {num}: name must not contain '/', '#', '+' or '\\' (would break MQTT discovery topics)"
            );
        }
        let s = crate::mqtt::slug(&g.name);
        if !seen_slugs.insert(s.clone()) {
            anyhow::bail!(
                "group {num}: name collides with another group after normalization ({s:?}) — Home Assistant would silently drop one entity"
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn load_raw(raw: &str) -> Result<Config> {
        load_from_str(raw)
    }

    #[test]
    fn minimal_config_ok() {
        assert!(load_raw("serial_port = \"/dev/x\"\n[groups]\n1 = { name = \"A\" }\n").is_ok());
    }

    #[test]
    fn duplicate_slug_names_rejected() {
        let err = load_raw("serial_port = \"/dev/x\"\n[groups]\n1 = { name = \"Left blind\" }\n2 = { name = \"LEFT BLIND\" }\n").unwrap_err();
        assert!(err.to_string().contains("collides"));
        // distinct names are fine
        assert!(load_raw("serial_port = \"/dev/x\"\n[groups]\n1 = { name = \"Left blind\" }\n2 = { name = \"Right blind\" }\n").is_ok());
    }

    #[test]
    fn wildcard_chars_in_names_rejected() {
        let err =
            load_raw("serial_port = \"/dev/x\"\n[groups]\n1 = { name = \"A/B\" }\n").unwrap_err();
        assert!(err.to_string().contains("must not contain"));
        assert!(load_raw("serial_port = \"/dev/x\"\n[groups]\n1 = { name = \"C#\" }\n").is_err());
    }
}
