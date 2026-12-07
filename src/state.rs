//! Hub state file: small TOML persisted atomically.
//!
//! Owns only what the hub observes: last-known cover states, known
//! blind addresses (future), and a settings mirror. Rolling counters
//! and provisioning live in the dongle's flash (firmware-owned).

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::Path;

/// TOML maps have string keys; store u8 group keys as strings on the wire.
mod string_keys {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use std::collections::BTreeMap;
    use std::str::FromStr;

    pub fn serialize<S: Serializer>(
        m: &BTreeMap<u8, String>,
        s: S,
    ) -> Result<S::Ok, S::Error> {
        let out: BTreeMap<String, &String> =
            m.iter().map(|(k, v)| (k.to_string(), v)).collect();
        out.serialize(s)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        d: D,
    ) -> Result<BTreeMap<u8, String>, D::Error> {
        let raw: BTreeMap<String, String> = BTreeMap::deserialize(d)?;
        raw.into_iter()
            .map(|(k, v)| {
                u8::from_str(&k)
                    .map(|k| (k, v))
                    .map_err(|_| serde::de::Error::custom(format!("bad group key {k:?}")))
            })
            .collect()
    }
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct State {
    /// group -> last known cover state ("open" | "closed" | "stopped")
    /// Keys are strings (TOML tables can't have integer keys).
    #[serde(with = "string_keys")]
    pub cover_states: BTreeMap<u8, String>,
    /// group -> blind RF id (hex, no 0x) — empty until ever discovered
    #[serde(with = "string_keys")]
    pub blind_addresses: BTreeMap<u8, String>,
    /// last known switch states (mirror; applied on startup)
    pub settings: Settings,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Settings {
    /// Reserved: no-op until firmware gains `SNIFF`; kept OFF.
    pub sniff: bool,
    /// Dark mode: true = dongle LEDs off.
    pub leds: bool,
}

impl State {
    pub fn load(path: &Path) -> Result<Self> {
        if !path.exists() {
            return Ok(Self::default());
        }
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("reading state {}", path.display()))?;
        toml::from_str(&raw).with_context(|| format!("parsing state {}", path.display()))
    }

    /// Atomic write: temp file in the same dir + fsync + rename.
    /// The fsync closes the power-loss window where the rename is
    /// durable but the data blocks are not (review finding #6) —
    /// which would leave a 0-byte state file that then feeds the
    /// corrupt-file quarantine path in main.
    pub fn save(&self, path: &Path) -> Result<()> {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)
                .with_context(|| format!("creating state dir {}", dir.display()))?;
        }
        let tmp = path.with_extension("toml.tmp");
        let data = toml::to_string_pretty(self).context("serializing state")?;
        {
            use std::io::Write;
            let mut f = std::fs::File::create(&tmp)
                .with_context(|| format!("creating {}", tmp.display()))?;
            f.write_all(data.as_bytes())
                .with_context(|| format!("writing {}", tmp.display()))?;
            f.sync_all()
                .with_context(|| format!("syncing {}", tmp.display()))?;
        }
        std::fs::rename(&tmp, path)
            .with_context(|| format!("renaming {} -> {}", tmp.display(), path.display()))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        let mut st = State::default();
        st.cover_states.insert(1, "open".into());
        st.settings.leds = true;
        let s = toml::to_string_pretty(&st).unwrap();
        let back: State = toml::from_str(&s).unwrap();
        assert_eq!(back.cover_states.get(&1).unwrap(), "open");
        assert!(back.settings.leds);
        assert!(!back.settings.sniff);
    }

    #[test]
    fn save_and_load_missing_optional_fields() {
        let dir = std::env::temp_dir().join("mdkpv2mqtt-test");
        let p = dir.join("state.toml");
        std::fs::create_dir_all(&dir).unwrap();
        // Old/partial file: only cover_states, no settings — must load.
        std::fs::write(&p, "[cover_states]\n2 = \"stopped\"\n").unwrap();
        let st = State::load(&p).unwrap();
        assert_eq!(st.cover_states.get(&2).unwrap(), "stopped");
        st.save(&p).unwrap();
        State::load(&p).unwrap();
    }
}

#[cfg(test)]
mod corrupt_tests {
    use super::*;

    #[test]
    fn corrupt_state_quarantined_not_fatal() {
        // Simulates main's quarantine path: parse failure must be
        // recoverable, not a crash-loop (#5).
        let dir = std::env::temp_dir().join(format!("mdk-state-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("state.toml");
        std::fs::write(&p, "!!! not toml {{{").unwrap();
        assert!(State::load(&p).is_err());
        // main() moves the file aside and continues with defaults:
        let q = p.with_extension("toml.corrupt");
        std::fs::rename(&p, &q).unwrap();
        let fresh = State::load(&p).unwrap();
        assert!(fresh.cover_states.is_empty() && !fresh.settings.leds);
        // fsync'd save round-trips even in the same dir
        let mut st = State::default();
        st.cover_states.insert(1, "open".into());
        st.save(&p).unwrap();
        assert_eq!(State::load(&p).unwrap().cover_states.get(&1).unwrap(), "open");
        std::fs::remove_dir_all(&dir).ok();
    }
}
