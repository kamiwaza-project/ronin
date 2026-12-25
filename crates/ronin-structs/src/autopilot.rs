//! The autopilot configuration (jobs HTTP API plan H16, Q104). Not in the
//! protocol schema: its fields, their order and their JSON form come from
//! the public API docs
//! (<https://developer.hashicorp.com/nomad/api-docs/operator/autopilot>)
//! and the recorded scenario `raft.toml`. It is never in an operator's
//! snapshot (the reference's restore writes it anew); its msgpack form, in
//! ronin's Raft log entries and Raft snapshots only, is its JSON form.

use serde::de::{Deserialize, Deserializer, Error as _};
use serde::ser::{Serialize, SerializeStruct as _, Serializer};

use crate::duration::{format_go_signed, parse_go_signed};

/// How the servers' autopilot runs. Durations are signed nanoseconds; JSON
/// writes them as Go durations (`200ms`).
/// The derived `Deserialize` reads what `Serialize` writes, and refuses a field
/// of a later build, which it would lose.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
#[allow(
    clippy::struct_excessive_bools,
    reason = "the recorded configuration has four independent switches"
)]
pub struct AutopilotConfig {
    /// `LastContactThreshold`.
    #[serde(deserialize_with = "go_signed")]
    pub last_contact_threshold: i64,
    /// `ServerStabilizationTime`.
    #[serde(deserialize_with = "go_signed")]
    pub server_stabilization_time: i64,
    /// `CleanupDeadServers`.
    pub cleanup_dead_servers: bool,
    /// `MaxTrailingLogs` (Go `uint64`).
    pub max_trailing_logs: u64,
    /// `MinQuorum` (Go `uint`).
    pub min_quorum: u64,
    /// `EnableRedundancyZones` (Enterprise; stored only).
    pub enable_redundancy_zones: bool,
    /// `DisableUpgradeMigration` (Enterprise; stored only).
    pub disable_upgrade_migration: bool,
    /// `EnableCustomUpgrades` (Enterprise; stored only).
    pub enable_custom_upgrades: bool,
    /// `CreateIndex`.
    pub create_index: u64,
    /// `ModifyIndex`.
    pub modify_index: u64,
}

impl Default for AutopilotConfig {
    /// The configuration a fresh 2.0.7 agent has (recorded
    /// `autopilot-fresh`), with indexes 0.
    fn default() -> Self {
        Self {
            last_contact_threshold: 200_000_000,
            server_stabilization_time: 10_000_000_000,
            cleanup_dead_servers: true,
            max_trailing_logs: 250,
            min_quorum: 0,
            enable_redundancy_zones: false,
            disable_upgrade_migration: false,
            enable_custom_upgrades: false,
            create_index: 0,
            modify_index: 0,
        }
    }
}

/// A signed Go duration from its text, as [`format_go_signed`] writes it.
fn go_signed<'de, D: Deserializer<'de>>(d: D) -> Result<i64, D::Error> {
    parse_go_signed(&String::deserialize(d)?).map_err(D::Error::custom)
}

impl Serialize for AutopilotConfig {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut st = s.serialize_struct("AutopilotConfig", 10)?;
        st.serialize_field(
            "LastContactThreshold",
            &format_go_signed(self.last_contact_threshold),
        )?;
        st.serialize_field(
            "ServerStabilizationTime",
            &format_go_signed(self.server_stabilization_time),
        )?;
        st.serialize_field("CleanupDeadServers", &self.cleanup_dead_servers)?;
        st.serialize_field("MaxTrailingLogs", &self.max_trailing_logs)?;
        st.serialize_field("MinQuorum", &self.min_quorum)?;
        st.serialize_field("EnableRedundancyZones", &self.enable_redundancy_zones)?;
        st.serialize_field("DisableUpgradeMigration", &self.disable_upgrade_migration)?;
        st.serialize_field("EnableCustomUpgrades", &self.enable_custom_upgrades)?;
        st.serialize_field("CreateIndex", &self.create_index)?;
        st.serialize_field("ModifyIndex", &self.modify_index)?;
        st.end()
    }
}
