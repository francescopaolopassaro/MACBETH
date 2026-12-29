//! Core types for MACBETH in Rust: the message envelope, the MQTT-style topic matcher,
//! CRC-32C and the on-disk record frame. The frame layout is the same as the .NET
//! `Macbeth.Storage.Log`, so both sides can read each other's segment files.
//!
//! Licensed under the MIT license.

pub mod crc;
pub mod queue;
pub mod resilience;
pub mod spill;
pub mod frame;
pub mod tenant;
pub mod topic;
pub mod acl;
pub mod password;
pub mod raft;

pub use frame::{decode_frame, encode_frame, Envelope, Error, Record};
pub use topic::{is_valid_filter, is_valid_topic_name, matches};
