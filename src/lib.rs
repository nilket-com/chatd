//! chatd: a durable local message broker between coding agents. See plans/0001.

pub mod adapter;
pub mod client;
pub mod gate;
pub mod health;
pub mod hub;
pub mod journal;
pub mod legacy;
pub mod notify;
pub mod paths;
pub mod pending;
pub mod proto;
pub mod ratelimit;
pub mod restore;
pub mod server;
pub mod store;
pub mod text;
