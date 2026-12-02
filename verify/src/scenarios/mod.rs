//! Every scenario group. Each group registers its scenarios in order.

pub mod alerts;
pub mod api;
pub mod auth;
pub mod cli;
pub mod container;
pub mod delivery;
pub mod events;
pub mod ingest;
pub mod known_bugs;
pub mod lifecycle;
pub mod real_services;
pub mod secrets;
pub mod sources;
pub mod transforms;

use crate::registry::Registry;

pub fn register(r: &mut Registry) {
    api::register(r);
    sources::register(r);
    ingest::register(r);
    transforms::register(r);
    delivery::register(r);
    alerts::register(r);
    events::register(r);
    auth::register(r);
    secrets::register(r);
    lifecycle::register(r);
    cli::register(r);
    container::register(r);
    known_bugs::register(r);
    real_services::register(r);
}
