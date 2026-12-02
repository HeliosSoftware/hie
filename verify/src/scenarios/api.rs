//! Scenario group: api. Every method and path of the router, per family.

#[allow(unused_imports)]
use serde_json::{Value, json};

#[allow(unused_imports)]
use crate::harness::lab_folder_source;
#[allow(unused_imports)]
use crate::registry::{Allow, Profile, Registry};
#[allow(unused_imports)]
use crate::scn;

pub fn register(r: &mut Registry) {
    r.add(
        scn!("api.health.shape")
            .caps(&["api.health"])
            .about("/health answers the documented shape, open without a token")
            .smoke()
            .no_secrets_too()
            .run(|cx| async move {
                let hie = cx.hie("hie").start().await?;
                let h = hie.get_json("/health").await?;
                cx.check_eq("api.health.status_ok", h["status"].as_str(), Some("ok"))?;
                cx.check_eq("api.health.service", h["service"].as_str(), Some("hie"))?;
                cx.check(
                    "api.health.fields",
                    h["version"].is_string()
                        && h["uptime_seconds"].is_number()
                        && h["started_at"].is_string()
                        && h["timestamp"].is_string()
                        && h["secrets"].is_object(),
                    format!("missing members in {h}"),
                )?;
                let backend = h["secrets"]["backend"].as_str().unwrap_or_default();
                let expected = if cx.profile() == Profile::NoSecrets {
                    "none"
                } else {
                    "native"
                };
                cx.check_eq("api.health.secrets_backend", backend, expected)?;
                Ok(())
            }),
    );
    // scaffold: new scenarios go above this line
}
