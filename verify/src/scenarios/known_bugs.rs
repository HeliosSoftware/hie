//! Scenario group: known_bugs. One scenario per confirmed engine bug, each
//! listed in `verify/expected_failures.toml` as a strict expected failure.
//! Each owning group keeps its scenarios in its own register function below.

#[allow(unused_imports)]
use serde_json::{Value, json};

#[allow(unused_imports)]
use crate::harness::lab_folder_source;
#[allow(unused_imports)]
use crate::registry::{Allow, Profile, Registry};
#[allow(unused_imports)]
use crate::scn;

pub fn register(r: &mut Registry) {
    sources(r);
    delivery(r);
    runtime(r);
    // scaffold: new scenarios go above this line
}

// ==== group: sources ====
fn sources(r: &mut Registry) {
    let _ = &r;
}
// ==== end group: sources ====

// ==== group: delivery ====
fn delivery(r: &mut Registry) {
    let _ = &r;
}
// ==== end group: delivery ====

// ==== group: runtime ====
fn runtime(r: &mut Registry) {
    // production-store-selection: a released binary configured with a SQLite
    // file opens a PostgreSQL schema instead whenever HIE_TEST_DATABASE_URL is
    // set (src/db.rs:1484-1505). The only scenario that sets that variable; it
    // points at this run's own throwaway database, dropped with it.
    r.add(
        scn!("ingest.store_selection.test_url_ignored")
            .caps(&["ingest.store_selection"])
            .about("a binary configured with a SQLite file keeps it when HIE_TEST_DATABASE_URL is set")
            .profiles(&[Profile::Postgres])
            .run(|cx| async move {
                use crate::scenarios::ingest::{rows, rt_source};
                let throwaway = cx
                    .pg_url()
                    .ok_or_else(|| anyhow::anyhow!("the postgres profile gives a database"))?;
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .no_env("HIE_DATABASE_URL")
                    .env("HIE_TEST_DATABASE_URL", &throwaway)
                    .set("database", "data/hie.db")
                    .source(rt_source("sel", "runtime_modes"))
                    .start()
                    .await?;
                cx.drop_file(&hie, "sel", "inbox/sel/s.csv", &rows(&[("s1", "ok", "")]))
                    .await?;
                hie.check_now("sel").await?;
                cx.wait_loads_settled(&hie, "sel", 1, std::time::Duration::from_secs(20))
                    .await?;
                // Restarted without the variable, the configured SQLite store
                // must hold the load it took.
                hie.stop().await?;
                hie.update_launch(|l| {
                    l.env.remove("HIE_TEST_DATABASE_URL");
                });
                hie.start().await?;
                let listed = hie.get_json("/api/sources/sel/loads").await?;
                let n = listed["loads"]
                    .as_array()
                    .or_else(|| listed.as_array())
                    .map(Vec::len)
                    .unwrap_or(0);
                cx.check_eq("ingest.store_selection.sqlite_file_used", n, 1)?;
                // And the PostgreSQL database it was never configured with
                // gained no tables.
                let (client, conn) =
                    tokio_postgres::connect(&throwaway, tokio_postgres::NoTls).await?;
                tokio::spawn(async move {
                    let _ = conn.await;
                });
                let schemas = client
                    .query(
                        "SELECT table_schema, table_name FROM information_schema.tables                          WHERE table_schema NOT IN ('pg_catalog', 'information_schema')",
                        &[],
                    )
                    .await?;
                cx.check_eq("ingest.store_selection.no_test_schema", schemas.len(), 0)?;
                Ok(())
            }),
    );
}
// ==== end group: runtime ====
