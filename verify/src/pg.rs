//! PostgreSQL for the `postgres` profile: an admin URL from
//! `HIE_VERIFY_POSTGRES_URL` (or `--postgres-url`), else a throwaway container
//! started here. Every scenario gets its own database through
//! `HIE_DATABASE_URL`; `HIE_TEST_DATABASE_URL` is never set.

use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};

use crate::target::docker;

/// The image a local PostgreSQL is started from (see `services/images.lock`).
pub const IMAGE: &str = "postgres:17-alpine";

pub struct Pg {
    admin_url: String,
    container: Option<String>,
}

impl Pg {
    pub async fn provision(url: Option<String>) -> Result<Pg> {
        if let Some(u) = url.filter(|u| !u.is_empty()) {
            let pg = Pg {
                admin_url: u,
                container: None,
            };
            pg.ping().await?;
            return Ok(pg);
        }
        docker::available().await.context(
            "the postgres profile needs HIE_VERIFY_POSTGRES_URL or a Docker daemon to start one",
        )?;
        let password = format!("hv{:016x}", rand::random::<u64>());
        let name = format!(
            "hie-verify-pg-{}-{:08x}",
            std::process::id(),
            rand::random::<u32>()
        );
        let publish = if docker::is_remote() {
            "5432".to_string()
        } else {
            "127.0.0.1::5432".to_string()
        };
        let id = docker::run(&[
            "run",
            "-d",
            "--rm",
            "--name",
            &name,
            "--label",
            "hie-verify=1",
            "-e",
            &format!("POSTGRES_PASSWORD={password}"),
            "-p",
            &publish,
            "--tmpfs",
            "/var/lib/postgresql/data",
            IMAGE,
            "-c",
            "max_connections=500",
            "-c",
            "fsync=off",
        ])
        .await?;
        let port = docker::published_port(&id, 5432).await?;
        let admin_url = format!(
            "postgres://postgres:{password}@{}:{port}/postgres",
            docker::daemon_host()
        );
        let pg = Pg {
            admin_url,
            container: Some(id),
        };
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            if pg.ping().await.is_ok() {
                break;
            }
            if Instant::now() > deadline {
                pg.shutdown().await;
                bail!("the PostgreSQL container did not accept connections within 60 s");
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        Ok(pg)
    }

    async fn connect(&self, url: &str) -> Result<tokio_postgres::Client> {
        let (client, conn) = tokio_postgres::connect(url, tokio_postgres::NoTls)
            .await
            .context("connecting to PostgreSQL")?;
        tokio::spawn(async move {
            let _ = conn.await;
        });
        Ok(client)
    }

    async fn ping(&self) -> Result<()> {
        let c = self.connect(&self.admin_url).await?;
        c.simple_query("SELECT 1").await?;
        Ok(())
    }

    /// A new, empty UTF8 database; returns its URL.
    pub async fn create_db(&self) -> Result<String> {
        let name = format!("hv_{:016x}", rand::random::<u64>());
        let c = self.connect(&self.admin_url).await?;
        c.simple_query(&format!(
            "CREATE DATABASE {name} ENCODING 'UTF8' TEMPLATE template0"
        ))
        .await
        .context("creating the scenario's database")?;
        self.url_for(&name)
    }

    /// The admin URL with its database replaced by `db`; its options
    /// (`sslmode`, `application_name`, ...) are kept.
    pub fn url_for(&self, db: &str) -> Result<String> {
        let mut u = url::Url::parse(&self.admin_url).context("reading the PostgreSQL admin URL")?;
        u.set_path(&format!("/{db}"));
        Ok(u.to_string())
    }

    pub async fn drop_db(&self, url: &str) {
        let Some(name) = url::Url::parse(url)
            .ok()
            .map(|u| u.path().trim_start_matches('/').to_string())
        else {
            return;
        };
        if !name.starts_with("hv_") {
            return;
        }
        if let Ok(c) = self.connect(&self.admin_url).await {
            let _ = c
                .simple_query(&format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)"))
                .await;
        }
    }

    pub async fn shutdown(&self) {
        if let Some(id) = &self.container {
            docker::remove(id).await;
        }
    }

    pub fn admin_url(&self) -> &str {
        &self.admin_url
    }
}
