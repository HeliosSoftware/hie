//! The references HFS reports in its receipts, kept on disk.
//!
//! A submission can hold millions of resources, so the set of `Type/id`
//! references read from its receipts is not held in memory: it goes to a
//! temporary SQLite file, inserted in batches as the receipts arrive and looked
//! up a page of records at a time when the submission is settled. The file is
//! independent of the engine's own store (SQLite or PostgreSQL) and is removed
//! when the value is dropped.

use std::collections::HashSet;
use std::path::Path;

use anyhow::{Context, Result};
use rusqlite::{Connection, params_from_iter};
use tempfile::NamedTempFile;

/// Most values bound in one `IN (...)` lookup, below SQLite's lowest default
/// limit on variables.
const LOOKUP_BATCH: usize = 500;

pub struct References {
    conn: Connection,
    // Held so the file lives as long as the connection; dropping it removes it.
    _file: NamedTempFile,
}

impl References {
    /// An empty set backed by a new temporary file inside `dir`, which is
    /// created if missing.
    pub fn new(dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(dir).with_context(|| format!("cannot create {}", dir.display()))?;
        let file = tempfile::Builder::new()
            .prefix("references-")
            .suffix(".sqlite")
            .tempfile_in(dir)
            .context("cannot create the file for receipt references")?;
        let conn = Connection::open(file.path())?;
        // The file is scratch: nothing needs to survive a crash.
        conn.execute_batch(
            "PRAGMA journal_mode = OFF;
             PRAGMA synchronous = OFF;
             CREATE TABLE refs (reference TEXT PRIMARY KEY) WITHOUT ROWID;",
        )?;
        Ok(Self { conn, _file: file })
    }

    /// Adds references, in one transaction. Ones already present are ignored.
    pub fn insert_batch(&mut self, references: &[String]) -> Result<()> {
        let tx = self.conn.transaction()?;
        {
            let mut stmt = tx.prepare_cached("INSERT OR IGNORE INTO refs VALUES (?1)")?;
            for r in references {
                stmt.execute([r])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn contains(&self, reference: &str) -> Result<bool> {
        let mut stmt = self
            .conn
            .prepare_cached("SELECT 1 FROM refs WHERE reference = ?1")?;
        Ok(stmt.exists([reference])?)
    }

    /// Which of `candidates` are in the set.
    pub fn contains_many(&self, candidates: &[String]) -> Result<HashSet<String>> {
        let mut found = HashSet::new();
        for chunk in candidates.chunks(LOOKUP_BATCH) {
            let marks = vec!["?"; chunk.len()].join(",");
            let mut stmt = self.conn.prepare_cached(&format!(
                "SELECT reference FROM refs WHERE reference IN ({marks})"
            ))?;
            let rows = stmt.query_map(params_from_iter(chunk.iter()), |r| r.get::<_, String>(0))?;
            for row in rows {
                found.insert(row?);
            }
        }
        Ok(found)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refs(names: &[&str]) -> Vec<String> {
        names.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn inserted_references_are_found_and_others_are_not() {
        let dir = tempfile::tempdir().unwrap();
        let mut set = References::new(dir.path()).unwrap();
        set.insert_batch(&refs(&["Patient/a", "Patient/b", "Patient/a"]))
            .unwrap();
        assert!(set.contains("Patient/a").unwrap());
        assert!(!set.contains("Patient/c").unwrap());
        let found = set
            .contains_many(&refs(&["Patient/b", "Patient/c", "Patient/a"]))
            .unwrap();
        assert_eq!(
            found,
            HashSet::from(["Patient/a".to_string(), "Patient/b".to_string()])
        );
        assert!(set.contains_many(&[]).unwrap().is_empty());
    }

    #[test]
    fn a_lookup_larger_than_one_batch_finds_every_match() {
        let dir = tempfile::tempdir().unwrap();
        let mut set = References::new(dir.path()).unwrap();
        let all: Vec<String> = (0..2_000).map(|i| format!("Observation/{i}")).collect();
        let even: Vec<String> = all.iter().step_by(2).cloned().collect();
        set.insert_batch(&even).unwrap();
        let found = set.contains_many(&all).unwrap();
        assert_eq!(found, even.into_iter().collect::<HashSet<_>>());
    }

    #[test]
    fn the_file_is_removed_when_the_set_is_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let sub = dir.path().join("nested");
        let set = References::new(&sub).unwrap();
        assert_eq!(std::fs::read_dir(&sub).unwrap().count(), 1);
        drop(set);
        assert_eq!(std::fs::read_dir(&sub).unwrap().count(), 0);
    }
}
