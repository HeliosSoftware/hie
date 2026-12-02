//! `$bulk-submit` on `FakeHfs`: the kick-off, the status manifest pages on the
//! status origin, and the receipt files on the receipts origin. Like HFS, the
//! stand-in fetches the manifest and the files it names itself.

use super::hfs::FakeHfs;
use super::{Reply, Req};

/// Submissions the stand-in knows.
#[derive(Default)]
pub struct BulkState {}

/// `$bulk-submit` and `$bulk-submit-status` on the base origin.
pub async fn handle_bulk_base(_hfs: &FakeHfs, _req: &Req) -> Reply {
    Reply::outcome(
        501,
        "not-supported",
        "$bulk-submit is not enabled on this stand-in",
    )
}

/// Requests to the status and receipts origins.
pub async fn handle_bulk_origin(_hfs: &FakeHfs, _which: &str, _req: &Req) -> Reply {
    Reply::outcome(404, "not-found", "unknown status or receipt")
}
