//! Stand-in: mllp (filled in by its scenario group).

/// Checks MLLP framing bytes (`0x0B ... 0x1C 0x0D`) and ACK parsing.
pub async fn self_test() -> anyhow::Result<()> {
    anyhow::bail!("MLLP self-test not implemented yet")
}
