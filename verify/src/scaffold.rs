//! `cargo verify scaffold <id> --capability <cap>`: adds a scenario skeleton
//! to its group file and a catalog entry, both to be filled in.

use std::path::Path;

use anyhow::{Context, Result, bail};

pub const MARKER: &str = "// scaffold: new scenarios go above this line";

pub fn run(repo: &Path, name: &str, capability: &str, group: &str) -> Result<i32> {
    let group = if group.is_empty() {
        name.split('.').next().unwrap_or("api").to_string()
    } else {
        group.to_string()
    };
    let file = repo.join(format!("verify/src/scenarios/{group}.rs"));
    let text = std::fs::read_to_string(&file)
        .with_context(|| format!("no scenario group {group} ({})", file.display()))?;
    if text.contains(&format!("scn!(\"{name}\")")) {
        bail!("scenario {name} already exists in {}", file.display());
    }
    if !text.contains(MARKER) {
        bail!("{} has no scaffold marker", file.display());
    }
    let assertion = format!("{name}.holds");
    let snippet = format!(
        r#"    r.add(
        scn!("{name}")
            .caps(&["{capability}"])
            .about("TODO: what this scenario proves")
            .run(|cx| async move {{
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).start().await?;
                let health = hie.get_json("/health").await?;
                cx.check("{assertion}", health["status"] == "ok", "TODO: the real assertion")?;
                Ok(())
            }}),
    );
    {MARKER}"#
    );
    let new_text = text.replacen(&format!("    {MARKER}"), &snippet, 1);
    std::fs::write(&file, new_text)?;
    let cat = repo.join("verify/capabilities.toml");
    let mut c = std::fs::read_to_string(&cat).unwrap_or_default();
    if !c.contains(&format!("id = \"{capability}\"")) {
        c.push_str(&format!(
            "\n[[capability]]\nid = \"{capability}\"\nsummary = \"TODO\"\nprofiles = [\"sqlite\", \"postgres\"]\nassertions = [\"{assertion}\"]\ncovers = []\n"
        ));
        std::fs::write(&cat, c)?;
    }
    println!(
        "added scenario {name} to {} and capability {capability} to {}",
        file.display(),
        cat.display()
    );
    println!("next: write the scenario, then `cargo verify run --scenario {name}`");
    Ok(0)
}
