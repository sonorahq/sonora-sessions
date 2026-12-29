//! The file the sessions wait in while the server restarts. It is written as the server stops and
//! read and deleted as the next one starts, so it never brings back sessions from an earlier run.

use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, BufWriter, ErrorKind, Write as _};
use std::path::Path;

use anyhow::{Context as _, Result};

use crate::hub::{Hub, Saved};

/// Writes every session of `hub` to `file`. Only the user the server runs as may read it, since it
/// holds the names, addresses and tokens of the members.
pub fn save(hub: &Hub, file: &Path) -> Result<usize> {
    let saved = hub.save();
    let fresh = file.with_extension("new");
    let mut options = OpenOptions::new();
    options.create(true).write(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let write = || -> Result<()> {
        let mut out = BufWriter::new(options.open(&fresh)?);
        serde_json::to_writer(&mut out, &saved)?;
        out.flush()?;
        fs::rename(&fresh, file)?;
        Ok(())
    };
    write().with_context(|| format!("cannot write {}", file.display()))?;
    Ok(saved.len())
}

/// Brings the sessions in `file` back into `hub` and deletes the file. Returns how many there were,
/// which is none when the last run left no file.
pub fn restore(hub: &Hub, file: &Path) -> Result<usize> {
    let read = match File::open(file) {
        Ok(read) => read,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(0),
        Err(error) => {
            return Err(error).with_context(|| format!("cannot read {}", file.display()));
        }
    };
    let saved = serde_json::from_reader::<_, Saved>(BufReader::new(read));
    fs::remove_file(file).with_context(|| format!("cannot delete {}", file.display()))?;
    let saved = saved.with_context(|| format!("cannot read {}", file.display()))?;
    Ok(hub.restore(saved))
}
