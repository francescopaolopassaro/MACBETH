//! Consumer group offsets, one file per group (`<name>.offset`), written atomically (temp file, then rename).
//! Stored beside the log directory, not inside it, so that compaction (which swaps the log directory) never loses them.

use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

pub struct Groups {
    dir: PathBuf,
}

/// Group names: 1 to 64 letters, digits, '-', '_' or '.'.
pub fn is_valid_group(name: &str) -> bool {
    !name.is_empty() && name.len() <= 64 && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.')
}

impl Groups {
    pub fn open(dir: impl AsRef<Path>) -> io::Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;
        Ok(Self { dir })
    }

    fn path(&self, group: &str) -> PathBuf {
        self.dir.join(format!("{group}.offset"))
    }

    /// Committed (next) offset of the group, or 0 when it has never committed.
    pub fn committed(&self, group: &str) -> io::Result<i64> {
        match fs::read_to_string(self.path(group)) {
            Ok(text) => Ok(text.trim().parse().unwrap_or(0)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(0),
            Err(e) => Err(e),
        }
    }

    /// Persists the group's next offset atomically.
    pub fn commit(&self, group: &str, next: i64) -> io::Result<()> {
        // Two names that differ only in case would share one file on Windows.
        if self.list()?.iter().any(|g| g != group && g.eq_ignore_ascii_case(group)) {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "a group with the same name in different case exists"));
        }
        let path = self.path(group);
        let tmp = path.with_extension("offset.tmp");
        {
            let mut f = File::create(&tmp)?;
            f.write_all(next.to_string().as_bytes())?;
            f.sync_all()?;
        }
        fs::rename(&tmp, &path)
    }

    /// Forgets every group (before a replica takes those of a snapshot).
    pub fn clear(&self) -> io::Result<()> {
        for group in self.list()? {
            fs::remove_file(self.path(&group))?;
        }
        Ok(())
    }

    /// Names of every group that has committed an offset, sorted.
    pub fn list(&self) -> io::Result<Vec<String>> {
        let mut names: Vec<String> = fs::read_dir(&self.dir)?
            .filter_map(|e| e.ok())
            .filter_map(|e| e.file_name().to_str().and_then(|n| n.strip_suffix(".offset").map(str::to_owned)))
            .collect();
        names.sort_unstable();
        Ok(names)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commit_survives_reopen_and_lists_groups() {
        let dir = std::env::temp_dir().join(format!("macbeth-groups-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        {
            let g = Groups::open(&dir).unwrap();
            assert_eq!(g.committed("billing").unwrap(), 0);
            g.commit("billing", 7).unwrap();
            g.commit("audit", 2).unwrap();
        }
        let g = Groups::open(&dir).unwrap();
        assert_eq!(g.committed("billing").unwrap(), 7);
        assert_eq!(g.list().unwrap(), vec!["audit".to_string(), "billing".to_string()]);
        assert!(is_valid_group("billing.v2"));
        assert!(!is_valid_group("../x"));
        fs::remove_dir_all(&dir).unwrap();
    }
}
