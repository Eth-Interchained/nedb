// SPDX-License-Identifier: BUSL-1.1

//! Batch file and directory synchronization for explicit durable flushes.
use parking_lot::Mutex;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};

#[cfg(not(target_arch = "wasm32"))]
use rayon::prelude::*;
#[cfg(target_arch = "wasm32")]
use crate::rayon_compat::prelude::*;

#[cfg(unix)]
pub(crate) fn sync_directory(path: &Path) -> io::Result<()> {
    let dir = if path.as_os_str().is_empty() { Path::new(".") } else { path };
    fs::File::open(dir)?.sync_all()
}

#[cfg(not(unix))]
pub(crate) fn sync_directory(_path: &Path) -> io::Result<()> {
    // std exposes no portable directory synchronization handle.
    Ok(())
}

/// Persist the names of any directories created for a new database.
pub(crate) fn create_database_dir(path: &Path) -> io::Result<()> {
    let mut parents = Vec::new();
    for dir in path.ancestors() {
        if dir.as_os_str().is_empty() || dir.try_exists()? { break; }
        if let Some(parent) = dir.parent() { parents.push(parent); }
    }
    fs::create_dir_all(path)?;
    for parent in parents { sync_directory(parent)?; }
    Ok(())
}

/// Isolate blocking device completion from the query and batch-compute pool.
pub(crate) fn run<T: Send>(operation: impl FnOnce() -> T + Send) -> T {
    #[cfg(not(target_arch = "wasm32"))]
    {
        static POOL: std::sync::OnceLock<Option<rayon::ThreadPool>> = std::sync::OnceLock::new();
        if let Some(pool) = POOL.get_or_init(|| {
            let default = std::thread::available_parallelism().map_or(1, |n| n.get()).min(8);
            let threads = std::env::var("NEDB_FSYNC_THREADS").ok()
                .and_then(|s| s.parse::<usize>().ok()).filter(|n| (1..=32).contains(n))
                .unwrap_or(default);
            rayon::ThreadPoolBuilder::new().num_threads(threads)
                .thread_name(|i| format!("nedb-fsync-{i}")).build().ok()
        }) {
            return pool.install(operation);
        }
    }
    operation()
}

/// Sync children before their parents and deduplicate shared ancestors.
pub(crate) fn sync_directories(dirs: BTreeSet<PathBuf>, stop: &Path) -> io::Result<()> {
    if !cfg!(unix) { return Ok(()); }
    let mut levels = BTreeMap::<usize, BTreeSet<&Path>>::new();
    for dir in &dirs {
        if !dir.starts_with(stop) {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "directory outside durability root"));
        }
        for ancestor in dir.ancestors() {
            let depth = ancestor.components().count();
            if !levels.entry(depth).or_default().insert(ancestor) || ancestor == stop { break; }
        }
    }
    for (_, level) in levels.into_iter().rev() {
        let paths: Vec<_> = level.into_iter().collect();
        let results: Vec<_> = paths.par_iter().map(|p| sync_directory(p)).collect();
        for result in results { result?; }
    }
    Ok(())
}

const MAX_PENDING_FILES: usize = 32 * 1024;

#[derive(Default)]
pub(crate) struct PendingFiles(Mutex<BTreeSet<PathBuf>>);

impl PendingFiles {
    /// Immutable loose objects and graph markers are already atomically named.
    /// A full journal applies backpressure by synchronizing the new path inline.
    pub(crate) fn record(&self, path: PathBuf, root: &Path) -> io::Result<()> {
        let mut pending = self.0.lock();
        if pending.len() < MAX_PENDING_FILES {
            pending.insert(path);
            return Ok(());
        }
        drop(pending);
        Self::sync_paths(&[&path], root)
    }

    pub(crate) fn sync(&self, root: &Path) -> io::Result<()> {
        let mut pending = self.0.lock();
        if pending.is_empty() { return Ok(()); }
        let paths: Vec<_> = pending.iter().map(PathBuf::as_path).collect();
        Self::sync_paths(&paths, root)?;
        pending.clear();
        Ok(())
    }

    fn sync_paths(paths: &[&Path], root: &Path) -> io::Result<()> {
        let results: Vec<_> = paths.par_iter()
            .map(|path| OpenOptions::new().write(true).open(path)?.sync_all())
            .collect();
        for result in results { result?; }
        let dirs = paths.iter().filter_map(|p| p.parent().map(Path::to_path_buf)).collect();
        sync_directories(dirs, root)
    }
}

pub(crate) fn write_and_sync(path: &Path, data: &[u8]) -> io::Result<()> {
    use std::io::Write;
    let mut file = fs::File::create(path)?;
    file.write_all(data)?;
    file.sync_all()
}
