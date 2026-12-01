// SPDX-FileCopyrightText: 2026 INTERCHAINED LLC
// SPDX-License-Identifier: BUSL-1.1

//! Disposable cache of immutable, already-verified objects. Its contents
//! cannot select the live version of a document. The ID index alone does that.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;

use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};

use crate::store::{blake2b, decrypt, encrypt, Dek, Node};

const MAGIC: &[u8] = b"NEDB-LIVE-1\0";
const CHECKSUM_LEN: usize = 64;
const DIRECTORY: &str = "checkpoints";
const FILE: &str = "native-live-v1.bin";

#[derive(Serialize, Deserialize)]
pub(crate) struct Checkpoint {
    pub(crate) seq: u64,
    pub(crate) head: String,
    pub(crate) nodes: Vec<Node>,
}

pub(crate) fn invalidate(root: &Path) {
    let _ = fs::remove_file(root.join(DIRECTORY).join(FILE));
}

pub(crate) fn load(root: &Path, dek: Option<&Dek>) -> Result<Option<Checkpoint>> {
    let path = root.join(DIRECTORY).join(FILE);
    let frame = match fs::read(path) {
        Ok(frame) => frame,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let body_start = MAGIC.len() + 1 + CHECKSUM_LEN;
    ensure!(frame.starts_with(MAGIC) && frame.len() >= body_start, "unknown hydration checkpoint format");
    let mode = frame[MAGIC.len()];
    ensure!(mode == u8::from(dek.is_some()), "hydration checkpoint encryption mode differs from store");
    let payload = &frame[body_start..];
    ensure!(blake2b(payload).as_bytes() == &frame[MAGIC.len() + 1..body_start], "hydration checkpoint checksum mismatch");
    let checkpoint: Checkpoint = match dek {
        Some(key) => serde_json::from_slice(&decrypt(payload, key)?)?,
        None => serde_json::from_slice(payload)?,
    };
    if dek.is_none() {
        // A frame checksum is not authentication. Verify each plaintext
        // object against its content hash before it can enter the live cache.
        // Encrypted checkpoints authenticate the entire payload with the DEK.
        for node in &checkpoint.nodes {
            let mut unhashed = node.clone();
            unhashed.hash.clear();
            ensure!(blake2b(&serde_json::to_vec(&unhashed)?) == node.hash,
                "hydration checkpoint contains an invalid object hash");
        }
    }
    Ok(Some(checkpoint))
}

pub(crate) fn write(root: &Path, dek: Option<&Dek>, checkpoint: &Checkpoint) -> Result<()> {
    let directory = root.join(DIRECTORY);
    fs::create_dir_all(&directory)?;
    let path = directory.join(FILE);
    let temp = path.with_extension("tmp");
    let payload = serde_json::to_vec(checkpoint)?;
    let payload = match dek {
        Some(key) => encrypt(&payload, key)?,
        None => payload,
    };
    let result = (|| -> Result<()> {
        let mut options = OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        // An earlier crash can leave the temporary file. Only the exclusive
        // database owner writes this cache and the caller serializes refreshes.
        match fs::remove_file(&temp) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let mut file = options.open(&temp)?;
        file.write_all(MAGIC)?;
        file.write_all(&[u8::from(dek.is_some())])?;
        file.write_all(blake2b(&payload).as_bytes())?;
        file.write_all(&payload)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&temp, &path)?;
        #[cfg(unix)]
        fs::File::open(&directory)?.sync_all()?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temp);
    }
    result
}
