//! A mount backed by the embedder. Every lookup sees the current overlay, including
//! changes made by a different engine between two commands of this shell.
use std::io::{Error, ErrorKind};
use std::path::{Path, PathBuf};

use bashkit::{DirEntry, FileSystem, FileSystemExt, FileType, Metadata, Result};
use serde_json::{Value, json};

use crate::{http, world};

pub const MOUNT: &str = "guestbox.fs";
pub struct Files;

fn invalid() -> bashkit::Error {
    Error::new(ErrorKind::InvalidData, "invalid file response").into()
}

fn ask(op: &str, path: &Path, arg: Value) -> Result<Value> {
    let path = path.to_str().ok_or_else(invalid)?;
    let query = json!({"name": MOUNT, "args": [op, path, arg]});
    world::function(&query.to_string()).map_err(|error| {
        let kind = match error.message.as_str() {
            "not found" => ErrorKind::NotFound,
            "already exists" => ErrorKind::AlreadyExists,
            "not a directory" => ErrorKind::NotADirectory,
            "is a directory" => ErrorKind::IsADirectory,
            _ => ErrorKind::Other,
        };
        Error::new(kind, error.message).into()
    })
}

fn metadata(value: &Value) -> Result<Metadata> {
    let dir = value["dir"].as_bool().ok_or_else(invalid)?;
    Ok(Metadata {
        file_type: if dir {
            FileType::Directory
        } else {
            FileType::File
        },
        size: value["size"].as_u64().ok_or_else(invalid)?,
        mode: if dir { 0o755 } else { 0o644 },
        uid: 1000,
        gid: 1000,
        modified: bashkit::time::UNIX_EPOCH,
        created: bashkit::time::UNIX_EPOCH,
    })
}

fn unsupported<T>() -> Result<T> {
    Err(Error::new(ErrorKind::Unsupported, "unsupported on this mount").into())
}

impl FileSystemExt for Files {}

#[async_trait::async_trait]
impl FileSystem for Files {
    async fn read_file(&self, path: &Path) -> Result<Vec<u8>> {
        // § bxfh6cg5v@xbpph
        http::crossed(&ask("read", path, Value::Null)?).ok_or_else(invalid)
    }

    async fn write_file(&self, path: &Path, content: &[u8]) -> Result<()> {
        // § bxfh6cg5v@yyrdt
        ask("write", path, http::crossing(content)).map(drop)
    }

    async fn append_file(&self, path: &Path, content: &[u8]) -> Result<()> {
        // § bxfh6cg5v@7pwnw
        ask("append", path, http::crossing(content)).map(drop)
    }

    async fn mkdir(&self, path: &Path, recursive: bool) -> Result<()> {
        ask("mkdir", path, recursive.into()).map(drop)
    }

    async fn remove(&self, path: &Path, recursive: bool) -> Result<()> {
        ask("remove", path, recursive.into()).map(drop)
    }

    async fn stat(&self, path: &Path) -> Result<Metadata> {
        metadata(&ask("stat", path, Value::Null)?)
    }

    async fn read_dir(&self, path: &Path) -> Result<Vec<DirEntry>> {
        self.read_dir_limited(path, usize::MAX).await
    }

    async fn read_dir_limited(&self, path: &Path, limit: usize) -> Result<Vec<DirEntry>> {
        // § bxfh6cg5v@mkmyy
        let entries = ask("list", path, limit.into())?;
        entries
            .as_array()
            .ok_or_else(invalid)?
            .iter()
            .map(|item| {
                Ok(DirEntry {
                    name: item["name"].as_str().ok_or_else(invalid)?.to_owned(),
                    metadata: metadata(item)?,
                })
            })
            .collect()
    }

    async fn exists(&self, path: &Path) -> Result<bool> {
        ask("exists", path, Value::Null)?
            .as_bool()
            .ok_or_else(invalid)
    }

    async fn rename(&self, from: &Path, to: &Path) -> Result<()> {
        ask("rename", from, json!(to)).map(drop)
    }

    async fn copy(&self, from: &Path, to: &Path) -> Result<()> {
        ask("copy", from, json!(to)).map(drop)
    }

    async fn symlink(&self, _: &Path, _: &Path) -> Result<()> {
        unsupported()
    }
    async fn read_link(&self, _: &Path) -> Result<PathBuf> {
        unsupported()
    }
    async fn chmod(&self, _: &Path, _: u32) -> Result<()> {
        unsupported()
    }
}
