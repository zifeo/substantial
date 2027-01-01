//! One private working copy for a group of Guestbox instances.
use std::collections::BTreeMap;
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use base64::{Engine, engine::general_purpose::STANDARD};
pub use bashkit::FsLimits;
use bashkit::{
    FileSystem, FileSystemExt, LazyDirEntry, LazyFileContent, LazyFs, LazyProvider, OverlayFs,
};
#[cfg(not(target_arch = "wasm32"))]
use guestbox::{Failure, World};
use serde_json::{Value, json};

mod command;
#[cfg(target_arch = "wasm32")]
mod memory;
#[cfg(target_arch = "wasm32")]
mod wasm;

// The prefix keeps the shell's synthetic /dev, /home and /tmp outside the view.
const ROOT: &str = "/workspace";
type Read = dyn Fn(&str) -> io::Result<Vec<u8>> + Send + Sync;
type Directory = BTreeMap<String, Option<u64>>;
struct Tree {
    folders: BTreeMap<PathBuf, Directory>,
    read: Box<Read>,
}

fn invalid() -> io::Error {
    io::Error::from(ErrorKind::InvalidInput)
}

fn path(name: &str) -> io::Result<PathBuf> {
    let relative = name.strip_prefix('/').unwrap_or(name);
    if relative.is_empty() {
        return Ok(ROOT.into());
    }
    if relative.contains(['\\', '\0', ':'])
        || relative.split('/').any(|s| matches!(s, "" | "." | ".."))
    {
        return Err(invalid());
    }
    Ok(Path::new(ROOT).join(relative))
}

#[async_trait::async_trait]
impl LazyProvider for Tree {
    async fn read_dir(&self, dir: &Path, max: usize) -> bashkit::Result<Option<Vec<LazyDirEntry>>> {
        // § bxfh6cg5v@x0zh4
        let Some(entries) = self.folders.get(dir) else {
            return Ok(None);
        };
        if entries.len() > max {
            return Err(invalid().into());
        }
        Ok(Some(
            entries
                .iter()
                .map(|(name, size)| match size {
                    Some(n) => LazyDirEntry::file(name).with_size(*n),
                    None => LazyDirEntry::dir(name),
                })
                .collect(),
        ))
    }

    async fn read_file(&self, file: &Path, max: u64) -> bashkit::Result<Option<LazyFileContent>> {
        // § bxfh6cg5v@n0khc
        let name = file
            .strip_prefix(ROOT)
            .ok()
            .and_then(Path::to_str)
            .ok_or_else(invalid)?;
        let size = self
            .folders
            .get(file.parent().ok_or_else(invalid)?)
            .and_then(|dir| dir.get(file.file_name()?.to_str()?))
            .copied()
            .flatten()
            .ok_or_else(invalid)?;
        if size > max {
            return Ok(Some(LazyFileContent::TooLarge { size }));
        }
        let bytes = (self.read)(name)?;
        if bytes.len() as u64 != size {
            return Err(io::Error::from(ErrorKind::InvalidData).into());
        }
        Ok(Some(LazyFileContent::Bytes(bytes)))
    }
}

/// Clone to share edits. Construct a new instance for each independent session or replay.
#[derive(Clone)]
pub struct Files {
    view: Arc<Mutex<OverlayFs>>,
    read_only: bool,
}

impl Files {
    /// Relative paths and exact byte lengths. The trusted callback must be bounded,
    /// synchronous and serve the same immutable revision throughout the session.
    pub fn new<I, S>(
        files: I,
        read: impl Fn(&str) -> io::Result<Vec<u8>> + Send + Sync + 'static,
        limits: FsLimits,
    ) -> io::Result<Self>
    where
        I: IntoIterator<Item = (S, u64)>,
        S: AsRef<str>,
    {
        // § bxfh6cg5v@xkhy4
        let mut folders = BTreeMap::from([
            (
                PathBuf::from("/"),
                Directory::from([("workspace".into(), None)]),
            ),
            (PathBuf::from(ROOT), Directory::new()),
        ]);
        for (name, size) in files {
            let name = name.as_ref();
            if name.is_empty() || name.starts_with('/') {
                return Err(invalid());
            }
            let file = path(name)?;
            limits.validate_path(&file).map_err(|_| invalid())?;
            let mut parent = PathBuf::from(ROOT);
            let mut parts = name.split('/').peekable();
            while let Some(part) = parts.next() {
                let dir = folders.entry(parent.clone()).or_default();
                if parts.peek().is_none() {
                    if dir.insert(part.into(), Some(size)).is_some() {
                        return Err(invalid());
                    }
                } else if dir.entry(part.to_owned()).or_insert(None).is_some() {
                    return Err(invalid());
                }
                parent.push(part);
            }
        }
        let source = LazyFs::with_limits(
            Tree {
                folders,
                read: Box::new(read),
            },
            limits.clone(),
        );
        let overlay = OverlayFs::with_limits(Arc::new(bashkit::PosixFs::new(source)), limits);
        Ok(Self {
            view: Arc::new(Mutex::new(overlay)),
            read_only: false,
        })
    }

    /// A reader sees edits on this working copy, and cannot make any.
    pub fn read_only(&self) -> Self {
        Self {
            view: self.view.clone(),
            read_only: true,
        }
    }

    /// The host and every guest use the same paths, quotas and wire representation.
    pub fn request(&self, args: &[Value]) -> Result<Value, &'static str> {
        // § bxfh6cg5v@q82e6
        let bad = || "invalid file request";
        if !(2..=3).contains(&args.len()) {
            return Err(bad());
        }
        let op = args[0].as_str().ok_or_else(bad)?;
        if self.read_only && !matches!(op, "stat" | "list" | "read" | "exists") {
            return Err("read-only working copy");
        }
        let file = path(args[1].as_str().ok_or_else(bad)?).map_err(|_| bad())?;
        // Reject reentry from a provider before it would deadlock the session.
        let fs = self.view.try_lock().map_err(|_| "working copy busy")?;
        let task = apply(&fs, op, &file, args.get(2).unwrap_or(&Value::Null));
        // The provider is synchronous and the lock exclusive. The only
        // suspensions are cooperative yields during recursive deletes.
        let mut work = std::pin::pin!(tokio::task::unconstrained(task));
        let mut cx = Context::from_waker(Waker::noop());
        loop {
            if let Poll::Ready(result) = work.as_mut().poll(&mut cx) {
                return result.map_err(failure);
            }
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl Files {
    /// Adds host.fs(operation, relative_path, optional_value) to a script.
    pub fn attach(&self, world: World) -> World {
        self.bind(world, "fs")
    }

    /// Mounts this view at /workspace in Guestbox Shell.
    pub fn shell(&self, world: World) -> World {
        self.bind(world, "guestbox.fs")
    }

    fn bind(&self, world: World, name: &str) -> World {
        let files = self.clone();
        world.function(name, move |args| {
            files
                .request(&args)
                .map_err(|message| Failure::new("FileError", message))
        })
    }
}

fn failure(error: bashkit::Error) -> &'static str {
    match error {
        bashkit::Error::Io(e) => match e.kind() {
            ErrorKind::NotFound => "not found",
            ErrorKind::AlreadyExists => "already exists",
            ErrorKind::NotADirectory => "not a directory",
            ErrorKind::IsADirectory => "is a directory",
            _ => "file operation refused",
        },
        _ => "file operation refused",
    }
}

fn bytes(arg: &Value) -> io::Result<Vec<u8>> {
    match arg {
        Value::String(s) => Ok(s.as_bytes().to_vec()),
        Value::Object(map) if map.len() == 1 => STANDARD
            .decode(arg["base64"].as_str().ok_or_else(invalid)?)
            .map_err(|_| invalid()),
        _ => Err(invalid()),
    }
}

async fn require_directory(fs: &OverlayFs, path: &Path) -> bashkit::Result<()> {
    if !fs.stat(path).await?.file_type.is_dir() {
        return Err(io::Error::from(ErrorKind::NotADirectory).into());
    }
    Ok(())
}

async fn apply(fs: &OverlayFs, op: &str, file: &Path, arg: &Value) -> bashkit::Result<Value> {
    // § bxfh6cg5v@bpewj
    let root = file == Path::new(ROOT);
    let meta = |m: &bashkit::Metadata| json!({"dir": m.file_type.is_dir(), "size": m.size});
    match op {
        "stat" => return Ok(meta(&fs.stat(file).await?)),
        "exists" => return Ok(fs.exists(file).await?.into()),
        "list" => {
            let mut entries = fs
                .read_dir_limited(file, arg.as_u64().unwrap_or(u64::MAX) as usize)
                .await?;
            entries.sort_by(|a, b| a.name.cmp(&b.name));
            return Ok(Value::Array(
                entries
                    .into_iter()
                    .map(|e| {
                        let mut item = meta(&e.metadata);
                        item["name"] = e.name.into();
                        item
                    })
                    .collect(),
            ));
        }
        "read" => {
            let data = fs.read_file(file).await?;
            return Ok(match String::from_utf8(data) {
                Ok(s) => s.into(),
                Err(e) => json!({"base64": STANDARD.encode(e.as_bytes())}),
            });
        }
        _ if root => return Err(invalid().into()),
        "write" | "append" => {
            if fs.exists(file).await? && fs.stat(file).await?.file_type.is_dir() {
                return Err(io::Error::from(ErrorKind::IsADirectory).into());
            }
            require_directory(fs, file.parent().ok_or_else(invalid)?).await?;
            let data = bytes(arg)?;
            if op == "append" && fs.exists(file).await? {
                fs.append_file(file, &data).await?;
            } else {
                fs.write_file(file, &data).await?;
            }
        }
        "mkdir" => {
            let parents = arg.as_bool().unwrap_or(false);
            if parents {
                // OverlayFs clears the deletion marker only for the path
                // passed to mkdir. Restore each missing ancestor explicitly.
                let ancestors: Vec<_> = file
                    .ancestors()
                    .skip(1)
                    .take_while(|p| *p != Path::new(ROOT))
                    .collect();
                for parent in ancestors.into_iter().rev() {
                    if fs.exists(parent).await? {
                        require_directory(fs, parent).await?;
                    } else {
                        fs.mkdir(parent, false).await?;
                    }
                }
            }
            if fs.exists(file).await? {
                if !parents || !fs.stat(file).await?.file_type.is_dir() {
                    return Err(io::Error::from(ErrorKind::AlreadyExists).into());
                }
            } else {
                fs.mkdir(file, false).await?;
            }
        }
        "remove" => {
            let recursive = arg.as_bool().unwrap_or(false);
            if !recursive
                && fs.stat(file).await?.file_type.is_dir()
                && !fs.read_dir(file).await?.is_empty()
            {
                return Err(io::Error::from(ErrorKind::DirectoryNotEmpty).into());
            }
            fs.remove(file, recursive).await?;
        }
        "rename" | "copy" => {
            let dest = path(arg.as_str().ok_or_else(invalid)?)?;
            if dest == Path::new(ROOT) || dest.starts_with(file) {
                return Err(invalid().into());
            }
            require_directory(fs, dest.parent().ok_or_else(invalid)?).await?;
            let directory = fs.stat(file).await?.file_type.is_dir();
            if fs.exists(&dest).await? && fs.stat(&dest).await?.file_type.is_dir() != directory {
                return Err(invalid().into());
            }
            if directory {
                if op == "copy" {
                    return Err(invalid().into());
                }
                // A directory move stages the entire subtree in Bashkit. Reject
                // a tree that cannot fit before fetching even its first blob.
                let limits = fs.limits();
                let mut left = limits.max_total_bytes;
                let mut pending = vec![file.to_owned()];
                while let Some(dir) = pending.pop() {
                    for entry in fs.read_dir(&dir).await? {
                        if entry.metadata.file_type.is_dir() {
                            pending.push(dir.join(entry.name));
                        } else {
                            left = left.checked_sub(entry.metadata.size).ok_or_else(invalid)?;
                        }
                    }
                }
            }
            if op == "copy" {
                fs.copy(file, &dest).await?
            } else {
                fs.rename(file, &dest).await?
            }
        }
        _ => return Err(invalid().into()),
    }
    Ok(Value::Null)
}
