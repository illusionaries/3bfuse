use crate::blackboard::recordings::MediaFile;
use crate::cache::CacheStats;
use crate::config::Config;
use crate::i18n::I18n;
use crate::markdown::{
    format_local_date, render_announcement, render_assignment_info, render_attempt_feedback,
    render_content_readme, render_grades,
};
use crate::models::{
    AssignmentAttempt, ContentFile, ContentKind, Course, CourseContent, CourseRole, GradeItem,
    deduplicate_name, format_ordered_name, sanitize_filename,
};
use crate::repo::BlackboardSource;
use crate::sync::KeyedLocks;
use fuser::{INodeNo, Notifier};
use futures_util::future::join_all;
use parking_lot::{Mutex, RwLock};
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub const ROOT_INO: u64 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FsFileType {
    Directory,
    RegularFile,
    Symlink,
}

impl FsFileType {
    pub fn to_fuser(self) -> fuser::FileType {
        match self {
            Self::Directory => fuser::FileType::Directory,
            Self::RegularFile => fuser::FileType::RegularFile,
            Self::Symlink => fuser::FileType::Symlink,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct FsAttr {
    pub ino: u64,
    pub size: u64,
    pub mtime: SystemTime,
    pub kind: FsFileType,
    pub perm: u16,
    pub nlink: u32,
    pub uid: u32,
    pub gid: u32,
}

impl FsAttr {
    pub fn to_fuser_attr(self) -> fuser::FileAttr {
        fuser::FileAttr {
            ino: INodeNo(self.ino),
            size: self.size,
            blocks: self.size.div_ceil(512),
            atime: self.mtime,
            mtime: self.mtime,
            ctime: self.mtime,
            crtime: self.mtime,
            kind: self.kind.to_fuser(),
            perm: self.perm,
            nlink: self.nlink,
            uid: self.uid,
            gid: self.gid,
            rdev: 0,
            blksize: 4096,
            flags: 0,
        }
    }
}

#[derive(Debug, Clone)]
pub enum NodeKind {
    Root,
    TermsDir,
    CurrentSymlink {
        target: String,
    },
    TermDir {
        term_key: String,
        is_current: bool,
    },
    CourseDir {
        course_id: String,
        is_current: bool,
    },
    ContentsRoot {
        course_id: String,
        is_current: bool,
    },
    ContentFolder {
        course_id: String,
        content_id: String,
        depth: usize,
        is_current: bool,
        readme: Option<Vec<u8>>,
    },
    ContentItemDir {
        course_id: String,
        content_id: String,
        is_current: bool,
        item: CourseContent,
    },
    AssignmentsDir {
        course_id: String,
        is_current: bool,
    },
    AssignmentDir {
        course_id: String,
        content_id: String,
        is_current: bool,
        item: CourseContent,
    },
    AssignmentAttachmentsDir {
        course_id: String,
        content_id: String,
        is_current: bool,
        item: CourseContent,
    },
    AssignmentSubmissionsDir {
        course_id: String,
        content_id: String,
        column_id: Option<String>,
        is_current: bool,
    },
    AssignmentAttemptDir {
        course_id: String,
        attempt: AssignmentAttempt,
        is_current: bool,
    },
    RecordingsDir {
        course_id: String,
        is_current: bool,
    },
    SegmentsDir {
        course_id: String,
        names: Arc<Vec<String>>,
    },
    PlaybackDir {
        course_id: String,
        name: String,
    },
    MediaFile {
        file: MediaFile,
        size: Option<u64>,
    },
    AnnouncementsDir {
        course_id: String,
        is_current: bool,
    },
    Symlink {
        target: String,
    },
    VirtualFile {
        content: Arc<Vec<u8>>,
    },
    LazyGradesFile {
        course_id: String,
        is_current: bool,
        cached: Option<Arc<Vec<u8>>>,
        fetched_at: Option<Instant>,
    },
    RemoteFile {
        url: String,
        size: Option<u64>,
        size_known: bool,
    },
}

#[derive(Debug, Clone)]
pub struct DirChild {
    pub name: String,
    pub ino: u64,
    pub file_type: FsFileType,
}

#[derive(Debug, Clone)]
pub struct Node {
    pub ino: u64,
    pub parent: u64,
    pub kind: NodeKind,
    pub mtime: SystemTime,
    pub children: Vec<DirChild>,
    pub loaded_at: Option<Instant>,
}

impl Node {
    pub fn file_type(&self) -> FsFileType {
        match &self.kind {
            NodeKind::CurrentSymlink { .. } | NodeKind::Symlink { .. } => FsFileType::Symlink,
            NodeKind::VirtualFile { .. }
            | NodeKind::MediaFile { .. }
            | NodeKind::LazyGradesFile { .. }
            | NodeKind::RemoteFile { .. } => FsFileType::RegularFile,
            _ => FsFileType::Directory,
        }
    }

    pub fn size(&self) -> u64 {
        match &self.kind {
            NodeKind::CurrentSymlink { target } | NodeKind::Symlink { target } => {
                target.len() as u64
            }
            NodeKind::VirtualFile { content } => content.len() as u64,
            NodeKind::LazyGradesFile { cached, .. } => {
                cached.as_ref().map(|c| c.len() as u64).unwrap_or(0)
            }
            NodeKind::RemoteFile { size, .. } | NodeKind::MediaFile { size, .. } => {
                size.unwrap_or(0)
            }
            _ => 0,
        }
    }

    pub fn to_attr(&self, uid: u32, gid: u32) -> FsAttr {
        let kind = self.file_type();
        let size = self.size();
        let (perm, nlink) = match kind {
            FsFileType::Directory => (0o555, 2),
            FsFileType::Symlink => (0o777, 1),
            FsFileType::RegularFile => (0o444, 1),
        };
        FsAttr {
            ino: self.ino,
            size,
            mtime: self.mtime,
            kind,
            perm,
            nlink,
            uid,
            gid,
        }
    }
}

pub fn is_ignored_macos_name(name: &str) -> bool {
    name.starts_with("._")
        || matches!(
            name,
            ".DS_Store"
                | "Icon\r"
                | ".Spotlight-V100"
                | ".fseventsd"
                | ".Trashes"
                | ".TemporaryItems"
                | ".ql_disablethumbnails"
                | ".ql_disablecache"
                | ".metadata_never_index"
                | ".hidden"
                | ".VolumeIcon.icns"
        )
}

pub enum OpenFileBacking {
    Memory(Arc<Vec<u8>>),
    DiskFile {
        path: PathBuf,
        size: u64,
        direct_io: bool,
    },
}

pub struct Vfs {
    source: Arc<dyn BlackboardSource>,
    config: Config,
    pub i18n: I18n,
    uid: u32,
    gid: u32,
    next_ino: AtomicU64,
    nodes: RwLock<HashMap<u64, Node>>,
    key_to_ino: RwLock<HashMap<String, u64>>,
    courses_index: RwLock<HashMap<String, Course>>,
    dir_locks: KeyedLocks<u64>,
    revalidating: Mutex<HashSet<u64>>,
    notifier: RwLock<Option<Notifier>>,
    mount_time: SystemTime,
}

impl Vfs {
    pub fn new(source: Arc<dyn BlackboardSource>, config: Config, i18n: I18n) -> Self {
        let uid = unsafe { libc::geteuid() };
        let gid = unsafe { libc::getegid() };
        let now = SystemTime::now();

        let root = Node {
            ino: ROOT_INO,
            parent: ROOT_INO,
            kind: NodeKind::Root,
            mtime: now,
            children: Vec::new(),
            loaded_at: None,
        };

        let mut nodes = HashMap::new();
        nodes.insert(ROOT_INO, root);
        let mut key_to_ino = HashMap::new();
        key_to_ino.insert("root".to_string(), ROOT_INO);

        Self {
            source,
            config,
            i18n,
            uid,
            gid,
            next_ino: AtomicU64::new(ROOT_INO + 1),
            nodes: RwLock::new(nodes),
            key_to_ino: RwLock::new(key_to_ino),
            courses_index: RwLock::new(HashMap::new()),
            dir_locks: KeyedLocks::new(),
            revalidating: Mutex::new(HashSet::new()),
            notifier: RwLock::new(None),
            mount_time: now,
        }
    }

    pub fn set_notifier(&self, notifier: Notifier) {
        *self.notifier.write() = Some(notifier);
    }

    fn notify_inval(&self, ino: u64) {
        if let Some(notifier) = self.notifier.read().as_ref() {
            let _ = notifier.inval_inode(INodeNo(ino), 0, 0);
        }
    }

    pub fn cache_stats(&self) -> CacheStats {
        self.source.cache_stats()
    }

    pub fn inode_count(&self) -> usize {
        self.nodes.read().len()
    }

    fn ttl_for(&self, is_current: bool) -> Duration {
        if is_current {
            Duration::from_secs(self.config.current_term_ttl_secs)
        } else {
            Duration::from_secs(self.config.past_term_ttl_secs)
        }
    }

    fn upsert_node(
        &self,
        key: String,
        parent: u64,
        kind: NodeKind,
        mtime: SystemTime,
    ) -> (u64, FsFileType) {
        if let Some(ino) = self.key_to_ino.read().get(&key).copied() {
            let mut nodes = self.nodes.write();
            if let Some(node) = nodes.get_mut(&ino) {
                node.parent = parent;
                match (&node.kind, &kind) {
                    (
                        NodeKind::RemoteFile {
                            size: old_size,
                            size_known: true,
                            ..
                        },
                        NodeKind::RemoteFile {
                            url, size: None, ..
                        },
                    ) => {
                        node.kind = NodeKind::RemoteFile {
                            url: url.clone(),
                            size: *old_size,
                            size_known: true,
                        };
                    }
                    (
                        NodeKind::LazyGradesFile {
                            cached: old_cached,
                            fetched_at: old_fetched,
                            ..
                        },
                        NodeKind::LazyGradesFile {
                            course_id,
                            is_current,
                            cached: None,
                            ..
                        },
                    ) => {
                        node.kind = NodeKind::LazyGradesFile {
                            course_id: course_id.clone(),
                            is_current: *is_current,
                            cached: old_cached.clone(),
                            fetched_at: *old_fetched,
                        };
                    }
                    (
                        NodeKind::SegmentsDir { names: old, .. },
                        NodeKind::SegmentsDir { names: new, .. },
                    ) if old != new => {
                        node.loaded_at = None;
                        node.kind = kind;
                    }
                    _ => node.kind = kind,
                }
                if mtime != UNIX_EPOCH {
                    node.mtime = mtime;
                }
                return (ino, node.file_type());
            }
        }

        let ino = self.next_ino.fetch_add(1, Ordering::Relaxed);
        let node = Node {
            ino,
            parent,
            kind,
            mtime,
            children: Vec::new(),
            loaded_at: None,
        };
        let ft = node.file_type();
        self.key_to_ino.write().insert(key, ino);
        self.nodes.write().insert(ino, node);
        (ino, ft)
    }

    pub fn get_node(&self, ino: u64) -> Option<Node> {
        self.nodes.read().get(&ino).cloned()
    }

    pub async fn getattr(self: &Arc<Self>, ino: u64) -> Option<FsAttr> {
        let node = self.get_node(ino)?;
        match node.kind {
            NodeKind::LazyGradesFile {
                ref course_id,
                is_current,
                ref cached,
                fetched_at,
            } => {
                if cached.is_none() {
                    let _ = self.populate_grades_file(ino, course_id, is_current).await;
                } else if fetched_at
                    .map(|t| t.elapsed() >= self.ttl_for(is_current))
                    .unwrap_or(true)
                {
                    self.spawn_grades_revalidate(ino, course_id.clone(), is_current);
                }
            }
            NodeKind::RemoteFile {
                ref url,
                size_known: false,
                ..
            } => {
                let head = self
                    .source
                    .resolve_head(url, self.config.past_term_ttl_secs)
                    .await;
                let mut nodes = self.nodes.write();
                if let Some(n) = nodes.get_mut(&ino) {
                    if let NodeKind::RemoteFile {
                        size, size_known, ..
                    } = &mut n.kind
                        && let Some(sz) = head.size
                    {
                        *size = Some(sz);
                        *size_known = true;
                    }
                    if let Some(ts) = head.mtime.filter(|&t| t > 0) {
                        n.mtime = UNIX_EPOCH + Duration::from_secs(ts as u64);
                    }
                }
            }
            _ => {}
        }
        self.get_node(ino).map(|n| n.to_attr(self.uid, self.gid))
    }

    pub async fn lookup(
        self: &Arc<Self>,
        parent: u64,
        name: &str,
    ) -> anyhow::Result<Option<FsAttr>> {
        if is_ignored_macos_name(name) {
            return Ok(None);
        }
        let children = self.list_dir(parent).await?;
        let Some(child) = children.into_iter().find(|c| c.name == name) else {
            return Ok(None);
        };
        Ok(self.getattr(child.ino).await)
    }

    pub async fn resolve_path(self: &Arc<Self>, path: &str) -> anyhow::Result<Option<u64>> {
        let trimmed = path.trim_matches('/');
        if trimmed.is_empty() {
            return Ok(Some(ROOT_INO));
        }
        let mut cur = ROOT_INO;
        for seg in trimmed.split('/').filter(|s| !s.is_empty()) {
            if is_ignored_macos_name(seg) {
                return Ok(None);
            }
            let children = self.list_dir(cur).await?;
            let Some(child) = children.into_iter().find(|c| c.name == seg) else {
                return Ok(None);
            };
            cur = child.ino;
        }
        Ok(Some(cur))
    }

    pub async fn readlink(&self, ino: u64) -> Option<String> {
        match self.get_node(ino)?.kind {
            NodeKind::CurrentSymlink { target } | NodeKind::Symlink { target } => Some(target),
            _ => None,
        }
    }

    /// List directory children with true stale-while-revalidate (SWR):
    /// - Fresh: returns cached children immediately.
    /// - Stale: returns cached children immediately and refreshes in the background,
    ///   pushing a kernel `inval_inode` notification on completion.
    /// - Unloaded (first access or after explicit `refresh`): fetches synchronously (single-flight).
    pub async fn list_dir(self: &Arc<Self>, ino: u64) -> anyhow::Result<Vec<DirChild>> {
        let Some(snapshot) = self.get_node(ino) else {
            anyhow::bail!("inode {ino} not found");
        };
        let ttl = self.node_ttl(&snapshot.kind);
        if let Some(loaded) = snapshot.loaded_at {
            if loaded.elapsed() >= ttl {
                self.spawn_dir_revalidate(ino);
            }
            return Ok(snapshot.children);
        }

        self.load_dir_now(ino, false).await
    }

    fn spawn_dir_revalidate(self: &Arc<Self>, ino: u64) {
        if !self.revalidating.lock().insert(ino) {
            return;
        }
        let vfs = Arc::clone(self);
        tokio::spawn(async move {
            let res = vfs.load_dir_now(ino, true).await;
            vfs.revalidating.lock().remove(&ino);
            match res {
                Ok(_) => vfs.notify_inval(ino),
                Err(e) => log::debug!("background SWR refresh failed for inode {ino}: {e}"),
            }
        });
    }

    fn spawn_grades_revalidate(self: &Arc<Self>, ino: u64, course_id: String, is_current: bool) {
        if !self.revalidating.lock().insert(ino) {
            return;
        }
        let vfs = Arc::clone(self);
        tokio::spawn(async move {
            let res = vfs.populate_grades_file(ino, &course_id, is_current).await;
            vfs.revalidating.lock().remove(&ino);
            match res {
                Ok(_) => vfs.notify_inval(ino),
                Err(e) => log::debug!("background grades SWR failed for {course_id}: {e}"),
            }
        });
    }

    async fn load_dir_now(&self, ino: u64, force_reload: bool) -> anyhow::Result<Vec<DirChild>> {
        let lock = self.dir_locks.get(ino);
        let _guard = lock.lock().await;

        let Some(snapshot) = self.get_node(ino) else {
            anyhow::bail!("inode {ino} not found");
        };
        let ttl = self.node_ttl(&snapshot.kind);
        if !force_reload
            && let Some(loaded) = snapshot.loaded_at
            && loaded.elapsed() < ttl
        {
            return Ok(snapshot.children);
        }

        let children = match &snapshot.kind {
            NodeKind::Root => self.load_root_children().await?,
            NodeKind::TermsDir => self.load_terms_children().await?,
            NodeKind::TermDir {
                term_key,
                is_current,
            } => self.load_term_courses(ino, term_key, *is_current).await?,
            NodeKind::CourseDir {
                course_id,
                is_current,
            } => self.load_course_sections(ino, course_id, *is_current),
            NodeKind::RecordingsDir { course_id, .. } => {
                self.load_recordings(ino, course_id).await?
            }
            NodeKind::SegmentsDir { course_id, names } => names
                .iter()
                .map(|name| {
                    self.media_child(
                        ino,
                        recording_id(name),
                        NodeKind::PlaybackDir {
                            course_id: course_id.clone(),
                            name: name.clone(),
                        },
                    )
                })
                .collect(),
            NodeKind::PlaybackDir { course_id, name } => {
                self.load_playback(ino, course_id, name).await?
            }
            NodeKind::ContentsRoot {
                course_id,
                is_current,
            } => {
                self.load_content_folder(ino, course_id, None, 1, *is_current, None)
                    .await?
            }
            NodeKind::ContentFolder {
                course_id,
                content_id,
                depth,
                is_current,
                readme,
            } => {
                self.load_content_folder(
                    ino,
                    course_id,
                    Some(content_id.as_str()),
                    *depth,
                    *is_current,
                    readme.clone(),
                )
                .await?
            }
            NodeKind::ContentItemDir {
                course_id,
                content_id,
                is_current,
                item,
            } => {
                self.load_content_item_dir(ino, course_id, content_id, item, *is_current)
                    .await
            }
            NodeKind::AssignmentsDir {
                course_id,
                is_current,
            } => {
                self.load_assignments_dir(ino, course_id, *is_current)
                    .await?
            }
            NodeKind::AssignmentDir {
                course_id,
                content_id,
                is_current,
                item,
            } => {
                self.load_assignment_dir(ino, course_id, content_id, item, *is_current)
                    .await
            }
            NodeKind::AssignmentAttachmentsDir {
                course_id,
                content_id,
                is_current,
                item,
            } => {
                self.load_assignment_attachments(ino, course_id, content_id, item, *is_current)
                    .await
            }
            NodeKind::AssignmentSubmissionsDir {
                course_id,
                content_id,
                column_id,
                is_current,
            } => {
                self.load_assignment_submissions(
                    ino,
                    course_id,
                    content_id,
                    column_id.as_deref(),
                    *is_current,
                )
                .await?
            }
            NodeKind::AssignmentAttemptDir {
                course_id,
                attempt,
                is_current,
            } => {
                self.load_assignment_attempt_dir(ino, course_id, attempt, *is_current)
                    .await
            }
            NodeKind::AnnouncementsDir {
                course_id,
                is_current,
            } => {
                self.load_announcements_dir(ino, course_id, *is_current)
                    .await?
            }
            _ => Vec::new(),
        };

        let mut nodes = self.nodes.write();
        if let Some(node) = nodes.get_mut(&ino) {
            node.children = children.clone();
            node.loaded_at = Some(Instant::now());
        }
        Ok(children)
    }

    fn node_ttl(&self, kind: &NodeKind) -> Duration {
        match kind {
            NodeKind::Root | NodeKind::TermsDir => self.ttl_for(true),
            NodeKind::TermDir { is_current, .. }
            | NodeKind::CourseDir { is_current, .. }
            | NodeKind::RecordingsDir { is_current, .. }
            | NodeKind::ContentsRoot { is_current, .. }
            | NodeKind::ContentFolder { is_current, .. }
            | NodeKind::ContentItemDir { is_current, .. }
            | NodeKind::AssignmentsDir { is_current, .. }
            | NodeKind::AssignmentDir { is_current, .. }
            | NodeKind::AssignmentAttachmentsDir { is_current, .. }
            | NodeKind::AssignmentSubmissionsDir { is_current, .. }
            | NodeKind::AssignmentAttemptDir { is_current, .. }
            | NodeKind::AnnouncementsDir { is_current, .. } => self.ttl_for(*is_current),
            _ => self.ttl_for(true),
        }
    }

    pub async fn open_file(self: &Arc<Self>, ino: u64) -> anyhow::Result<OpenFileBacking> {
        let Some(node) = self.get_node(ino) else {
            anyhow::bail!("inode {ino} not found");
        };
        match node.kind {
            NodeKind::VirtualFile { content } => Ok(OpenFileBacking::Memory(content)),
            NodeKind::MediaFile { file, .. } => {
                let (path, exact_size) = self.source.segment(&file).await?;
                if let Some(Node {
                    kind: NodeKind::MediaFile { size, .. },
                    ..
                }) = self.nodes.write().get_mut(&ino)
                {
                    *size = Some(exact_size);
                }
                // No HEAD storm on stat: the size is unknown until first open.
                // Always bypass stale kernel pages, including on repeated seeks.
                Ok(OpenFileBacking::DiskFile {
                    path,
                    size: exact_size,
                    direct_io: true,
                })
            }
            NodeKind::LazyGradesFile {
                course_id,
                is_current,
                cached,
                fetched_at,
            } => {
                let data = match cached {
                    Some(c) => {
                        if fetched_at
                            .map(|t| t.elapsed() >= self.ttl_for(is_current))
                            .unwrap_or(true)
                        {
                            self.spawn_grades_revalidate(ino, course_id, is_current);
                        }
                        c
                    }
                    None => {
                        self.populate_grades_file(ino, &course_id, is_current)
                            .await?
                    }
                };
                Ok(OpenFileBacking::Memory(data))
            }
            NodeKind::RemoteFile {
                url, size_known, ..
            } => {
                let (path, exact_size) = self.source.ensure_blob(&url).await?;
                {
                    let mut nodes = self.nodes.write();
                    if let Some(n) = nodes.get_mut(&ino)
                        && let NodeKind::RemoteFile {
                            size,
                            size_known: known,
                            ..
                        } = &mut n.kind
                    {
                        *size = Some(exact_size);
                        *known = true;
                    }
                }
                Ok(OpenFileBacking::DiskFile {
                    path,
                    size: exact_size,
                    direct_io: !size_known,
                })
            }
            _ => anyhow::bail!("inode {ino} is not a regular file"),
        }
    }

    /// Explicitly invalidate cached metadata (full or subtree) and notify the kernel.
    pub fn refresh(&self, target_path: Option<&str>) -> anyhow::Result<usize> {
        if let Some(raw) = target_path
            .map(str::trim)
            .filter(|s| !s.is_empty() && *s != "/")
        {
            let segments: Vec<&str> = raw.split('/').filter(|s| !s.is_empty()).collect();
            if let Some(ino) = self.resolve_cached_path(&segments) {
                let mut invalidated_inos = Vec::new();
                let mut course_id_to_clear = None;
                {
                    let mut nodes = self.nodes.write();
                    let mut queue = VecDeque::new();
                    queue.push_back(ino);
                    while let Some(cur) = queue.pop_front() {
                        if let Some(node) = nodes.get_mut(&cur) {
                            node.loaded_at = None;
                            if let NodeKind::LazyGradesFile { fetched_at, .. } = &mut node.kind {
                                *fetched_at = None;
                            }
                            if course_id_to_clear.is_none() {
                                course_id_to_clear =
                                    node_course_id(&node.kind).map(ToOwned::to_owned);
                            }
                            invalidated_inos.push(cur);
                            for ch in &node.children {
                                queue.push_back(ch.ino);
                            }
                        }
                    }
                }
                if let Some(cid) = course_id_to_clear {
                    self.source.invalidate_course(&cid)?;
                } else {
                    self.source.invalidate_all()?;
                }
                for inv in &invalidated_inos {
                    self.notify_inval(*inv);
                }
                return Ok(invalidated_inos.len());
            }
        }

        let inos: Vec<u64> = {
            let mut nodes = self.nodes.write();
            let mut list = Vec::with_capacity(nodes.len());
            for (&ino, node) in nodes.iter_mut() {
                node.loaded_at = None;
                if let NodeKind::LazyGradesFile { fetched_at, .. } = &mut node.kind {
                    *fetched_at = None;
                }
                list.push(ino);
            }
            list
        };
        self.source.invalidate_all()?;
        for ino in &inos {
            self.notify_inval(*ino);
        }
        Ok(inos.len())
    }

    fn resolve_cached_path(&self, segments: &[&str]) -> Option<u64> {
        let nodes = self.nodes.read();
        let mut cur = ROOT_INO;
        for seg in segments {
            let node = nodes.get(&cur)?;
            let next = node.children.iter().find(|c| c.name == *seg)?;
            cur = next.ino;
        }
        Some(cur)
    }

    // ---- Tree builders ----

    async fn fetch_enrollments(&self) -> anyhow::Result<Vec<Course>> {
        let courses = self
            .source
            .enrollments(self.config.current_term_ttl_secs)
            .await?;
        let mut idx = self.courses_index.write();
        idx.clear();
        for c in &courses {
            idx.insert(c.id.clone(), c.clone());
        }
        Ok(courses)
    }

    fn latest_term_dir(courses: &[Course]) -> Option<String> {
        courses
            .iter()
            .filter(|c| c.term_sort_key > 0 && c.term_dir_name.is_some())
            .max_by_key(|c| c.term_sort_key)
            .and_then(|c| c.term_dir_name.clone())
    }

    async fn load_root_children(&self) -> anyhow::Result<Vec<DirChild>> {
        let courses = self.fetch_enrollments().await?;
        let mut children = Vec::new();

        let p = self.i18n.paths();
        if let Some(latest) = Self::latest_term_dir(&courses) {
            let target = format!("{}/{latest}", p.terms);
            let (ino, file_type) = self.upsert_node(
                "current".to_string(),
                ROOT_INO,
                NodeKind::CurrentSymlink { target },
                self.mount_time,
            );
            children.push(DirChild {
                name: p.current.to_string(),
                ino,
                file_type,
            });
        }

        let (ino, file_type) = self.upsert_node(
            "terms".to_string(),
            ROOT_INO,
            NodeKind::TermsDir,
            self.mount_time,
        );
        children.push(DirChild {
            name: p.terms.to_string(),
            ino,
            file_type,
        });

        Ok(children)
    }

    async fn load_terms_children(&self) -> anyhow::Result<Vec<DirChild>> {
        let courses = self.fetch_enrollments().await?;
        let latest = Self::latest_term_dir(&courses);
        let terms_ino = *self.key_to_ino.read().get("terms").unwrap_or(&ROOT_INO);

        let mut term_dirs: Vec<(String, i32)> = Vec::new();
        let mut seen = HashSet::new();
        let mut has_uncategorized = false;

        for c in &courses {
            if let Some(ref td) = c.term_dir_name {
                if seen.insert(td.clone()) {
                    term_dirs.push((td.clone(), c.term_sort_key));
                }
            } else {
                has_uncategorized = true;
            }
        }
        term_dirs.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));

        let mut children = Vec::new();
        for (td, _) in term_dirs {
            let is_current = latest.as_deref() == Some(td.as_str());
            let (ino, file_type) = self.upsert_node(
                format!("term:{td}"),
                terms_ino,
                NodeKind::TermDir {
                    term_key: td.clone(),
                    is_current,
                },
                self.mount_time,
            );
            children.push(DirChild {
                name: td,
                ino,
                file_type,
            });
        }

        if has_uncategorized {
            let (ino, file_type) = self.upsert_node(
                "term:__uncategorized__".to_string(),
                terms_ino,
                NodeKind::TermDir {
                    term_key: "__uncategorized__".to_string(),
                    is_current: false,
                },
                self.mount_time,
            );
            children.push(DirChild {
                name: self.i18n.paths().uncategorized.to_string(),
                ino,
                file_type,
            });
        }

        Ok(children)
    }

    async fn load_term_courses(
        &self,
        parent_ino: u64,
        term_key: &str,
        is_current: bool,
    ) -> anyhow::Result<Vec<DirChild>> {
        let courses = self.fetch_enrollments().await?;
        let mut matching: Vec<&Course> = courses
            .iter()
            .filter(|c| match &c.term_dir_name {
                Some(td) => td == term_key,
                None => term_key == "__uncategorized__",
            })
            .collect();
        matching.sort_by(|a, b| a.title.cmp(&b.title).then_with(|| a.id.cmp(&b.id)));

        let mut used = HashMap::new();
        let mut children = Vec::new();
        for c in matching {
            let name = deduplicate_name(sanitize_filename(&c.title), false, &mut used);
            let (ino, file_type) = self.upsert_node(
                format!("course:{}", c.id),
                parent_ino,
                NodeKind::CourseDir {
                    course_id: c.id.clone(),
                    is_current,
                },
                self.mount_time,
            );
            children.push(DirChild {
                name,
                ino,
                file_type,
            });
        }
        Ok(children)
    }

    fn load_course_sections(
        &self,
        parent_ino: u64,
        course_id: &str,
        is_current: bool,
    ) -> Vec<DirChild> {
        let p = self.i18n.paths();
        let sections: Vec<(String, String, NodeKind)> = vec![
            (
                p.contents.to_string(),
                format!("course:{course_id}:contents"),
                NodeKind::ContentsRoot {
                    course_id: course_id.to_string(),
                    is_current,
                },
            ),
            (
                p.assignments.to_string(),
                format!("course:{course_id}:assignments"),
                NodeKind::AssignmentsDir {
                    course_id: course_id.to_string(),
                    is_current,
                },
            ),
            (
                p.recordings.to_string(),
                format!("course:{course_id}:recordings"),
                NodeKind::RecordingsDir {
                    course_id: course_id.to_owned(),
                    is_current,
                },
            ),
            (
                p.announcements.to_string(),
                format!("course:{course_id}:announcements"),
                NodeKind::AnnouncementsDir {
                    course_id: course_id.to_string(),
                    is_current,
                },
            ),
            (
                p.grades_file.to_string(),
                format!("course:{course_id}:grades"),
                NodeKind::LazyGradesFile {
                    course_id: course_id.to_string(),
                    is_current,
                    cached: None,
                    fetched_at: None,
                },
            ),
        ];

        sections
            .into_iter()
            .map(|(name, key, kind)| {
                let (ino, file_type) = self.upsert_node(key, parent_ino, kind, self.mount_time);
                DirChild {
                    name,
                    ino,
                    file_type,
                }
            })
            .collect()
    }

    fn media_child(&self, parent: u64, name: String, kind: NodeKind) -> DirChild {
        let (ino, file_type) = self.upsert_node(
            format!("media:{parent}:{name}"),
            parent,
            kind,
            self.mount_time,
        );
        DirChild {
            name,
            ino,
            file_type,
        }
    }

    async fn load_recordings(&self, parent: u64, course: &str) -> anyhow::Result<Vec<DirChild>> {
        let names = self.source.recording_names(course).await?;
        if names.is_empty() {
            return Ok(vec![]);
        }
        // One local, single-variant master per lesson. Even stat() on the whole
        // directory won't establish a player session for every recording.
        let mut children = Vec::with_capacity(names.len() + 1);
        for name in &names {
            let id = recording_id(name);
            let master = format!(
                "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=4000000\n.segments/{id}/index.m3u8\n"
            );
            children.push(self.media_child(
                parent,
                format!("{name}.m3u8"),
                NodeKind::VirtualFile {
                    content: Arc::new(master.into_bytes()),
                },
            ));
        }
        children.push(self.media_child(
            parent,
            ".segments".into(),
            NodeKind::SegmentsDir {
                course_id: course.to_owned(),
                names: Arc::new(names),
            },
        ));
        Ok(children)
    }

    async fn load_playback(
        &self,
        parent: u64,
        course: &str,
        name: &str,
    ) -> anyhow::Result<Vec<DirChild>> {
        let playlist = self.source.playback(course, name).await?;
        let mut children = Vec::with_capacity(playlist.files.len() + playlist.keys.len() + 1);
        children.push(self.media_child(
            parent,
            "index.m3u8".into(),
            NodeKind::VirtualFile {
                content: Arc::new(playlist.text.into_bytes()),
            },
        ));
        for (name, key) in playlist.keys {
            children.push(self.media_child(
                parent,
                name,
                NodeKind::VirtualFile {
                    content: Arc::new(key),
                },
            ));
        }
        for (name, file) in playlist.files {
            children.push(self.media_child(parent, name, NodeKind::MediaFile { file, size: None }));
        }
        Ok(children)
    }

    async fn load_content_folder(
        &self,
        parent_ino: u64,
        course_id: &str,
        parent_id: Option<&str>,
        depth: usize,
        is_current: bool,
        folder_readme: Option<Vec<u8>>,
    ) -> anyhow::Result<Vec<DirChild>> {
        let ttl = self.ttl_for(is_current).as_secs();
        let items = self.source.contents(course_id, parent_id, ttl).await?;

        let assignment_names: HashMap<String, String> =
            if items.iter().any(|i| i.kind == ContentKind::Assignment) {
                self.source
                    .course_assignments(course_id, ttl)
                    .await
                    .unwrap_or_default()
                    .into_iter()
                    .map(|a| (a.content.id, a.canonical_name))
                    .collect()
            } else {
                HashMap::new()
            };

        let mut children = Vec::new();
        let mut used = HashMap::new();

        if let Some(readme) = folder_readme {
            let rname =
                deduplicate_name(self.i18n.paths().readme_file.to_string(), true, &mut used);
            let (ino, file_type) = self.upsert_node(
                format!(
                    "course:{course_id}:folder_readme:{}",
                    parent_id.unwrap_or("root")
                ),
                parent_ino,
                NodeKind::VirtualFile {
                    content: Arc::new(readme),
                },
                self.mount_time,
            );
            children.push(DirChild {
                name: rname,
                ino,
                file_type,
            });
        }

        let total = items.len();
        for (idx, item) in items.into_iter().enumerate() {
            let ordered = format_ordered_name(idx + 1, total, &item.title);
            let name = deduplicate_name(ordered, false, &mut used);
            let mtime = item
                .modified
                .map(|dt| UNIX_EPOCH + Duration::from_secs(dt.timestamp().max(0) as u64))
                .unwrap_or(self.mount_time);

            if item.kind == ContentKind::Assignment
                && let Some(canonical) = assignment_names.get(&item.id)
            {
                let prefix = "../".repeat(depth);
                let target = format!("{prefix}{}/{canonical}", self.i18n.paths().assignments);
                let (ino, file_type) = self.upsert_node(
                    format!("course:{course_id}:content_assign_link:{}", item.id),
                    parent_ino,
                    NodeKind::Symlink { target },
                    mtime,
                );
                children.push(DirChild {
                    name,
                    ino,
                    file_type,
                });
                continue;
            }

            let (key, kind) = if item.kind.is_container() {
                let readme = item
                    .has_readme_info()
                    .then(|| render_content_readme(&item, self.i18n).into_bytes());
                (
                    format!("course:{course_id}:folder:{}", item.id),
                    NodeKind::ContentFolder {
                        course_id: course_id.to_string(),
                        content_id: item.id,
                        depth: depth + 1,
                        is_current,
                        readme,
                    },
                )
            } else {
                // Non-flattening: preserve teacher item title as an ordered directory (`01-Title/`).
                (
                    format!("course:{course_id}:item:{}", item.id),
                    NodeKind::ContentItemDir {
                        course_id: course_id.to_string(),
                        content_id: item.id.clone(),
                        is_current,
                        item,
                    },
                )
            };

            let (ino, file_type) = self.upsert_node(key, parent_ino, kind, mtime);
            children.push(DirChild {
                name,
                ino,
                file_type,
            });
        }

        Ok(children)
    }

    async fn load_content_item_dir(
        &self,
        parent_ino: u64,
        course_id: &str,
        content_id: &str,
        item: &CourseContent,
        is_current: bool,
    ) -> Vec<DirChild> {
        let files = item.all_files();
        let mut children = Vec::new();
        let mut used = HashMap::new();
        let mtime = item
            .modified
            .map(|dt| UNIX_EPOCH + Duration::from_secs(dt.timestamp().max(0) as u64))
            .unwrap_or(self.mount_time);

        if item.has_readme_info() || files.is_empty() {
            let md = render_content_readme(item, self.i18n).into_bytes();
            let rname =
                deduplicate_name(self.i18n.paths().readme_file.to_string(), true, &mut used);
            let (ino, file_type) = self.upsert_node(
                format!("course:{course_id}:item_readme:{content_id}"),
                parent_ino,
                NodeKind::VirtualFile {
                    content: Arc::new(md),
                },
                mtime,
            );
            children.push(DirChild {
                name: rname,
                ino,
                file_type,
            });
        }

        let ttl = self.ttl_for(is_current).as_secs();
        self.append_remote_files(
            &mut children,
            &mut used,
            parent_ino,
            &format!("course:{course_id}:item_file:{content_id}"),
            &files,
            ttl,
            mtime,
        )
        .await;

        children
    }

    #[allow(clippy::too_many_arguments)]
    async fn append_remote_files(
        &self,
        children: &mut Vec<DirChild>,
        used: &mut HashMap<String, usize>,
        parent_ino: u64,
        key_prefix: &str,
        files: &[ContentFile],
        ttl_secs: u64,
        fallback_mtime: SystemTime,
    ) {
        let futs = files.iter().map(|f| {
            let f = f.clone();
            async move {
                if let Some(sz) = f.size {
                    return (f, Some(sz), None);
                }
                let head = self.source.resolve_head(&f.url, ttl_secs).await;
                (f, head.size, head.mtime)
            }
        });
        for (idx, (file, size_opt, head_mtime)) in join_all(futs).await.into_iter().enumerate() {
            let fname = deduplicate_name(sanitize_filename(&file.name), true, used);
            let f_mtime = head_mtime
                .filter(|&ts| ts > 0)
                .map(|ts| UNIX_EPOCH + Duration::from_secs(ts as u64))
                .unwrap_or(fallback_mtime);
            let (ino, file_type) = self.upsert_node(
                format!("{key_prefix}:{idx}"),
                parent_ino,
                NodeKind::RemoteFile {
                    url: file.url,
                    size: size_opt,
                    size_known: size_opt.is_some(),
                },
                f_mtime,
            );
            children.push(DirChild {
                name: fname,
                ino,
                file_type,
            });
        }
    }

    async fn load_assignments_dir(
        &self,
        parent_ino: u64,
        course_id: &str,
        is_current: bool,
    ) -> anyhow::Result<Vec<DirChild>> {
        let ttl = self.ttl_for(is_current).as_secs();
        let indexed = self.source.course_assignments(course_id, ttl).await?;
        Ok(indexed
            .into_iter()
            .map(|entry| {
                let mtime = entry
                    .content
                    .modified
                    .map(|dt| UNIX_EPOCH + Duration::from_secs(dt.timestamp().max(0) as u64))
                    .unwrap_or(self.mount_time);
                let (ino, file_type) = self.upsert_node(
                    format!("course:{course_id}:assignment:{}", entry.content.id),
                    parent_ino,
                    NodeKind::AssignmentDir {
                        course_id: course_id.to_string(),
                        content_id: entry.content.id.clone(),
                        is_current,
                        item: entry.content,
                    },
                    mtime,
                );
                DirChild {
                    name: entry.canonical_name,
                    ino,
                    file_type,
                }
            })
            .collect())
    }

    async fn populate_grades_file(
        &self,
        ino: u64,
        course_id: &str,
        is_current: bool,
    ) -> anyhow::Result<Arc<Vec<u8>>> {
        let ttl = self.ttl_for(is_current).as_secs();
        let grades = self.source.course_grade(course_id, ttl).await?;
        let course = self
            .courses_index
            .read()
            .get(course_id)
            .cloned()
            .unwrap_or_else(|| Course {
                id: course_id.to_string(),
                external_id: course_id.to_string(),
                name: course_id.to_string(),
                title: course_id.to_string(),
                description: String::new(),
                term_id: None,
                term_name: None,
                term_dir_name: None,
                term_sort_key: 0,
                role: CourseRole::Student,
                is_available: true,
            });
        let md = Arc::new(render_grades(&course, &grades, self.i18n).into_bytes());
        let mut nodes = self.nodes.write();
        if let Some(n) = nodes.get_mut(&ino)
            && let NodeKind::LazyGradesFile {
                cached, fetched_at, ..
            } = &mut n.kind
        {
            *cached = Some(md.clone());
            *fetched_at = Some(Instant::now());
        }
        Ok(md)
    }

    async fn load_assignment_dir(
        &self,
        parent_ino: u64,
        course_id: &str,
        content_id: &str,
        item: &CourseContent,
        is_current: bool,
    ) -> Vec<DirChild> {
        let ttl = self.ttl_for(is_current).as_secs();
        let grade_match: Option<GradeItem> = self
            .source
            .course_grade(course_id, ttl)
            .await
            .ok()
            .and_then(|cg| {
                cg.items.into_iter().find(|g| {
                    g.column.content_id.as_deref() == Some(content_id)
                        || item
                            .grade_column_id
                            .as_deref()
                            .is_some_and(|cid| g.column.id == cid)
                })
            });

        let column_id = item
            .grade_column_id
            .clone()
            .or_else(|| grade_match.as_ref().map(|g| g.column.id.clone()));

        let info_md = render_assignment_info(item, grade_match.as_ref(), self.i18n).into_bytes();
        let mtime = item
            .modified
            .map(|dt| UNIX_EPOCH + Duration::from_secs(dt.timestamp().max(0) as u64))
            .unwrap_or(self.mount_time);

        let p = self.i18n.paths();
        let entries = vec![
            (
                p.info_file.to_string(),
                format!("course:{course_id}:assignment_info:{content_id}"),
                NodeKind::VirtualFile {
                    content: Arc::new(info_md),
                },
            ),
            (
                p.attachments.to_string(),
                format!("course:{course_id}:assignment_atts:{content_id}"),
                NodeKind::AssignmentAttachmentsDir {
                    course_id: course_id.to_string(),
                    content_id: content_id.to_string(),
                    is_current,
                    item: item.clone(),
                },
            ),
            (
                p.submissions.to_string(),
                format!("course:{course_id}:assignment_subs:{content_id}"),
                NodeKind::AssignmentSubmissionsDir {
                    course_id: course_id.to_string(),
                    content_id: content_id.to_string(),
                    column_id,
                    is_current,
                },
            ),
        ];

        entries
            .into_iter()
            .map(|(name, key, kind)| {
                let (ino, file_type) = self.upsert_node(key, parent_ino, kind, mtime);
                DirChild {
                    name,
                    ino,
                    file_type,
                }
            })
            .collect()
    }

    async fn load_assignment_attachments(
        &self,
        parent_ino: u64,
        course_id: &str,
        content_id: &str,
        item: &CourseContent,
        is_current: bool,
    ) -> Vec<DirChild> {
        let mut files = item.all_files();
        let mut seen: HashSet<String> = files.iter().map(|f| f.url.clone()).collect();

        let ttl = self.ttl_for(is_current).as_secs();
        if let Ok(extra) = self
            .source
            .assignment_upload_attachments(course_id, content_id, ttl)
            .await
        {
            for att in extra {
                if seen.insert(att.url.clone()) {
                    files.push(att);
                }
            }
        }

        let mut children = Vec::new();
        let mut used = HashMap::new();
        self.append_remote_files(
            &mut children,
            &mut used,
            parent_ino,
            &format!("course:{course_id}:assignment_att_file:{content_id}"),
            &files,
            ttl,
            self.mount_time,
        )
        .await;
        children
    }

    async fn load_assignment_submissions(
        &self,
        parent_ino: u64,
        course_id: &str,
        content_id: &str,
        column_id: Option<&str>,
        is_current: bool,
    ) -> anyhow::Result<Vec<DirChild>> {
        let Some(col_id) = column_id else {
            return Ok(Vec::new());
        };
        let ttl = self.ttl_for(is_current).as_secs();
        let attempts = self
            .source
            .assignment_attempts(course_id, content_id, col_id, ttl)
            .await
            .unwrap_or_default();

        let mut used = HashMap::new();
        let mut children = Vec::new();
        for (idx, attempt) in attempts.into_iter().enumerate() {
            let date_prefix = attempt.submitted_at.map(format_local_date);
            let dir_name = deduplicate_name(
                self.i18n
                    .format_attempt_dir(idx + 1, date_prefix.as_deref()),
                false,
                &mut used,
            );
            let mtime = attempt
                .submitted_at
                .map(|dt| UNIX_EPOCH + Duration::from_secs(dt.timestamp().max(0) as u64))
                .unwrap_or(self.mount_time);
            let (ino, file_type) = self.upsert_node(
                format!("course:{course_id}:attempt:{content_id}:{}", attempt.id),
                parent_ino,
                NodeKind::AssignmentAttemptDir {
                    course_id: course_id.to_string(),
                    attempt,
                    is_current,
                },
                mtime,
            );
            children.push(DirChild {
                name: dir_name,
                ino,
                file_type,
            });
        }
        Ok(children)
    }

    async fn load_assignment_attempt_dir(
        &self,
        parent_ino: u64,
        course_id: &str,
        attempt: &AssignmentAttempt,
        is_current: bool,
    ) -> Vec<DirChild> {
        let mut children = Vec::new();
        let mut used = HashMap::new();
        let mtime = attempt
            .submitted_at
            .map(|dt| UNIX_EPOCH + Duration::from_secs(dt.timestamp().max(0) as u64))
            .unwrap_or(self.mount_time);

        let fb_md = render_attempt_feedback(attempt, self.i18n).into_bytes();
        let fb_name =
            deduplicate_name(self.i18n.paths().feedback_file.to_string(), true, &mut used);
        let (fb_ino, fb_ft) = self.upsert_node(
            format!("course:{course_id}:attempt_fb:{}", attempt.id),
            parent_ino,
            NodeKind::VirtualFile {
                content: Arc::new(fb_md),
            },
            mtime,
        );
        children.push(DirChild {
            name: fb_name,
            ino: fb_ino,
            file_type: fb_ft,
        });

        let single_file_size = (attempt.files.len() == 1)
            .then_some(attempt.submission_size)
            .flatten();
        let files: Vec<ContentFile> = attempt
            .files
            .iter()
            .map(|f| ContentFile {
                name: f.name.clone(),
                mime_type: None,
                url: f.url.clone(),
                size: single_file_size,
            })
            .collect();
        let ttl = self.ttl_for(is_current).as_secs();
        self.append_remote_files(
            &mut children,
            &mut used,
            parent_ino,
            &format!("course:{course_id}:attempt_file:{}", attempt.id),
            &files,
            ttl,
            mtime,
        )
        .await;
        children
    }

    async fn load_announcements_dir(
        &self,
        parent_ino: u64,
        course_id: &str,
        is_current: bool,
    ) -> anyhow::Result<Vec<DirChild>> {
        let ttl = self.ttl_for(is_current).as_secs();
        let anns = self.source.announcements(course_id, ttl).await?;

        let mut used = HashMap::new();
        let mut children = Vec::new();
        for ann in anns {
            let date_str = format_local_date(ann.created);
            let base = format!("{date_str}_{}.md", sanitize_filename(&ann.title));
            let fname = deduplicate_name(base, true, &mut used);
            let md = render_announcement(&ann, self.i18n).into_bytes();
            let mtime = UNIX_EPOCH + Duration::from_secs(ann.created.timestamp().max(0) as u64);
            let (ino, file_type) = self.upsert_node(
                format!("course:{course_id}:ann:{}", ann.id),
                parent_ino,
                NodeKind::VirtualFile {
                    content: Arc::new(md),
                },
                mtime,
            );
            children.push(DirChild {
                name: fname,
                ino,
                file_type,
            });
        }
        Ok(children)
    }
}

fn recording_id(name: &str) -> String {
    crate::cache::sha256_hex(name)[..16].to_owned()
}

fn node_course_id(kind: &NodeKind) -> Option<&str> {
    match kind {
        NodeKind::CourseDir { course_id, .. }
        | NodeKind::RecordingsDir { course_id, .. }
        | NodeKind::SegmentsDir { course_id, .. }
        | NodeKind::PlaybackDir { course_id, .. }
        | NodeKind::ContentsRoot { course_id, .. }
        | NodeKind::ContentFolder { course_id, .. }
        | NodeKind::ContentItemDir { course_id, .. }
        | NodeKind::AssignmentsDir { course_id, .. }
        | NodeKind::AssignmentDir { course_id, .. }
        | NodeKind::AssignmentAttachmentsDir { course_id, .. }
        | NodeKind::AssignmentSubmissionsDir { course_id, .. }
        | NodeKind::AssignmentAttemptDir { course_id, .. }
        | NodeKind::AnnouncementsDir { course_id, .. }
        | NodeKind::LazyGradesFile { course_id, .. } => Some(course_id.as_str()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::blackboard::RemoteFileHead;
    use crate::i18n::Locale;
    use crate::models::{Announcement, AssignmentSubmittedFile, CourseGrade, GradeColumn};
    use crate::repo::IndexedAssignment;
    use chrono::TimeZone as _;
    use futures_util::future::BoxFuture;
    use std::sync::atomic::AtomicUsize;

    struct MockSource {
        enrollments_calls: AtomicUsize,
        playback_calls: AtomicUsize,
        segment_calls: AtomicUsize,
    }

    impl MockSource {
        fn new() -> Self {
            Self {
                enrollments_calls: AtomicUsize::new(0),
                playback_calls: AtomicUsize::new(0),
                segment_calls: AtomicUsize::new(0),
            }
        }
    }

    impl BlackboardSource for MockSource {
        fn enrollments(&self, _ttl: u64) -> BoxFuture<'_, anyhow::Result<Vec<Course>>> {
            self.enrollments_calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {
                Ok(vec![
                    Course {
                        id: "_c1_1".into(),
                        external_id: "c1".into(),
                        name: "操作系统(26-27学年第1学期)".into(),
                        title: "操作系统".into(),
                        description: String::new(),
                        term_id: Some("_t1_1".into()),
                        term_name: Some("26-27学年第一学期".into()),
                        term_dir_name: Some("2026-2027-1".into()),
                        term_sort_key: 20261,
                        role: CourseRole::Student,
                        is_available: true,
                    },
                    Course {
                        id: "_c2_1".into(),
                        external_id: "c2".into(),
                        name: "通用资源".into(),
                        title: "通用资源".into(),
                        description: String::new(),
                        term_id: None,
                        term_name: None,
                        term_dir_name: None,
                        term_sort_key: 0,
                        role: CourseRole::Student,
                        is_available: true,
                    },
                ])
            })
        }

        fn contents<'a>(
            &'a self,
            _course_id: &'a str,
            parent_id: Option<&'a str>,
            _ttl: u64,
        ) -> BoxFuture<'a, anyhow::Result<Vec<CourseContent>>> {
            Box::pin(async move {
                Ok(match parent_id {
                    None => vec![
                        CourseContent {
                            id: "_f1_1".into(),
                            course_id: "_c1_1".into(),
                            parent_id: None,
                            title: "Slides".into(),
                            handler: "resource/x-bb-folder".into(),
                            kind: ContentKind::Folder,
                            description: String::new(),
                            body_html: String::new(),
                            position: 0,
                            due_date: None,
                            possible_points: None,
                            grade_column_id: None,
                            attempt_limit: None,
                            file: None,
                            attachments: vec![],
                            external_url: None,
                            is_available: true,
                            modified: None,
                        },
                        CourseContent {
                            id: "_f2_1".into(),
                            course_id: "_c1_1".into(),
                            parent_id: None,
                            title: "Homework".into(),
                            handler: "resource/x-bb-folder".into(),
                            kind: ContentKind::Folder,
                            description: String::new(),
                            body_html: String::new(),
                            position: 1,
                            due_date: None,
                            possible_points: None,
                            grade_column_id: None,
                            attempt_limit: None,
                            file: None,
                            attachments: vec![],
                            external_url: None,
                            is_available: true,
                            modified: None,
                        },
                    ],
                    Some("_f1_1") => vec![CourseContent {
                        id: "_i1_1".into(),
                        course_id: "_c1_1".into(),
                        parent_id: Some("_f1_1".into()),
                        title: "Lecture 1".into(),
                        handler: "resource/x-bb-document".into(),
                        kind: ContentKind::Document,
                        description: String::new(),
                        body_html: "<p>&nbsp;</p>".into(),
                        position: 0,
                        due_date: None,
                        possible_points: None,
                        grade_column_id: None,
                        attempt_limit: None,
                        file: Some(ContentFile {
                            name: "lec01.pdf".into(),
                            mime_type: Some("application/pdf".into()),
                            url: "https://course.pku.edu.cn/bbcswebdav/lec01.pdf".into(),
                            size: None,
                        }),
                        attachments: vec![],
                        external_url: None,
                        is_available: true,
                        modified: None,
                    }],
                    Some("_f2_1") => vec![CourseContent {
                        id: "_a1_1".into(),
                        course_id: "_c1_1".into(),
                        parent_id: Some("_f2_1".into()),
                        title: "HW1".into(),
                        handler: "resource/x-bb-assignment".into(),
                        kind: ContentKind::Assignment,
                        description: String::new(),
                        body_html: "<p>Submit PDF</p>".into(),
                        position: 0,
                        due_date: Some(
                            chrono::Utc
                                .with_ymd_and_hms(2026, 10, 1, 15, 59, 0)
                                .unwrap(),
                        ),
                        possible_points: Some(10.0),
                        grade_column_id: Some("_col1_1".into()),
                        attempt_limit: Some(0),
                        file: None,
                        attachments: vec![],
                        external_url: None,
                        is_available: true,
                        modified: None,
                    }],
                    _ => vec![],
                })
            })
        }

        fn course_assignments<'a>(
            &'a self,
            _course_id: &'a str,
            _ttl: u64,
        ) -> BoxFuture<'a, anyhow::Result<Vec<IndexedAssignment>>> {
            Box::pin(async {
                Ok(vec![IndexedAssignment {
                    canonical_name: "01-HW1".into(),
                    content: CourseContent {
                        id: "_a1_1".into(),
                        course_id: "_c1_1".into(),
                        parent_id: Some("_f2_1".into()),
                        title: "HW1".into(),
                        handler: "resource/x-bb-assignment".into(),
                        kind: ContentKind::Assignment,
                        description: String::new(),
                        body_html: "<p>Submit PDF</p>".into(),
                        position: 0,
                        due_date: Some(
                            chrono::Utc
                                .with_ymd_and_hms(2026, 10, 1, 15, 59, 0)
                                .unwrap(),
                        ),
                        possible_points: Some(10.0),
                        grade_column_id: Some("_col1_1".into()),
                        attempt_limit: Some(0),
                        file: None,
                        attachments: vec![],
                        external_url: None,
                        is_available: true,
                        modified: None,
                    },
                }])
            })
        }

        fn announcements<'a>(
            &'a self,
            _course_id: &'a str,
            _ttl: u64,
        ) -> BoxFuture<'a, anyhow::Result<Vec<Announcement>>> {
            Box::pin(async {
                Ok(vec![Announcement {
                    id: "_ann1_1".into(),
                    course_id: "_c1_1".into(),
                    title: "Welcome".into(),
                    body_html: "<p>Hello class</p>".into(),
                    created: chrono::Utc.with_ymd_and_hms(2026, 9, 10, 4, 0, 0).unwrap(),
                    modified: None,
                    position: 0,
                }])
            })
        }

        fn course_grade<'a>(
            &'a self,
            course_id: &'a str,
            _ttl: u64,
        ) -> BoxFuture<'a, anyhow::Result<CourseGrade>> {
            let cid = course_id.to_string();
            Box::pin(async move {
                Ok(CourseGrade {
                    course_id: cid,
                    items: vec![GradeItem {
                        column: GradeColumn {
                            id: "_col1_1".into(),
                            name: "HW1".into(),
                            possible: 10.0,
                            due_date: None,
                            is_visible: true,
                            calculation_type: None,
                            content_id: Some("_a1_1".into()),
                            grades_released: true,
                        },
                        score: Some(9.5),
                        text: None,
                        status: Some("Graded".into()),
                        exempt: false,
                    }],
                    total: None,
                    weighted_total: None,
                })
            })
        }

        fn assignment_upload_attachments<'a>(
            &'a self,
            _course_id: &'a str,
            _content_id: &'a str,
            _ttl: u64,
        ) -> BoxFuture<'a, anyhow::Result<Vec<ContentFile>>> {
            Box::pin(async { Ok(vec![]) })
        }

        fn assignment_attempts<'a>(
            &'a self,
            _course_id: &'a str,
            _content_id: &'a str,
            _column_id: &'a str,
            _ttl: u64,
        ) -> BoxFuture<'a, anyhow::Result<Vec<AssignmentAttempt>>> {
            Box::pin(async {
                Ok(vec![AssignmentAttempt {
                    id: "_att1_1".into(),
                    label: "Attempt 1".into(),
                    status: Some("Graded".into()),
                    score: Some(9.5),
                    submitted_at: Some(chrono::Utc.with_ymd_and_hms(2026, 9, 30, 8, 0, 0).unwrap()),
                    submission_size: Some(123456),
                    feedback_html: Some("<p>Good job</p>".into()),
                    files: vec![AssignmentSubmittedFile {
                        id: "_sf1".into(),
                        name: "sol.pdf".into(),
                        url: "https://course.pku.edu.cn/webapps/assignment/download?id=1".into(),
                    }],
                }])
            })
        }

        fn recording_names<'a>(&'a self, _: &'a str) -> BoxFuture<'a, anyhow::Result<Vec<String>>> {
            Box::pin(async { Ok(vec!["第一讲".into(), "第二讲".into()]) })
        }
        fn playback<'a>(
            &'a self,
            _: &'a str,
            _: &'a str,
        ) -> BoxFuture<'a, anyhow::Result<crate::blackboard::recordings::Playlist>> {
            self.playback_calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(crate::blackboard::recordings::mock_playlist())
        }
        fn segment<'a>(
            &'a self,
            file: &'a MediaFile,
        ) -> BoxFuture<'a, anyhow::Result<(PathBuf, u64)>> {
            self.segment_calls.fetch_add(1, Ordering::SeqCst);
            assert!(!file.cache_id().contains("private"));
            Box::pin(async { Ok((PathBuf::from("cached-segment"), 42)) })
        }

        fn resolve_head<'a>(&'a self, _url: &'a str, _ttl: u64) -> BoxFuture<'a, RemoteFileHead> {
            Box::pin(async {
                RemoteFileHead {
                    size: Some(65536),
                    mtime: None,
                }
            })
        }

        fn ensure_blob<'a>(
            &'a self,
            _url: &'a str,
        ) -> BoxFuture<'a, anyhow::Result<(PathBuf, u64)>> {
            Box::pin(async { anyhow::bail!("mock blob") })
        }

        fn invalidate_all(&self) -> anyhow::Result<()> {
            Ok(())
        }

        fn invalidate_course(&self, _course_id: &str) -> anyhow::Result<()> {
            Ok(())
        }

        fn cache_stats(&self) -> CacheStats {
            CacheStats::default()
        }
    }

    #[tokio::test]
    async fn full_vfs_layout_symlinks_and_i18n() {
        let src = Arc::new(MockSource::new());
        let vfs = Arc::new(Vfs::new(
            src.clone(),
            Config::default(),
            I18n::new(Locale::En, false),
        ));

        // Root has Current symlink and Terms dir.
        let root = vfs.list_dir(ROOT_INO).await.unwrap();
        assert_eq!(root.len(), 2);
        assert_eq!(root[0].name, "Current");
        assert_eq!(
            vfs.readlink(root[0].ino).await.as_deref(),
            Some("Terms/2026-2027-1")
        );

        // macOS Finder noise returns None immediately.
        assert!(vfs.lookup(ROOT_INO, ".DS_Store").await.unwrap().is_none());
        assert!(vfs.lookup(ROOT_INO, "._foo").await.unwrap().is_none());

        // Non-flattened item preserves title `01-Lecture 1/` without empty README.md.
        let lec_ino = vfs
            .resolve_path("/Terms/2026-2027-1/操作系统/Contents/01-Slides/01-Lecture 1")
            .await
            .unwrap()
            .unwrap();
        let lec_files = vfs.list_dir(lec_ino).await.unwrap();
        assert_eq!(lec_files.len(), 1);
        assert_eq!(lec_files[0].name, "lec01.pdf");
        assert_eq!(vfs.getattr(lec_files[0].ino).await.unwrap().size, 65536);

        // Assignment inside nested Contents folder is a relative symlink to Assignments/01-HW1.
        let hw_link = vfs
            .resolve_path("/Terms/2026-2027-1/操作系统/Contents/02-Homework/01-HW1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            vfs.readlink(hw_link).await.as_deref(),
            Some("../../Assignments/01-HW1")
        );

        // Canonical Assignments folder has INFO.md, Attachments/, Submissions/ with exact submission_size.
        let sub_ino = vfs
            .resolve_path("/Terms/2026-2027-1/操作系统/Assignments/01-HW1/Submissions/01-2026-09-30_Attempt_1/sol.pdf")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(vfs.getattr(sub_ino).await.unwrap().size, 123456);

        // Grades.md renders score.
        let grades_ino = vfs
            .resolve_path("/Terms/2026-2027-1/操作系统/Grades.md")
            .await
            .unwrap()
            .unwrap();
        let OpenFileBacking::Memory(bytes) = vfs.open_file(grades_ino).await.unwrap() else {
            panic!("expected virtual Grades.md");
        };
        let text = String::from_utf8(bytes.to_vec()).unwrap();
        assert!(text.contains("9.5 / 10"));

        // Chinese locale localizes folders and symlinks cleanly.
        let vfs_zh = Arc::new(Vfs::new(
            src,
            Config::default(),
            I18n::new(Locale::Zh, false),
        ));
        let zh_link = vfs_zh
            .resolve_path("/学期/2026-2027-1/操作系统/课程内容/02-Homework/01-HW1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            vfs_zh.readlink(zh_link).await.as_deref(),
            Some("../../作业/01-HW1")
        );
    }

    #[tokio::test]
    async fn recordings_are_local_lazy_and_seekable() {
        let src = Arc::new(MockSource::new());
        let vfs = Arc::new(Vfs::new(
            src.clone(),
            Config::default(),
            I18n::new(Locale::Zh, false),
        ));
        let root = "/学期/2026-2027-1/操作系统/课堂实录";
        let master = vfs
            .resolve_path(&format!("{root}/第二讲.m3u8"))
            .await
            .unwrap()
            .unwrap();
        let OpenFileBacking::Memory(data) = vfs.open_file(master).await.unwrap() else {
            panic!()
        };
        let link = std::str::from_utf8(&data).unwrap().lines().last().unwrap();
        assert!(link.starts_with(".segments/"));
        assert_eq!(src.playback_calls.load(Ordering::SeqCst), 0);
        let path = format!("{root}/{link}");
        let (a, b) = tokio::join!(vfs.resolve_path(&path), vfs.resolve_path(&path));
        let index = a.unwrap().unwrap();
        assert_eq!(Some(index), b.unwrap());
        assert_eq!(src.playback_calls.load(Ordering::SeqCst), 1);
        let OpenFileBacking::Memory(data) = vfs.open_file(index).await.unwrap() else {
            panic!()
        };
        let text = std::str::from_utf8(&data).unwrap();
        assert!(!text.contains("private"));
        let second = text.lines().filter(|s| s.ends_with(".ts")).nth(1).unwrap();
        let file = vfs
            .lookup(vfs.get_node(index).unwrap().parent, second)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(src.segment_calls.load(Ordering::SeqCst), 0);
        assert!(matches!(
            vfs.open_file(file.ino).await.unwrap(),
            OpenFileBacking::DiskFile {
                size: 42,
                direct_io: true,
                ..
            }
        ));
        assert_eq!(vfs.getattr(file.ino).await.unwrap().size, 42);
        assert_eq!(src.segment_calls.load(Ordering::SeqCst), 1);
        vfs.refresh(Some(root)).unwrap();
        vfs.resolve_path(&path).await.unwrap().unwrap();
        assert_eq!(src.playback_calls.load(Ordering::SeqCst), 2);
        assert_eq!(I18n::new(Locale::Zh, true).paths().recordings, "Recordings");
    }

    #[tokio::test]
    async fn stale_while_revalidate_returns_immediately_and_refreshes_in_background() {
        let src = Arc::new(MockSource::new());
        let cfg = Config {
            current_term_ttl_secs: 0, // immediately stale after first load
            ..Default::default()
        };
        let vfs = Arc::new(Vfs::new(src.clone(), cfg, I18n::new(Locale::En, false)));

        let _ = vfs.list_dir(ROOT_INO).await.unwrap();
        assert_eq!(src.enrollments_calls.load(Ordering::SeqCst), 1);

        // Second call hits SWR: returns cached children immediately and spawns background refresh.
        let children = vfs.list_dir(ROOT_INO).await.unwrap();
        assert_eq!(children.len(), 2);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(src.enrollments_calls.load(Ordering::SeqCst) >= 2);
    }
}
