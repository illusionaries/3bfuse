use crate::blackboard::recordings::{MediaFile, Playlist};
use crate::blackboard::{BlackboardClient, RemoteFileHead};
use crate::cache::{CacheStats, CacheStore};
use crate::models::{
    Announcement, AssignmentAttempt, ContentFile, ContentKind, Course, CourseContent, CourseGrade,
    deduplicate_name, format_ordered_name,
};
use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexedAssignment {
    pub canonical_name: String,
    pub content: CourseContent,
}

/// Abstract data source for the virtual filesystem.
/// Implemented by [`LiveBlackboardRepo`] in production and mockable in unit tests.
pub trait BlackboardSource: Send + Sync + 'static {
    fn enrollments(&self, ttl_secs: u64) -> BoxFuture<'_, anyhow::Result<Vec<Course>>>;

    fn contents<'a>(
        &'a self,
        course_id: &'a str,
        parent_id: Option<&'a str>,
        ttl_secs: u64,
    ) -> BoxFuture<'a, anyhow::Result<Vec<CourseContent>>>;

    fn course_assignments<'a>(
        &'a self,
        course_id: &'a str,
        ttl_secs: u64,
    ) -> BoxFuture<'a, anyhow::Result<Vec<IndexedAssignment>>>;

    fn announcements<'a>(
        &'a self,
        course_id: &'a str,
        ttl_secs: u64,
    ) -> BoxFuture<'a, anyhow::Result<Vec<Announcement>>>;

    fn course_grade<'a>(
        &'a self,
        course_id: &'a str,
        ttl_secs: u64,
    ) -> BoxFuture<'a, anyhow::Result<CourseGrade>>;

    fn assignment_upload_attachments<'a>(
        &'a self,
        course_id: &'a str,
        content_id: &'a str,
        ttl_secs: u64,
    ) -> BoxFuture<'a, anyhow::Result<Vec<ContentFile>>>;

    fn assignment_attempts<'a>(
        &'a self,
        course_id: &'a str,
        content_id: &'a str,
        column_id: &'a str,
        ttl_secs: u64,
    ) -> BoxFuture<'a, anyhow::Result<Vec<AssignmentAttempt>>>;

    fn recording_names<'a>(&'a self, course: &'a str)
    -> BoxFuture<'a, anyhow::Result<Vec<String>>>;

    fn playback<'a>(
        &'a self,
        course: &'a str,
        name: &'a str,
    ) -> BoxFuture<'a, anyhow::Result<Playlist>>;

    fn segment<'a>(&'a self, file: &'a MediaFile) -> BoxFuture<'a, anyhow::Result<(PathBuf, u64)>>;

    fn resolve_head<'a>(&'a self, url: &'a str, ttl_secs: u64) -> BoxFuture<'a, RemoteFileHead>;

    fn ensure_blob<'a>(&'a self, url: &'a str) -> BoxFuture<'a, anyhow::Result<(PathBuf, u64)>>;

    fn invalidate_all(&self) -> anyhow::Result<()>;

    fn invalidate_course(&self, course_id: &str) -> anyhow::Result<()>;

    fn cache_stats(&self) -> CacheStats;
}

pub struct LiveBlackboardRepo {
    bb: Arc<BlackboardClient>,
    cache: Arc<CacheStore>,
}

impl LiveBlackboardRepo {
    pub fn new(bb: Arc<BlackboardClient>, cache: Arc<CacheStore>) -> Self {
        Self { bb, cache }
    }
}

impl BlackboardSource for LiveBlackboardRepo {
    fn enrollments(&self, ttl_secs: u64) -> BoxFuture<'_, anyhow::Result<Vec<Course>>> {
        Box::pin(async move {
            self.cache
                .fetch_cached("enrollments", ttl_secs, || self.bb.enrollments())
                .await
        })
    }

    fn contents<'a>(
        &'a self,
        course_id: &'a str,
        parent_id: Option<&'a str>,
        ttl_secs: u64,
    ) -> BoxFuture<'a, anyhow::Result<Vec<CourseContent>>> {
        Box::pin(async move {
            let key = format!("contents:{course_id}:{}", parent_id.unwrap_or("root"));
            self.cache
                .fetch_cached(&key, ttl_secs, || self.bb.contents(course_id, parent_id))
                .await
        })
    }

    fn course_assignments<'a>(
        &'a self,
        course_id: &'a str,
        ttl_secs: u64,
    ) -> BoxFuture<'a, anyhow::Result<Vec<IndexedAssignment>>> {
        Box::pin(async move {
            let key = format!("assignments:{course_id}");
            self.cache
                .fetch_cached(&key, ttl_secs, || async {
                    let mut assignments = Vec::new();
                    let mut visited_folders = HashSet::new();
                    let mut queue: VecDeque<Option<String>> = VecDeque::new();
                    queue.push_back(None);

                    while let Some(folder_id) = queue.pop_front() {
                        let items = match self
                            .contents(course_id, folder_id.as_deref(), ttl_secs)
                            .await
                        {
                            Ok(v) => v,
                            Err(e) => {
                                log::debug!(
                                    "assignment crawl skipped folder {:?} in {course_id}: {e}",
                                    folder_id
                                );
                                continue;
                            }
                        };
                        for item in items {
                            if item.kind == ContentKind::Assignment {
                                assignments.push(item);
                            } else if item.kind.is_container()
                                && visited_folders.insert(item.id.clone())
                            {
                                queue.push_back(Some(item.id));
                            }
                        }
                    }

                    assignments.sort_by(|a, b| match (a.due_date, b.due_date) {
                        (Some(la), Some(lb)) if la != lb => la.cmp(&lb),
                        (Some(_), None) => std::cmp::Ordering::Less,
                        (None, Some(_)) => std::cmp::Ordering::Greater,
                        _ => a
                            .position
                            .cmp(&b.position)
                            .then_with(|| a.title.cmp(&b.title)),
                    });

                    let total = assignments.len();
                    let mut used = HashMap::new();
                    let indexed = assignments
                        .into_iter()
                        .enumerate()
                        .map(|(idx, content)| {
                            let ordered = format_ordered_name(idx + 1, total, &content.title);
                            let canonical_name = deduplicate_name(ordered, false, &mut used);
                            IndexedAssignment {
                                canonical_name,
                                content,
                            }
                        })
                        .collect();
                    Ok(indexed)
                })
                .await
        })
    }

    fn announcements<'a>(
        &'a self,
        course_id: &'a str,
        ttl_secs: u64,
    ) -> BoxFuture<'a, anyhow::Result<Vec<Announcement>>> {
        Box::pin(async move {
            let key = format!("announcements:{course_id}");
            self.cache
                .fetch_cached(&key, ttl_secs, || self.bb.announcements(course_id))
                .await
        })
    }

    fn course_grade<'a>(
        &'a self,
        course_id: &'a str,
        ttl_secs: u64,
    ) -> BoxFuture<'a, anyhow::Result<CourseGrade>> {
        Box::pin(async move {
            let key = format!("grades:{course_id}");
            self.cache
                .fetch_cached(&key, ttl_secs, || self.bb.course_grade(course_id))
                .await
        })
    }

    fn assignment_upload_attachments<'a>(
        &'a self,
        course_id: &'a str,
        content_id: &'a str,
        ttl_secs: u64,
    ) -> BoxFuture<'a, anyhow::Result<Vec<ContentFile>>> {
        Box::pin(async move {
            let key = format!("upload_atts:{course_id}:{content_id}");
            self.cache
                .fetch_cached(&key, ttl_secs, || {
                    self.bb.assignment_upload_attachments(course_id, content_id)
                })
                .await
        })
    }

    fn assignment_attempts<'a>(
        &'a self,
        course_id: &'a str,
        content_id: &'a str,
        column_id: &'a str,
        ttl_secs: u64,
    ) -> BoxFuture<'a, anyhow::Result<Vec<AssignmentAttempt>>> {
        Box::pin(async move {
            let key = format!("attempts:{course_id}:{content_id}:{column_id}");
            self.cache
                .fetch_cached(&key, ttl_secs, || {
                    self.bb
                        .assignment_attempts(course_id, content_id, column_id)
                })
                .await
        })
    }

    fn recording_names<'a>(
        &'a self,
        course: &'a str,
    ) -> BoxFuture<'a, anyhow::Result<Vec<String>>> {
        Box::pin(self.bb.recording_names(course))
    }

    fn playback<'a>(
        &'a self,
        course: &'a str,
        name: &'a str,
    ) -> BoxFuture<'a, anyhow::Result<Playlist>> {
        Box::pin(self.bb.playback(course, name))
    }

    fn segment<'a>(&'a self, file: &'a MediaFile) -> BoxFuture<'a, anyhow::Result<(PathBuf, u64)>> {
        Box::pin(async move {
            self.cache
                .cached_download(&file.cache_id(), |path| async move {
                    self.bb.download_segment(file, &path).await
                })
                .await
        })
    }

    fn resolve_head<'a>(&'a self, url: &'a str, ttl_secs: u64) -> BoxFuture<'a, RemoteFileHead> {
        Box::pin(self.cache.resolve_head(&self.bb, url, ttl_secs))
    }

    fn ensure_blob<'a>(&'a self, url: &'a str) -> BoxFuture<'a, anyhow::Result<(PathBuf, u64)>> {
        Box::pin(self.cache.ensure_blob(&self.bb, url))
    }

    fn invalidate_all(&self) -> anyhow::Result<()> {
        self.cache.invalidate_all_metadata_sync()
    }

    fn invalidate_course(&self, course_id: &str) -> anyhow::Result<()> {
        self.cache.invalidate_course_metadata_sync(course_id)
    }

    fn cache_stats(&self) -> CacheStats {
        self.cache.stats_sync()
    }
}
