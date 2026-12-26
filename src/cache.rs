use crate::blackboard::{BlackboardClient, RemoteFileHead};
use crate::config::AppPaths;
use crate::sync::KeyedLocks;
use anyhow::Context as _;
use parking_lot::Mutex;
use rusqlite::{Connection, OptionalExtension as _, params};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CacheStats {
    pub metadata_entries: u64,
    pub head_entries: u64,
    pub blob_count: u64,
    pub blob_bytes: u64,
}

// A seek can interrupt a FUSE open while its segment is still downloading.
// Unpublished partial files are not tracked by the LRU.
struct PartialDownload(PathBuf);

impl Drop for PartialDownload {
    fn drop(&mut self) {
        if !self.0.as_os_str().is_empty() {
            let _ = std::fs::remove_file(&self.0);
        }
    }
}

pub struct CacheStore {
    db: Arc<Mutex<Connection>>,
    blobs_dir: PathBuf,
    max_disk_bytes: u64,
    inflight_kv: KeyedLocks<String>,
    inflight_heads: KeyedLocks<String>,
    inflight_blobs: KeyedLocks<String>,
}

impl CacheStore {
    pub fn open(paths: &AppPaths, max_disk_cache_mb: u64) -> anyhow::Result<Self> {
        paths.ensure_dirs()?;
        let db_path = paths.metadata_db();
        let conn = Connection::open(&db_path)
            .with_context(|| format!("open SQLite cache {}", db_path.display()))?;
        conn.execute_batch(
            "
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;
            CREATE TABLE IF NOT EXISTS kv_cache (
                cache_key TEXT PRIMARY KEY,
                payload TEXT NOT NULL,
                fetched_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS remote_head (
                url TEXT PRIMARY KEY,
                size INTEGER,
                mtime INTEGER,
                fetched_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS blobs (
                url TEXT PRIMARY KEY,
                sha256 TEXT NOT NULL,
                size INTEGER NOT NULL,
                last_accessed INTEGER NOT NULL
            );
            ",
        )
        .context("initialize SQLite schema")?;

        Ok(Self {
            db: Arc::new(Mutex::new(conn)),
            blobs_dir: paths.blobs_dir(),
            max_disk_bytes: max_disk_cache_mb.saturating_mul(1024 * 1024),
            inflight_kv: KeyedLocks::new(),
            inflight_heads: KeyedLocks::new(),
            inflight_blobs: KeyedLocks::new(),
        })
    }

    async fn run_db<T, F>(&self, op: F) -> T
    where
        T: Send + 'static,
        F: FnOnce(&Connection) -> T + Send + 'static,
    {
        let db = self.db.clone();
        tokio::task::spawn_blocking(move || {
            let conn = db.lock();
            op(&conn)
        })
        .await
        .expect("SQLite blocking task panicked")
    }

    pub async fn get_json<T: DeserializeOwned + Send + 'static>(
        &self,
        key: &str,
        ttl_secs: u64,
    ) -> Option<T> {
        let key = key.to_string();
        let now = now_unix();
        let payload = self
            .run_db(move |db| {
                let row: Option<(String, i64)> = db
                    .query_row(
                        "SELECT payload, fetched_at FROM kv_cache WHERE cache_key = ?1",
                        params![key],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .optional()
                    .ok()
                    .flatten();
                let (payload, fetched_at) = row?;
                if now.saturating_sub(fetched_at) > ttl_secs as i64 {
                    return None;
                }
                Some(payload)
            })
            .await?;
        serde_json::from_str(&payload).ok()
    }

    pub async fn get_json_stale<T: DeserializeOwned + Send + 'static>(
        &self,
        key: &str,
    ) -> Option<T> {
        let key = key.to_string();
        let payload = self
            .run_db(move |db| {
                db.query_row(
                    "SELECT payload FROM kv_cache WHERE cache_key = ?1",
                    params![key],
                    |r| r.get::<_, String>(0),
                )
                .optional()
                .ok()
                .flatten()
            })
            .await?;
        serde_json::from_str(&payload).ok()
    }

    pub async fn put_json<T: Serialize>(&self, key: &str, value: &T) {
        let Ok(payload) = serde_json::to_string(value) else {
            return;
        };
        let key = key.to_string();
        let now = now_unix();
        self.run_db(move |db| {
            let _ = db.execute(
                "INSERT INTO kv_cache (cache_key, payload, fetched_at) VALUES (?1, ?2, ?3)
                 ON CONFLICT(cache_key) DO UPDATE SET payload = excluded.payload, fetched_at = excluded.fetched_at",
                params![key, payload, now],
            );
        })
        .await;
    }

    /// Single-flight cached fetch with automatic stale fallback on network errors.
    pub async fn fetch_cached<T, F, Fut>(
        &self,
        key: &str,
        ttl_secs: u64,
        fetcher: F,
    ) -> anyhow::Result<T>
    where
        T: Serialize + DeserializeOwned + Send + 'static,
        F: FnOnce() -> Fut,
        Fut: Future<Output = anyhow::Result<T>>,
    {
        if let Some(hit) = self.get_json::<T>(key, ttl_secs).await {
            return Ok(hit);
        }

        let lock = self.inflight_kv.get(key.to_string());
        let _guard = lock.lock().await;

        if let Some(hit) = self.get_json::<T>(key, ttl_secs).await {
            return Ok(hit);
        }

        match fetcher().await {
            Ok(fresh) => {
                self.put_json(key, &fresh).await;
                Ok(fresh)
            }
            Err(e) => {
                if let Some(stale) = self.get_json_stale::<T>(key).await {
                    log::warn!("fetch failed for {key} ({e}); serving stale SQLite cache");
                    Ok(stale)
                } else {
                    Err(e)
                }
            }
        }
    }

    pub fn invalidate_all_metadata_sync(&self) -> anyhow::Result<()> {
        let db = self.db.lock();
        db.execute("DELETE FROM kv_cache", [])?;
        db.execute("DELETE FROM remote_head", [])?;
        Ok(())
    }

    pub fn invalidate_course_metadata_sync(&self, course_id: &str) -> anyhow::Result<()> {
        let db = self.db.lock();
        let pattern = format!("%:{course_id}%");
        db.execute(
            "DELETE FROM kv_cache WHERE cache_key LIKE ?1",
            params![pattern],
        )?;
        Ok(())
    }

    async fn get_head(&self, url: &str, ttl_secs: u64) -> Option<RemoteFileHead> {
        let url = url.to_string();
        let now = now_unix();
        self.run_db(move |db| {
            let row: Option<(Option<i64>, Option<i64>, i64)> = db
                .query_row(
                    "SELECT size, mtime, fetched_at FROM remote_head WHERE url = ?1",
                    params![url],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()
                .ok()
                .flatten();
            let (size, mtime, fetched_at) = row?;
            if now.saturating_sub(fetched_at) > ttl_secs as i64 {
                return None;
            }
            Some(RemoteFileHead {
                size: size.map(|v| v as u64),
                mtime,
            })
        })
        .await
    }

    async fn put_head(&self, url: &str, head: RemoteFileHead) {
        let url = url.to_string();
        let now = now_unix();
        self.run_db(move |db| {
            let _ = db.execute(
                "INSERT INTO remote_head (url, size, mtime, fetched_at) VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(url) DO UPDATE SET
                   size = COALESCE(excluded.size, remote_head.size),
                   mtime = COALESCE(excluded.mtime, remote_head.mtime),
                   fetched_at = excluded.fetched_at",
                params![url, head.size.map(|v| v as i64), head.mtime, now],
            );
        })
        .await;
    }

    /// Resolve file size/mtime with single-flight deduplication and async SQLite caching.
    pub async fn resolve_head(
        &self,
        bb: &BlackboardClient,
        url: &str,
        ttl_secs: u64,
    ) -> RemoteFileHead {
        if let Some(hit) = self.get_head(url, ttl_secs).await {
            return hit;
        }
        if let Some((_, size)) = self.lookup_blob(url).await {
            return RemoteFileHead {
                size: Some(size),
                mtime: None,
            };
        }

        let lock = self.inflight_heads.get(url.to_string());
        let _guard = lock.lock().await;

        if let Some(hit) = self.get_head(url, ttl_secs).await {
            return hit;
        }

        match bb.probe_remote_file(url).await {
            Ok(head) => {
                self.put_head(url, head).await;
                head
            }
            Err(e) => {
                log::debug!("HEAD probe failed for {url}: {e}");
                RemoteFileHead {
                    size: None,
                    mtime: None,
                }
            }
        }
    }

    async fn lookup_blob(&self, url: &str) -> Option<(PathBuf, u64)> {
        let url = url.to_string();
        let blobs_dir = self.blobs_dir.clone();
        let now = now_unix();
        self.run_db(move |db| {
            let row: Option<(String, i64)> = db
                .query_row(
                    "SELECT sha256, size FROM blobs WHERE url = ?1",
                    params![url],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()
                .ok()
                .flatten();
            let (sha, size) = row?;
            let path = blobs_dir.join(&sha);
            if path.exists() {
                let _ = db.execute(
                    "UPDATE blobs SET last_accessed = ?1 WHERE url = ?2",
                    params![now, url],
                );
                Some((path, size as u64))
            } else {
                let _ = db.execute("DELETE FROM blobs WHERE url = ?1", params![url]);
                None
            }
        })
        .await
    }

    /// Ensure remote file is cached on local disk (single-flight deduplicated) and return path + exact byte size.
    pub async fn ensure_blob(
        &self,
        bb: &BlackboardClient,
        url: &str,
    ) -> anyhow::Result<(PathBuf, u64)> {
        self.cached_download(
            url,
            |path| async move { bb.download_to_path(url, &path).await },
        )
        .await
    }

    pub async fn cached_download<F, Fut>(
        &self,
        url: &str,
        download: F,
    ) -> anyhow::Result<(PathBuf, u64)>
    where
        F: FnOnce(PathBuf) -> Fut,
        Fut: Future<Output = anyhow::Result<u64>>,
    {
        if let Some(hit) = self.lookup_blob(url).await {
            return Ok(hit);
        }

        let lock = self.inflight_blobs.get(url.to_string());
        let _guard = lock.lock().await;

        if let Some(hit) = self.lookup_blob(url).await {
            return Ok(hit);
        }

        let sha = sha256_hex(url);
        let final_path = self.blobs_dir.join(&sha);
        let mut partial = PartialDownload(
            self.blobs_dir
                .join(format!("{sha}.{}.tmp", std::process::id())),
        );
        let size = download(partial.0.clone()).await?;
        tokio::fs::rename(&partial.0, &final_path).await?;
        partial.0.clear();

        let now = now_unix();
        let url_owned = url.to_string();
        let sha_owned = sha.clone();
        let max_bytes = self.max_disk_bytes;
        let blobs_dir = self.blobs_dir.clone();

        let to_evict: Vec<PathBuf> = self
            .run_db(move |db| {
                let _ = db.execute(
                    "INSERT INTO blobs (url, sha256, size, last_accessed) VALUES (?1, ?2, ?3, ?4)
                     ON CONFLICT(url) DO UPDATE SET sha256 = excluded.sha256, size = excluded.size, last_accessed = excluded.last_accessed",
                    params![url_owned, sha_owned, size as i64, now],
                );
                let _ = db.execute(
                    "INSERT INTO remote_head (url, size, mtime, fetched_at) VALUES (?1, ?2, NULL, ?3)
                     ON CONFLICT(url) DO UPDATE SET size = excluded.size, fetched_at = excluded.fetched_at",
                    params![url_owned, size as i64, now],
                );

                if max_bytes == 0 {
                    return Vec::new();
                }
                let total: i64 = db
                    .query_row("SELECT COALESCE(SUM(size), 0) FROM blobs", [], |r| r.get(0))
                    .unwrap_or(0);
                if (total as u64) <= max_bytes {
                    return Vec::new();
                }

                let rows: Vec<(String, String, i64)> = db
                    .prepare("SELECT url, sha256, size FROM blobs WHERE url != ?1 ORDER BY last_accessed ASC")
                    .ok()
                    .map(|mut stmt| {
                        stmt.query_map(params![url_owned], |r| {
                            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                        })
                        .ok()
                        .into_iter()
                        .flatten()
                        .filter_map(Result::ok)
                        .collect()
                    })
                    .unwrap_or_default();

                let mut remaining = total as u64;
                let mut paths = Vec::new();
                for (ev_url, ev_sha, ev_size) in rows {
                    if remaining <= max_bytes {
                        break;
                    }
                    let _ = db.execute("DELETE FROM blobs WHERE url = ?1", params![ev_url]);
                    paths.push(blobs_dir.join(&ev_sha));
                    remaining = remaining.saturating_sub(ev_size as u64);
                }
                paths
            })
            .await;

        for path in to_evict {
            let _ = tokio::fs::remove_file(path).await;
        }

        Ok((final_path, size))
    }

    pub fn stats_sync(&self) -> CacheStats {
        let db = self.db.lock();
        let metadata_entries: i64 = db
            .query_row("SELECT COUNT(*) FROM kv_cache", [], |r| r.get(0))
            .unwrap_or(0);
        let head_entries: i64 = db
            .query_row("SELECT COUNT(*) FROM remote_head", [], |r| r.get(0))
            .unwrap_or(0);
        let blob_count: i64 = db
            .query_row("SELECT COUNT(*) FROM blobs", [], |r| r.get(0))
            .unwrap_or(0);
        let blob_bytes: i64 = db
            .query_row("SELECT COALESCE(SUM(size), 0) FROM blobs", [], |r| r.get(0))
            .unwrap_or(0);
        CacheStats {
            metadata_entries: metadata_entries as u64,
            head_entries: head_entries as u64,
            blob_count: blob_count as u64,
            blob_bytes: blob_bytes as u64,
        }
    }

    pub fn clear_all(&self) -> anyhow::Result<()> {
        let db = self.db.lock();
        db.execute("DELETE FROM kv_cache", [])?;
        db.execute("DELETE FROM remote_head", [])?;
        db.execute("DELETE FROM blobs", [])?;
        drop(db);

        if self.blobs_dir.exists() {
            for entry in std::fs::read_dir(&self.blobs_dir)? {
                let entry = entry?;
                let _ = std::fs::remove_file(entry.path());
            }
        }
        Ok(())
    }
}

pub(crate) fn sha256_hex(input: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(input.as_bytes());
    let digest = hasher.finalize();
    let mut s = String::with_capacity(64);
    for b in digest {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn segments_share_downloads_and_clean_up_interrupted_writes() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let dir = std::env::temp_dir().join(format!("3bfuse-hls-test-{}", rand::random::<u64>()));
        let paths = AppPaths {
            config_dir: dir.join("cfg"),
            cache_dir: dir.join("cache"),
        };
        let store = CacheStore::open(&paths, 1).unwrap();
        let calls = AtomicUsize::new(0);
        let get = || {
            store.cached_download("hls:1", |path| async {
                calls.fetch_add(1, Ordering::SeqCst);
                tokio::fs::write(path, b"segment").await?;
                Ok(7)
            })
        };
        let (first, second) = tokio::join!(get(), get());
        assert_eq!(first.unwrap(), second.unwrap());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let ready = tokio::sync::Notify::new();
        let cancelled = store.cached_download("hls:2", |path| async {
            tokio::fs::write(path, b"partial").await?;
            ready.notify_one();
            std::future::pending().await
        });
        tokio::select! {
            _=ready.notified()=>{},
            _=cancelled=>panic!("expected pending download"),
        }
        assert_eq!(std::fs::read_dir(paths.blobs_dir()).unwrap().count(), 1);
        assert_eq!(store.stats_sync().blob_bytes, 7);
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn kv_head_and_fetch_cached_roundtrip() {
        let dir = std::env::temp_dir().join(format!("3bfuse-cache-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let paths = AppPaths {
            config_dir: dir.join("cfg"),
            cache_dir: dir.join("cache"),
        };
        let store = CacheStore::open(&paths, 10).unwrap();

        let fetched: Vec<String> = store
            .fetch_cached("k1", 60, || async {
                Ok(vec!["a".to_string(), "b".to_string()])
            })
            .await
            .unwrap();
        assert_eq!(fetched, vec!["a", "b"]);

        // Second call serves from cache without invoking fetcher.
        let cached: Vec<String> = store
            .fetch_cached("k1", 60, || async { anyhow::bail!("should not run") })
            .await
            .unwrap();
        assert_eq!(cached, vec!["a", "b"]);

        // Expired TTL with failing network falls back to stale entry.
        let stale: Vec<String> = store
            .fetch_cached("k1", 0, || async { anyhow::bail!("offline") })
            .await
            .unwrap();
        assert_eq!(stale, vec!["a", "b"]);

        store
            .put_head(
                "https://example.com/a.pdf",
                RemoteFileHead {
                    size: Some(4096),
                    mtime: Some(1_700_000_000),
                },
            )
            .await;
        let head = store
            .get_head("https://example.com/a.pdf", 60)
            .await
            .unwrap();
        assert_eq!(head.size, Some(4096));
        assert_eq!(head.mtime, Some(1_700_000_000));

        store.invalidate_all_metadata_sync().unwrap();
        assert!(store.get_json::<Vec<String>>("k1", 60).await.is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
