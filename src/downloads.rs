//! Offline downloads: saves streams to disk so episodes can be watched without a connection.
//!
//! Files go to `~/Videos/Stremio` (or the XDG videos dir) and the list of downloads is kept in
//! `downloads.json` inside the app data dir. Interrupted downloads are resumed with HTTP range
//! requests when the source supports it.

use std::{
    collections::HashMap,
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, anyhow};
use futures_util::StreamExt;
use reqwest::{StatusCode, header};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::{io::AsyncWriteExt, sync::Semaphore, task::AbortHandle};
use tracing::{error, warn};

const INDEX_FILE: &str = "downloads.json";
const PARTIAL_EXTENSION: &str = "part";
const MAX_CONCURRENT_DOWNLOADS: usize = 2;
const PROGRESS_INTERVAL: Duration = Duration::from_millis(500);
const VIDEO_EXTENSIONS: &[&str] = &[
    "mkv", "mp4", "m4v", "avi", "webm", "mov", "ts", "wmv", "flv",
];

#[derive(Deserialize, Debug, Clone)]
#[serde(rename_all = "camelCase")]
pub struct DownloadRequest {
    pub id: String,
    pub url: String,
    pub title: String,
    /// Anything the UI wants back with the download (meta id, poster, player link...).
    #[serde(default)]
    pub meta: Value,
}

#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum DownloadState {
    Queued,
    Downloading,
    Paused,
    Completed,
    Failed,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(rename_all = "camelCase")]
pub struct Download {
    pub id: String,
    pub url: String,
    pub title: String,
    pub meta: Value,
    pub path: PathBuf,
    pub state: DownloadState,
    pub total_bytes: Option<u64>,
    pub downloaded_bytes: u64,
    pub error: Option<String>,
    pub created_at: i64,
}

impl Download {
    fn partial_path(&self) -> PathBuf {
        partial_path(&self.path)
    }
}

fn partial_path(path: &Path) -> PathBuf {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(".");
    name.push(PARTIAL_EXTENSION);
    path.with_file_name(name)
}

/// Keeps file names valid and readable on every filesystem.
fn sanitize_file_name(name: &str) -> String {
    let cleaned: String = name
        .chars()
        .map(|c| match c {
            '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|' => '_',
            c if c.is_control() => '_',
            c => c,
        })
        .collect();
    let trimmed = cleaned.trim().trim_matches('.').trim();
    let truncated: String = trimmed.chars().take(150).collect();

    if truncated.is_empty() {
        "video".to_owned()
    } else {
        truncated
    }
}

fn extension_from_url(url: &str) -> Option<String> {
    let path = url::Url::parse(url).ok()?.path().to_owned();
    let extension = Path::new(&path).extension()?.to_str()?.to_lowercase();
    VIDEO_EXTENSIONS
        .contains(&extension.as_str())
        .then_some(extension)
}

struct Inner {
    items: Mutex<Vec<Download>>,
    tasks: Mutex<HashMap<String, AbortHandle>>,
    index_path: PathBuf,
    out_dir: PathBuf,
    client: reqwest::Client,
    semaphore: Arc<Semaphore>,
    sender: flume::Sender<Vec<Download>>,
}

#[derive(Clone)]
pub struct Downloads {
    inner: Arc<Inner>,
}

impl Downloads {
    /// `sender` receives the full list of downloads every time something changes.
    pub fn new(data_dir: &Path, out_dir: PathBuf, sender: flume::Sender<Vec<Download>>) -> Self {
        let index_path = data_dir.join(INDEX_FILE);
        let mut items: Vec<Download> = fs::read(&index_path)
            .ok()
            .and_then(|data| serde_json::from_slice(&data).ok())
            .unwrap_or_default();

        // Anything that was running when the app closed waits for the user to resume it.
        for item in items.iter_mut() {
            if matches!(
                item.state,
                DownloadState::Queued | DownloadState::Downloading
            ) {
                item.state = DownloadState::Paused;
            }
            if item.state == DownloadState::Completed && !item.path.exists() {
                item.state = DownloadState::Failed;
                item.error = Some("File was deleted".to_owned());
            }
        }

        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(30))
            .build()
            .expect("Failed to create HTTP client");

        Self {
            inner: Arc::new(Inner {
                items: Mutex::new(items),
                tasks: Mutex::new(HashMap::new()),
                index_path,
                out_dir,
                client,
                semaphore: Arc::new(Semaphore::new(MAX_CONCURRENT_DOWNLOADS)),
                sender,
            }),
        }
    }

    pub fn default_out_dir() -> PathBuf {
        dirs::video_dir()
            .or_else(|| dirs::home_dir().map(|home| home.join("Videos")))
            .unwrap_or_else(std::env::temp_dir)
            .join("Stremio")
    }

    pub fn list(&self) -> Vec<Download> {
        self.inner.items.lock().unwrap().clone()
    }

    /// Adds a download, or resumes it if it already exists and is not finished.
    pub fn start(&self, request: DownloadRequest) {
        let exists = self.update(&request.id, |item| {
            if item.state != DownloadState::Completed {
                item.url = request.url.clone();
                item.state = DownloadState::Queued;
                item.error = None;
            }
        });

        if !exists {
            let path = self.unique_path(&request);
            self.inner.items.lock().unwrap().push(Download {
                id: request.id.clone(),
                url: request.url,
                title: request.title,
                meta: request.meta,
                path,
                state: DownloadState::Queued,
                total_bytes: None,
                downloaded_bytes: 0,
                error: None,
                created_at: chrono::Utc::now().timestamp_millis(),
            });
        }

        self.changed(true);
        self.spawn(&request.id);
    }

    pub fn resume(&self, id: &str) {
        let resumable = self.update(id, |item| {
            if matches!(item.state, DownloadState::Paused | DownloadState::Failed) {
                item.state = DownloadState::Queued;
                item.error = None;
            }
        });

        if resumable {
            self.changed(true);
            self.spawn(id);
        }
    }

    pub fn pause(&self, id: &str) {
        self.abort(id);
        self.update(id, |item| {
            if item.state != DownloadState::Completed {
                item.state = DownloadState::Paused;
            }
        });
        self.changed(true);
    }

    /// Stops the download and deletes its file from disk.
    pub fn remove(&self, id: &str) {
        self.abort(id);

        let removed = {
            let mut items = self.inner.items.lock().unwrap();
            let index = items.iter().position(|item| item.id == id);
            index.map(|index| items.remove(index))
        };

        if let Some(item) = removed {
            let _ = fs::remove_file(item.partial_path());
            let _ = fs::remove_file(&item.path);
        }

        self.changed(true);
    }

    fn abort(&self, id: &str) {
        if let Some(handle) = self.inner.tasks.lock().unwrap().remove(id) {
            handle.abort();
        }
    }

    fn spawn(&self, id: &str) {
        self.abort(id);

        let downloads = self.clone();
        let task_id = id.to_owned();
        let handle = tokio::spawn(async move {
            let permit = downloads.inner.semaphore.clone().acquire_owned().await;
            let result = downloads.run(&task_id).await;
            drop(permit);

            if let Err(e) = result {
                error!("Download {task_id} failed: {e:#}");
                downloads.update(&task_id, |item| {
                    item.state = DownloadState::Failed;
                    item.error = Some(format!("{e:#}"));
                });
                downloads.changed(true);
            }

            downloads.inner.tasks.lock().unwrap().remove(&task_id);
        });

        self.inner
            .tasks
            .lock()
            .unwrap()
            .insert(id.to_owned(), handle.abort_handle());
    }

    async fn run(&self, id: &str) -> Result<()> {
        let item = self
            .find(id)
            .ok_or_else(|| anyhow!("Download no longer exists"))?;
        let partial = item.partial_path();

        tokio::fs::create_dir_all(&self.inner.out_dir)
            .await
            .context("Failed to create downloads folder")?;

        let existing = tokio::fs::metadata(&partial)
            .await
            .map(|metadata| metadata.len())
            .unwrap_or(0);

        let mut request = self.inner.client.get(&item.url);
        if existing > 0 {
            request = request.header(header::RANGE, format!("bytes={existing}-"));
        }

        let response = request.send().await.context("Failed to connect")?;
        let status = response.status();
        if !status.is_success() {
            return Err(anyhow!("Server responded with {status}"));
        }

        // A plain 200 means the server ignored the range, so start over.
        let resumed = existing > 0 && status == StatusCode::PARTIAL_CONTENT;
        let offset = if resumed { existing } else { 0 };
        let total = response.content_length().map(|length| length + offset);

        let mut file = tokio::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .append(resumed)
            .truncate(!resumed)
            .open(&partial)
            .await
            .context("Failed to open file")?;

        self.update(id, |item| {
            item.state = DownloadState::Downloading;
            item.total_bytes = total;
            item.downloaded_bytes = offset;
        });
        self.changed(true);

        let mut downloaded = offset;
        let mut last_progress = Instant::now();
        let mut stream = response.bytes_stream();

        while let Some(chunk) = stream.next().await {
            let chunk = chunk.context("Connection lost")?;
            file.write_all(&chunk)
                .await
                .context("Failed to write to disk")?;
            downloaded += chunk.len() as u64;

            if last_progress.elapsed() >= PROGRESS_INTERVAL {
                last_progress = Instant::now();
                self.update(id, |item| item.downloaded_bytes = downloaded);
                self.changed(false);
            }
        }

        file.flush().await.context("Failed to write to disk")?;
        drop(file);

        if let Some(total) = total
            && downloaded < total
        {
            return Err(anyhow!("Download ended early"));
        }

        tokio::fs::rename(&partial, &item.path)
            .await
            .context("Failed to finish file")?;

        self.update(id, |item| {
            item.state = DownloadState::Completed;
            item.downloaded_bytes = downloaded;
            item.total_bytes = Some(downloaded);
        });
        self.changed(true);

        Ok(())
    }

    fn find(&self, id: &str) -> Option<Download> {
        let items = self.inner.items.lock().unwrap();
        items.iter().find(|item| item.id == id).cloned()
    }

    /// Returns whether a download with that id exists.
    fn update<F: FnOnce(&mut Download)>(&self, id: &str, f: F) -> bool {
        let mut items = self.inner.items.lock().unwrap();
        match items.iter_mut().find(|item| item.id == id) {
            Some(item) => {
                f(item);
                true
            }
            None => false,
        }
    }

    fn unique_path(&self, request: &DownloadRequest) -> PathBuf {
        let extension = extension_from_url(&request.url).unwrap_or_else(|| "mkv".to_owned());
        let base = sanitize_file_name(&request.title);
        let items = self.inner.items.lock().unwrap();

        (0..)
            .map(|n| match n {
                0 => self.inner.out_dir.join(format!("{base}.{extension}")),
                n => self.inner.out_dir.join(format!("{base} ({n}).{extension}")),
            })
            .find(|path| {
                !path.exists()
                    && !partial_path(path).exists()
                    && !items.iter().any(|item| &item.path == path)
            })
            .expect("Ran out of file names")
    }

    /// Tells the UI about the change, and saves the list when `persist` is set.
    /// Progress ticks skip saving, the last byte count is saved with the next state change.
    fn changed(&self, persist: bool) {
        let items = self.list();

        if persist {
            match serde_json::to_vec_pretty(&items) {
                Ok(data) => {
                    if let Err(e) = fs::write(&self.inner.index_path, data) {
                        warn!("Failed to save downloads: {e}");
                    }
                }
                Err(e) => warn!("Failed to serialize downloads: {e}"),
            }
        }

        let _ = self.inner.sender.send(items);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitizes_file_names() {
        assert_eq!(
            sanitize_file_name("Show: Part 1/2 (S01E01)"),
            "Show_ Part 1_2 (S01E01)"
        );
        assert_eq!(sanitize_file_name("  ..  "), "video");
    }

    #[test]
    fn reads_extension_from_url() {
        assert_eq!(
            extension_from_url("http://127.0.0.1:11470/abc/0/Show.S01E01.MKV?x=1"),
            Some("mkv".to_owned())
        );
        assert_eq!(extension_from_url("http://example.com/stream"), None);
        assert_eq!(extension_from_url("http://example.com/file.srt"), None);
    }

    #[test]
    fn partial_path_keeps_extension() {
        assert_eq!(
            partial_path(Path::new("/tmp/a.mkv")),
            PathBuf::from("/tmp/a.mkv.part")
        );
    }

    // A local server that can drop the connection halfway, to test resuming.
    mod e2e {
        use super::super::*;
        use std::sync::atomic::{AtomicBool, Ordering};
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpListener,
        };

        const SIZE: usize = 3_000_000;

        fn body() -> Vec<u8> {
            (0..SIZE).map(|i| (i % 251) as u8).collect()
        }

        /// Serves `body()` with range support. While `cut` is set, it drops the connection halfway.
        async fn server(cut: Arc<AtomicBool>) -> String {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move {
                loop {
                    let (mut sock, _) = listener.accept().await.unwrap();
                    let cut = cut.clone();
                    tokio::spawn(async move {
                        let mut buf = vec![0u8; 4096];
                        let n = sock.read(&mut buf).await.unwrap();
                        let req = String::from_utf8_lossy(&buf[..n]).to_lowercase();
                        let start = req
                            .lines()
                            .find_map(|l| l.strip_prefix("range: bytes="))
                            .and_then(|r| {
                                r.trim_end_matches('-')
                                    .trim_end_matches("-\r")
                                    .split('-')
                                    .next()
                                    .map(|s| s.trim().parse::<usize>().unwrap())
                            })
                            .unwrap_or(0);
                        let data = body();
                        let head = if start > 0 {
                            format!(
                                "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {}-{}/{}\r\nConnection: close\r\n\r\n",
                                SIZE - start,
                                start,
                                SIZE - 1,
                                SIZE
                            )
                        } else {
                            format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {SIZE}\r\nConnection: close\r\n\r\n"
                            )
                        };
                        sock.write_all(head.as_bytes()).await.unwrap();
                        let end = if cut.load(Ordering::SeqCst) {
                            SIZE / 2
                        } else {
                            SIZE
                        };
                        let _ = sock.write_all(&data[start..end.max(start)]).await;
                        let _ = sock.shutdown().await;
                    });
                }
            });
            format!("http://{addr}/files/Show.S01E01.mp4")
        }

        async fn wait_for(rx: &flume::Receiver<Vec<Download>>, state: DownloadState) -> Download {
            tokio::time::timeout(Duration::from_secs(20), async {
                loop {
                    let list = rx.recv_async().await.unwrap();
                    if let Some(d) = list.into_iter().find(|d| d.state == state) {
                        return d;
                    }
                }
            })
            .await
            .expect("timed out")
        }

        fn dirs() -> (PathBuf, PathBuf) {
            let base = std::env::temp_dir()
                .join(format!("dltest-{}", std::process::id()))
                .join(format!("{:?}", std::thread::current().id()).replace(['(', ')'], ""));
            let _ = std::fs::remove_dir_all(&base);
            std::fs::create_dir_all(&base).unwrap();
            (base.join("data"), base.join("out"))
        }

        #[tokio::test]
        async fn downloads_whole_file() {
            let url = server(Arc::new(AtomicBool::new(false))).await;
            let (data, out) = dirs();
            std::fs::create_dir_all(&data).unwrap();
            let (tx, rx) = flume::unbounded();
            let dl = Downloads::new(&data, out.clone(), tx);
            dl.start(DownloadRequest {
                id: "a".into(),
                url,
                title: "Show: S01E01".into(),
                meta: serde_json::json!({"x": 1}),
            });
            let d = wait_for(&rx, DownloadState::Completed).await;
            assert_eq!(d.path, out.join("Show_ S01E01.mp4"));
            assert_eq!(std::fs::read(&d.path).unwrap(), body());
            // index survives a restart
            let (tx2, _rx2) = flume::unbounded();
            let again = Downloads::new(&data, out.clone(), tx2);
            assert_eq!(again.list()[0].state, DownloadState::Completed);
            again.remove("a");
            assert!(!d.path.exists());
            assert!(again.list().is_empty());
        }

        #[tokio::test]
        async fn resumes_after_connection_drop() {
            let cut = Arc::new(AtomicBool::new(true));
            let url = server(cut.clone()).await;
            let (data, out) = dirs();
            std::fs::create_dir_all(&data).unwrap();
            let (tx, rx) = flume::unbounded();
            let dl = Downloads::new(&data, out.clone(), tx);
            dl.start(DownloadRequest {
                id: "b".into(),
                url,
                title: "Ep".into(),
                meta: serde_json::Value::Null,
            });
            let failed = wait_for(&rx, DownloadState::Failed).await;
            println!(
                "failed with {:?} at {}",
                failed.error, failed.downloaded_bytes
            );
            let partial = out.join("Ep.mp4.part");
            let partial_len = std::fs::metadata(&partial).unwrap().len();
            assert_eq!(partial_len as usize, SIZE / 2);
            cut.store(false, Ordering::SeqCst);
            dl.resume("b");
            let d = wait_for(&rx, DownloadState::Completed).await;
            assert_eq!(std::fs::read(&d.path).unwrap(), body());
            assert!(!partial.exists());
        }
    }
}
