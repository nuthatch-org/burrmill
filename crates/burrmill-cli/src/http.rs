//! A Parquet file at an `https://` URL, read with a HEAD and Range GETs (no `object_store` `http`
//! feature, which pulls quick-xml).
//!
//! [`HttpStore`] is an `ObjectStore` over the one URL. The size comes from one HEAD's
//! `Content-Length`, kept for the session. A read is a `Range` GET that must be answered `206`; a
//! `200` is asked for once more. A server that answers `200` twice, or sends no `Content-Length`,
//! is refused with an error naming the URL. Reads that touch the file's last [`TAIL`] bytes, where the Parquet footer is, are kept and
//! served again to every later read inside them, so the footer is fetched once per session.

use std::fmt;
use std::ops::Range;
use std::sync::{Arc, Mutex, OnceLock};

use bytes::Bytes;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use reqwest::header::{CONTENT_LENGTH, CONTENT_RANGE, RANGE};
use reqwest::{StatusCode, Url};

/// Reads ending within this many bytes of the end are footer reads, and are kept.
const TAIL: u64 = 1 << 20;
/// A footer read fetches at least this much, so the 8-byte trailer and the metadata it names
/// usually arrive in one request.
const TAIL_FETCH: u64 = 64 << 10;

/// One URL, as an object store.
pub struct HttpStore(Arc<Inner>);

struct Inner {
    client: reqwest::Client,
    url: Url,
    path: Path,
    size: tokio::sync::OnceCell<u64>,
    tail: Mutex<Vec<(Range<u64>, Bytes)>>,
}

impl fmt::Debug for HttpStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "HttpStore({})", self.0.url)
    }
}

impl fmt::Display for HttpStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0.url)
    }
}

/// Whether `s` names a URL this reads.
pub fn is_url(s: &str) -> bool {
    s.starts_with("https://") || s.starts_with("http://")
}

fn fail(url: &Url, what: impl fmt::Display) -> object_store::Error {
    object_store::Error::Generic {
        store: "http",
        source: format!("{url}: {what}").into(),
    }
}

/// The client, shared by every URL of the session.
fn client() -> Result<reqwest::Client> {
    static C: OnceLock<std::result::Result<reqwest::Client, String>> = OnceLock::new();
    C.get_or_init(|| {
        reqwest::Client::builder()
            .user_agent(concat!("burrmill/", env!("CARGO_PKG_VERSION")))
            .connect_timeout(std::time::Duration::from_secs(30))
            .timeout(std::time::Duration::from_secs(300))
            .build()
            .map_err(|e| e.to_string())
    })
    .clone()
    .map_err(|e| object_store::Error::Generic {
        store: "http",
        source: e.into(),
    })
}

impl HttpStore {
    /// The store for `url`, and the directory holding the file, as `parquet_store`'s prefix.
    pub fn new(url: &str) -> std::result::Result<(Arc<Self>, String), String> {
        let u = Url::parse(url).map_err(|e| format!("{url}: {e}"))?;
        let path = Path::from_url_path(u.path()).map_err(|e| format!("{url}: {e}"))?;
        let name = path.filename().unwrap_or_default().to_string();
        if !name.ends_with(".parquet") {
            return Err(format!(
                "{url}: a URL is read as one Parquet file, and its path must end in .parquet"
            ));
        }
        let dir: Vec<_> = path.parts().collect();
        let dir = dir[..dir.len() - 1]
            .iter()
            .map(|p| p.as_ref())
            .collect::<Vec<_>>()
            .join("/");
        let store = Inner {
            client: client().map_err(|e| e.to_string())?,
            url: u,
            path,
            size: tokio::sync::OnceCell::new(),
            tail: Mutex::new(Vec::new()),
        };
        Ok((Arc::new(Self(Arc::new(store))), dir))
    }

    /// The file's name, for the table it becomes.
    pub fn stem(url: &str) -> Option<String> {
        let u = Url::parse(url).ok()?;
        let n = u.path_segments()?.next_back()?;
        n.strip_suffix(".parquet").map(str::to_string)
    }
}

impl Inner {
    async fn size(&self) -> Result<u64> {
        self.size
            .get_or_try_init(|| async {
                let r = self
                    .client
                    .head(self.url.clone())
                    .send()
                    .await
                    .map_err(|e| fail(&self.url, e))?;
                if !r.status().is_success() {
                    return Err(fail(&self.url, format!("HEAD answered {}", r.status())));
                }
                // Not `Response::content_length`, which is the (empty) body's for a HEAD.
                r.headers()
                    .get(CONTENT_LENGTH)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.parse::<u64>().ok())
                    .ok_or_else(|| {
                        fail(
                            &self.url,
                            "the server sent no Content-Length, so the file's size is unknown; refusing",
                        )
                    })
            })
            .await
            .copied()
    }

    fn cached(&self, r: &Range<u64>) -> Option<Bytes> {
        let tail = self.tail.lock().unwrap();
        tail.iter()
            .find(|(have, _)| have.start <= r.start && r.end <= have.end)
            .map(|(have, b)| {
                b.slice((r.start - have.start) as usize..(r.end - have.start) as usize)
            })
    }

    /// One Range GET of `r`, which the server must answer 206 with exactly those bytes.
    async fn fetch(&self, r: Range<u64>) -> Result<Bytes> {
        let get = || {
            self.client
                .get(self.url.clone())
                .header(RANGE, format!("bytes={}-{}", r.start, r.end - 1))
                .send()
        };
        let mut resp = get().await.map_err(|e| fail(&self.url, e))?;
        // Cloudflare answers the first Range GET after a HEAD of a file too large for its cache
        // with 200 and the whole file, and the next one with 206. Ask once more, dropping the 200
        // with its body unread.
        if resp.status() == StatusCode::OK {
            drop(resp);
            resp = get().await.map_err(|e| fail(&self.url, e))?;
        }
        if resp.status() != StatusCode::PARTIAL_CONTENT {
            return Err(fail(
                &self.url,
                format!(
                    "the server answered a Range request with {}, not 206 Partial Content; \
                     refusing a server that cannot send byte ranges",
                    resp.status()
                ),
            ));
        }
        let start_ok = resp
            .headers()
            .get(CONTENT_RANGE)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("bytes "))
            .and_then(|v| v.split(['-', '/']).next())
            .is_none_or(|s| s.trim().parse::<u64>().is_ok_and(|s| s == r.start));
        let body = resp.bytes().await.map_err(|e| fail(&self.url, e))?;
        if !start_ok || body.len() as u64 != r.end - r.start {
            return Err(fail(
                &self.url,
                format!(
                    "asked for bytes {}-{}, got a {}-byte answer for other bytes",
                    r.start,
                    r.end - 1,
                    body.len()
                ),
            ));
        }
        Ok(body)
    }

    async fn read(&self, r: Range<u64>, size: u64) -> Result<Bytes> {
        if r.start >= r.end {
            return Ok(Bytes::new());
        }
        if r.end > size {
            return Err(fail(
                &self.url,
                format!(
                    "bytes {}-{} are past the end ({size} bytes)",
                    r.start, r.end
                ),
            ));
        }
        if let Some(b) = self.cached(&r) {
            return Ok(b);
        }
        if r.end + TAIL < size {
            return self.fetch(r).await;
        }
        let wide = r.start.min(size.saturating_sub(TAIL_FETCH))..r.end;
        let bytes = self.fetch(wide.clone()).await?;
        let out = bytes.slice((r.start - wide.start) as usize..);
        self.tail.lock().unwrap().push((wide, bytes));
        Ok(out)
    }

    fn meta(&self, size: u64) -> ObjectMeta {
        ObjectMeta {
            location: self.path.clone(),
            last_modified: chrono_epoch(),
            size,
            e_tag: None,
            version: None,
        }
    }
}

/// `ObjectMeta` wants a time the reader never looks at.
fn chrono_epoch() -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::UNIX_EPOCH
}

#[async_trait::async_trait]
impl ObjectStore for HttpStore {
    async fn put_opts(&self, _: &Path, _: PutPayload, _: PutOptions) -> Result<PutResult> {
        Err(object_store::Error::NotSupported {
            source: "an http table is read only".into(),
        })
    }

    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        Err(object_store::Error::NotSupported {
            source: "an http table is read only".into(),
        })
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let this = &self.0;
        if location != &this.path {
            return Err(object_store::Error::NotFound {
                path: location.to_string(),
                source: format!("{} is the one file here", this.url).into(),
            });
        }
        let size = this.size().await?;
        let meta = this.meta(size);
        if options.head {
            return Ok(GetResult {
                payload: GetResultPayload::Stream(Box::pin(futures::stream::empty())),
                meta,
                range: 0..size,
                attributes: Default::default(),
            });
        }
        let range = match options.range {
            Some(r) => r.as_range(size).map_err(|e| fail(&this.url, e))?,
            None => 0..size,
        };
        let bytes = this.read(range.clone(), size).await?;
        Ok(GetResult {
            payload: GetResultPayload::Stream(Box::pin(futures::stream::once(async { Ok(bytes) }))),
            meta,
            range,
            attributes: Default::default(),
        })
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        use futures::StreamExt;
        locations
            .map(|_| {
                Err(object_store::Error::NotSupported {
                    source: "an http table is read only".into(),
                })
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        use futures::StreamExt;
        let this = self.0.clone();
        let under = prefix.is_none_or(|p| this.path.prefix_matches(p));
        // The listing is the one file, sized by the (kept) HEAD.
        futures::stream::once(async move {
            if !under {
                return Ok(None);
            }
            this.size().await.map(|size| Some(this.meta(size)))
        })
        .filter_map(|r| async move { r.transpose() })
        .boxed()
    }

    async fn list_with_delimiter(&self, _: Option<&Path>) -> Result<ListResult> {
        Err(object_store::Error::NotSupported {
            source: "an http table has no directories to list".into(),
        })
    }

    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> Result<()> {
        Err(object_store::Error::NotSupported {
            source: "an http table is read only".into(),
        })
    }
}
