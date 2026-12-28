// Copyright 2025 OPPO.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! A loopback-only object. Count requests at the source, including fallback traffic.
use super::*;
use axum::{
    body::Body,
    http::{HeaderMap, Method, Response, Uri},
    Router,
};
use std::ops::Range;

#[derive(Default, Clone, Debug)]
pub(super) struct Counts {
    pub replaced: bool,
    pub rejected: usize,
    pub heads: usize,
    pub gets: usize,
    pub conditional: usize,
    pub ranges: Vec<Range<usize>>,
}

pub(super) struct Origin {
    pub data: Bytes,
    pub deny: Arc<AtomicBool>,
    pub counts: Arc<Mutex<Counts>>,
    endpoint: String,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Origin {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Origin {
    pub async fn start(data: Bytes) -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let counts = Arc::new(Mutex::new(Counts::default()));
        let stats = counts.clone();
        let body = data.clone();
        let deny = Arc::new(AtomicBool::new(false));
        let reject = deny.clone();
        let app = Router::new().fallback(move |method: Method, headers: HeaderMap, uri: Uri| {
            let counts = stats.clone();
            let data = body.clone();
            let deny = reject.clone();
            async move {
                let len = data.len();
                let mut stats = counts.lock();
                let etag = if stats.replaced { "\"v2\"" } else { TAG };
                let mut res = Response::builder()
                    .header("etag", etag)
                    .header("last-modified", "Wed, 01 Jan 2025 00:00:00 GMT")
                    .header("accept-ranges", "bytes");
                if method == Method::GET {
                    stats.gets += 1;
                    if deny.load(Ordering::Acquire) {
                        return res.status(403).body(Body::empty()).unwrap();
                    }
                }
                if uri.path() != "/bucket/root/object" {
                    return res.status(404).body(Body::empty()).unwrap();
                }
                if method == Method::HEAD {
                    stats.heads += 1;
                    return res
                        .header("content-length", len)
                        .body(Body::empty())
                        .unwrap();
                }
                assert_eq!(method, Method::GET);
                if let Some(tag) = headers.get("if-match") {
                    if tag != etag {
                        stats.rejected += 1;
                        return res.status(412).body(Body::empty()).unwrap();
                    }
                    stats.conditional += 1;
                }
                let mut span = 0..len;
                if let Some(h) = headers.get("range") {
                    let (start, end) = h
                        .to_str()
                        .unwrap()
                        .strip_prefix("bytes=")
                        .unwrap()
                        .split_once('-')
                        .unwrap();
                    span.start = start.parse().unwrap();
                    if !end.is_empty() {
                        span.end = len.min(end.parse::<usize>().unwrap().saturating_add(1));
                    }
                    if span.is_empty() {
                        return res.status(416).body(Body::empty()).unwrap();
                    }
                    res = res.status(206).header(
                        "content-range",
                        format!("bytes {}-{}/{len}", span.start, span.end - 1),
                    );
                }
                let out = if stats.replaced {
                    Bytes::from(vec![0xff; span.len()])
                } else {
                    data.slice(span.clone())
                };
                stats.ranges.push(span);
                res.header("content-length", out.len())
                    .body(Body::from(out))
                    .unwrap()
            }
        });
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            data,
            counts,
            endpoint,
            deny,
            task,
        }
    }

    pub fn setup(&self) -> (TrialLog, MasterFilesystem, EligibleMount) {
        let url = &self.endpoint;
        logged_mount(Some(StorageType::Ssd), properties(url))
    }

    pub fn assert_single_copy(&self) {
        let mut counts = self.counts.lock().clone();
        assert_eq!(counts.heads, 2);
        assert_eq!(counts.conditional, counts.gets);
        assert_eq!(counts.ranges.len(), counts.gets);
        counts.ranges.sort_by_key(|r| r.start);
        let mut end = 0;
        for r in &counts.ranges {
            assert_eq!(r.start, end);
            end = r.end;
        }
        assert_eq!(end, self.data.len());
        eprintln!("V1 source {counts:?}");
    }
}

fn properties(url: &str) -> std::collections::HashMap<String, String> {
    [
        ("s3.endpoint_url", url),
        ("s3.region_name", "us-east-1"),
        ("s3.force.path.style", "true"),
        ("s3.credentials.access", "fixture"),
        ("s3.credentials.secret", "fixture"),
        ("s3.credentials.disable_config_load", "true"),
        ("s3.credentials.disable_ec2_metadata", "true"),
    ]
    .into_iter()
    .map(|(k, v)| (k.into(), v.into()))
    .collect()
}
