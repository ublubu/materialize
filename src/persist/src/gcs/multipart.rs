// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! GCS multipart uploads through the XML API, which the JSON and gRPC APIs
//! behind `google_cloud_storage` don't offer.
//!
//! Uploaded parts are stored and billed until the upload is finished or
//! aborted. A bucket lifecycle rule (`AbortIncompleteMultipartUpload`) cleans
//! up uploads that a crashed process never got to abort.

use std::fmt::Write;
use std::time::{Duration, SystemTime};

use anyhow::{Context, anyhow};
use base64::Engine;
use bytes::Bytes;
use google_cloud_auth::credentials::{CacheableResource, Credentials};
use reqwest::header::{CONTENT_LENGTH, CONTENT_TYPE, ETAG, HeaderMap};
use reqwest::{Client, RequestBuilder, Response, StatusCode};
use serde::Deserialize;
use tracing::debug;
use url::Url;

use crate::cfg::BlobKnobs;
use crate::location::ExternalError;
use crate::metrics::S3BlobMetrics;
use crate::retry::Retry;

/// Returned by `initiate`. Identifies the upload in every later call.
#[derive(Clone, Debug)]
pub(crate) struct UploadId(pub(crate) String);

/// The part's 1-based position in the finished object.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct PartNumber(pub(crate) u16);

/// Returned by `upload_part`. Passed back to `complete` to name each part.
#[derive(Clone, Debug)]
pub(crate) struct ETag(pub(crate) String);

const XML_API_ENDPOINT: &str = "https://storage.googleapis.com";

/// The most attempts [GcsXmlClient::upload_part] makes. This and
/// [UPLOAD_PART_INITIAL_BACKOFF] match the AWS SDK's default retries, which
/// [crate::s3::S3Blob]'s parts get.
const UPLOAD_PART_ATTEMPTS: usize = 3;

/// The wait before [GcsXmlClient::upload_part]'s first retry. Each later wait
/// doubles.
const UPLOAD_PART_INITIAL_BACKOFF: Duration = Duration::from_secs(1);

/// Makes multipart upload calls against one bucket, with plain HTTP requests.
///
/// Each request is bounded by the attempt timeout.
#[derive(Clone, Debug)]
pub(crate) struct GcsXmlClient {
    http: Client,
    credentials: Credentials,
    bucket: String,
    metrics: S3BlobMetrics,
    /// [XML_API_ENDPOINT], unless a test points it at a fake server.
    endpoint: Url,
}

impl GcsXmlClient {
    pub(crate) fn new(
        credentials: Credentials,
        bucket: String,
        knobs: &dyn BlobKnobs,
        metrics: S3BlobMetrics,
    ) -> Result<Self, ExternalError> {
        let http = Client::builder()
            .timeout(knobs.operation_attempt_timeout())
            .connect_timeout(knobs.connect_timeout())
            // reqwest sends concurrent HTTP/2 requests to a host over one
            // connection, which limited persist's GCS read throughput (see
            // `persist_blob_http_pool`). Over HTTP/1.1, each part in flight
            // gets its own connection.
            .http1_only()
            .build()
            .context("GCS XML API HTTP client builder error")?;
        Ok(GcsXmlClient {
            http,
            credentials,
            bucket,
            metrics,
            endpoint: Url::parse(XML_API_ENDPOINT).expect("valid endpoint"),
        })
    }

    /// Starts a multipart upload for `key` and returns the upload ID that the
    /// other calls take.
    ///
    /// `POST /{bucket}/{key}?uploads`. Nothing becomes visible at `key` yet.
    pub(crate) async fn initiate(&self, key: &str) -> Result<UploadId, ExternalError> {
        const OP: &str = "CreateMultipartUpload";
        let req = self
            .http
            .post(self.object_url(key))
            .query(&[("uploads", "")])
            .header(CONTENT_LENGTH, 0);
        let resp = self.send(OP, req).await?;
        if !resp.status().is_success() {
            return Err(self.status_error(OP, key, resp).await.into());
        }
        let body = resp
            .text()
            .await
            .map_err(|e| anyhow!("GCS {OP} {key} error reading response: {e}"))?;
        let result: InitiateMultipartUploadResult = quick_xml::de::from_str(&body)
            .map_err(|e| anyhow!("GCS {OP} {key} returned invalid XML ({e}): {body}"))?;
        Ok(UploadId(result.upload_id))
    }

    /// Uploads one part and returns the ETag GCS assigned it, which `complete`
    /// needs.
    ///
    /// `PUT /{bucket}/{key}?partNumber={n}&uploadId={id}`. Part numbers run
    /// from 1 to 10000. Every part except the last must be at least 5 MiB.
    /// `crc32c` goes in the `x-goog-hash` header so GCS rejects a part that
    /// was corrupted in transit.
    ///
    /// Retries a failure that may be temporary, up to [UPLOAD_PART_ATTEMPTS]
    /// attempts in all. Uploading the same part number again replaces the
    /// earlier upload, so a retry is safe.
    pub(crate) async fn upload_part(
        &self,
        key: &str,
        upload_id: &UploadId,
        part_number: PartNumber,
        data: Bytes,
        crc32c: u32,
    ) -> Result<ETag, ExternalError> {
        const OP: &str = "UploadPart";
        let part_number = part_number.0.to_string();
        let crc32c = base64::engine::general_purpose::STANDARD.encode(crc32c.to_be_bytes());
        let mut retry = Retry {
            initial_backoff: UPLOAD_PART_INITIAL_BACKOFF,
            ..Retry::persist_defaults(SystemTime::now())
        }
        .into_retry_stream();
        let resp = loop {
            let req = self
                .http
                .put(self.object_url(key))
                .query(&[
                    ("partNumber", part_number.as_str()),
                    ("uploadId", upload_id.0.as_str()),
                ])
                .header("x-goog-hash", format!("crc32c={crc32c}"))
                .body(data.clone());
            let err = match self.send(OP, req).await {
                Ok(resp) if resp.status().is_success() => break resp,
                Ok(resp) => self.status_error(OP, key, resp).await,
                Err(err) => err,
            };
            if !err.transient || retry.attempt() + 1 >= UPLOAD_PART_ATTEMPTS {
                return Err(err.into());
            }
            debug!(
                "GCS {OP} {key} part {part_number} failed, retrying in {:?}: {}",
                retry.next_sleep(),
                err.err,
            );
            retry = retry.sleep().await;
        };
        let etag = resp
            .headers()
            .get(ETAG)
            .ok_or_else(|| anyhow!("GCS {OP} {key} response has no ETag"))?
            .to_str()
            .map_err(|e| anyhow!("GCS {OP} {key} response has a non-ASCII ETag: {e}"))?;
        Ok(ETag(etag.to_owned()))
    }

    /// Joins the parts into the object at `key`, in part-number order.
    ///
    /// `POST /{bucket}/{key}?uploadId={id}` with a
    /// `<CompleteMultipartUpload>` body that lists each part's number and
    /// ETag. The object appears at `key` only once this call succeeds.
    pub(crate) async fn complete(
        &self,
        key: &str,
        upload_id: &UploadId,
        parts: &[(PartNumber, ETag)],
    ) -> Result<(), ExternalError> {
        const OP: &str = "CompleteMultipartUpload";
        let mut body = String::from("<CompleteMultipartUpload>");
        for (part_number, etag) in parts {
            // ETags keep their surrounding quotes, which XML text allows.
            write!(
                body,
                "<Part><PartNumber>{}</PartNumber><ETag>{}</ETag></Part>",
                part_number.0,
                quick_xml::escape::partial_escape(etag.0.as_str()),
            )
            .expect("writing to a String cannot fail");
        }
        body.push_str("</CompleteMultipartUpload>");
        let req = self
            .http
            .post(self.object_url(key))
            .query(&[("uploadId", &upload_id.0)])
            .header(CONTENT_TYPE, "application/xml")
            .body(body);
        let resp = self.send(OP, req).await?;
        if !resp.status().is_success() {
            return Err(self.status_error(OP, key, resp).await.into());
        }
        Ok(())
    }

    /// Cancels the upload and deletes its parts.
    ///
    /// `DELETE /{bucket}/{key}?uploadId={id}`, which returns 204. Against a
    /// real bucket, repeating it returned 204 every time, up to 2 minutes
    /// after the first call (the longest we tried), so a retry succeeds.
    /// After an abort, `complete` fails with 404 `NoSuchUpload`.
    pub(crate) async fn abort(&self, key: &str, upload_id: &UploadId) -> Result<(), ExternalError> {
        const OP: &str = "AbortMultipartUpload";
        let req = self
            .http
            .delete(self.object_url(key))
            .query(&[("uploadId", &upload_id.0)])
            .header(CONTENT_LENGTH, 0);
        let resp = self.send(OP, req).await?;
        if resp.status().is_success() || resp.status() == StatusCode::NOT_FOUND {
            return Ok(());
        }
        Err(self.status_error(OP, key, resp).await.into())
    }

    fn object_url(&self, key: &str) -> Url {
        let mut url = self.endpoint.clone();
        url.path_segments_mut()
            .expect("endpoint is a base URL")
            .pop_if_empty()
            .push(&self.bucket)
            .extend(key.split('/'));
        url
    }

    /// Adds auth headers to `req` and sends it. Fails only if the request
    /// couldn't be made. The caller checks the response status.
    async fn send(&self, op: &str, req: RequestBuilder) -> Result<Response, RequestError> {
        req.headers(self.auth_headers().await?)
            .send()
            .await
            .map_err(|e| {
                let code = if e.is_timeout() {
                    "Timeout"
                } else if e.is_connect() {
                    "Connect"
                } else {
                    "Transport"
                };
                self.count_error(op, code);
                RequestError {
                    // A malformed request or a redirect loop fails the same
                    // way every time.
                    transient: !e.is_builder() && !e.is_redirect(),
                    err: anyhow!("GCS {op} error: {e}").into(),
                }
            })
    }

    /// Counts an error with the same labels as `GcsBlob`'s SDK errors.
    fn count_error(&self, op: &str, code: &str) {
        self.metrics
            .error_counts
            .with_label_values(&[op, code])
            .inc();
    }

    /// Counts and builds the error for a response with a failing status. GCS
    /// describes the failure in an XML `<Error>` body, which goes in the
    /// message as is.
    async fn status_error(&self, op: &str, key: &str, resp: Response) -> RequestError {
        let status = resp.status();
        self.count_error(op, &format!("HTTP{}", status.as_u16()));
        let body = resp
            .text()
            .await
            .unwrap_or_else(|e| format!("<unreadable body: {e}>"));
        RequestError {
            // The statuses https://cloud.google.com/storage/docs/retry-strategy
            // says to retry.
            transient: status == StatusCode::REQUEST_TIMEOUT
                || status == StatusCode::TOO_MANY_REQUESTS
                || status.is_server_error(),
            err: anyhow!("GCS {op} {key} failed with {status}: {body}").into(),
        }
    }

    async fn auth_headers(&self) -> Result<HeaderMap, RequestError> {
        // Without an entity tag in the extensions, `headers` returns either
        // new headers or an error.
        match self.credentials.headers(http::Extensions::new()).await {
            Ok(CacheableResource::New { data, .. }) => Ok(data),
            Ok(CacheableResource::NotModified) => Err(RequestError {
                transient: false,
                err: anyhow!("GCS credentials returned NotModified without an entity tag").into(),
            }),
            Err(e) => Err(RequestError {
                transient: e.is_transient(),
                err: anyhow!("GCS credentials error: {e}").into(),
            }),
        }
    }
}

/// A request that failed.
struct RequestError {
    err: ExternalError,
    /// Whether repeating the request might succeed.
    transient: bool,
}

impl From<RequestError> for ExternalError {
    fn from(e: RequestError) -> Self {
        e.err
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct InitiateMultipartUploadResult {
    upload_id: String,
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures_util::future::try_join_all;
    use mz_ore::metrics::MetricsRegistry;
    use mz_ore::task::AbortOnDropHandle;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tracing::info;

    use crate::gcs::{GcsBlob, GcsBlobConfig};
    use crate::location::Blob;

    use super::*;

    /// The smallest size GCS accepts for a part that isn't the last.
    const MIN_PART: usize = 5 * 1024 * 1024;

    /// Returns a blob for reading back and cleaning up what the XML client
    /// writes, or `None` if the test bucket isn't configured.
    async fn setup() -> Result<Option<(GcsBlob, GcsXmlClient)>, ExternalError> {
        let Some(config) = GcsBlobConfig::new_for_test().await? else {
            info!(
                "{} env not set: skipping test that uses external service",
                GcsBlobConfig::EXTERNAL_TESTS_GCS_BUCKET
            );
            return Ok(None);
        };
        let client = config.xml_client.clone();
        let blob = GcsBlob::open(config).await?;
        Ok(Some((blob, client)))
    }

    fn data(len: usize, seed: u8) -> Bytes {
        (0..len)
            .map(|i| u8::try_from(i % 251).unwrap().wrapping_add(seed))
            .collect()
    }

    async fn upload(
        client: &GcsXmlClient,
        path: &str,
        upload_id: &UploadId,
        number: u16,
        data: Bytes,
    ) -> Result<(PartNumber, ETag), ExternalError> {
        let crc = crc32c::crc32c(&data);
        let etag = client
            .upload_part(path, upload_id, PartNumber(number), data, crc)
            .await?;
        Ok((PartNumber(number), etag))
    }

    #[cfg_attr(miri, ignore)] // error: unsupported operation: can't call foreign function `TLS_method` on OS `linux`
    #[mz_ore::test(tokio::test(flavor = "multi_thread"))]
    async fn gcs_multipart_round_trip() -> Result<(), ExternalError> {
        let Some((blob, client)) = setup().await? else {
            return Ok(());
        };
        let path = blob.get_path("k");
        let chunks = [data(MIN_PART, 0), data(MIN_PART, 1), data(17, 2)];

        let upload_id = client.initiate(&path).await?;
        // Upload in reverse to check that `complete` orders by part number.
        let mut parts = try_join_all(chunks.iter().enumerate().rev().map(|(i, chunk)| {
            let number = u16::try_from(i + 1).unwrap();
            upload(&client, &path, &upload_id, number, chunk.clone())
        }))
        .await?;
        assert_eq!(blob.get("k").await?, None, "visible before complete");

        parts.sort_by_key(|(number, _)| *number);
        client.complete(&path, &upload_id, &parts).await?;

        let got = blob.get("k").await?.map(|b| b.into_contiguous());
        assert!(got == Some(chunks.concat()), "object differs from parts");
        blob.delete("k").await?;
        Ok(())
    }

    #[cfg_attr(miri, ignore)] // error: unsupported operation: can't call foreign function `TLS_method` on OS `linux`
    #[mz_ore::test(tokio::test(flavor = "multi_thread"))]
    async fn gcs_multipart_reupload_replaces_part() -> Result<(), ExternalError> {
        let Some((blob, client)) = setup().await? else {
            return Ok(());
        };
        let path = blob.get_path("k");

        let upload_id = client.initiate(&path).await?;
        upload(&client, &path, &upload_id, 1, data(100, 0)).await?;
        let second = upload(&client, &path, &upload_id, 1, data(100, 1)).await?;
        client.complete(&path, &upload_id, &[second]).await?;

        let got = blob.get("k").await?.map(|b| b.into_contiguous());
        assert!(got == Some(data(100, 1).to_vec()), "first upload was kept");
        blob.delete("k").await?;
        Ok(())
    }

    #[cfg_attr(miri, ignore)] // error: unsupported operation: can't call foreign function `TLS_method` on OS `linux`
    #[mz_ore::test(tokio::test(flavor = "multi_thread"))]
    async fn gcs_multipart_rejects_bad_crc32c() -> Result<(), ExternalError> {
        let Some((blob, client)) = setup().await? else {
            return Ok(());
        };
        let path = blob.get_path("k");
        let chunk = data(100, 0);
        let wrong_crc = crc32c::crc32c(&chunk) ^ 1;

        let upload_id = client.initiate(&path).await?;
        let res = client
            .upload_part(&path, &upload_id, PartNumber(1), chunk, wrong_crc)
            .await;
        assert!(res.is_err(), "part with wrong crc32c was accepted");
        client.abort(&path, &upload_id).await?;
        Ok(())
    }

    #[cfg_attr(miri, ignore)] // error: unsupported operation: can't call foreign function `TLS_method` on OS `linux`
    #[mz_ore::test(tokio::test(flavor = "multi_thread"))]
    async fn gcs_multipart_rejects_small_non_final_part() -> Result<(), ExternalError> {
        let Some((blob, client)) = setup().await? else {
            return Ok(());
        };
        let path = blob.get_path("k");

        let upload_id = client.initiate(&path).await?;
        let parts = vec![
            upload(&client, &path, &upload_id, 1, data(MIN_PART - 1, 0)).await?,
            upload(&client, &path, &upload_id, 2, data(100, 1)).await?,
        ];
        let res = client.complete(&path, &upload_id, &parts).await;
        assert!(res.is_err(), "completed with a part under 5 MiB");
        client.abort(&path, &upload_id).await?;
        assert_eq!(blob.get("k").await?, None);
        Ok(())
    }

    #[cfg_attr(miri, ignore)] // error: unsupported operation: can't call foreign function `TLS_method` on OS `linux`
    #[mz_ore::test(tokio::test(flavor = "multi_thread"))]
    async fn gcs_multipart_abort() -> Result<(), ExternalError> {
        let Some((blob, client)) = setup().await? else {
            return Ok(());
        };
        let path = blob.get_path("k");

        let upload_id = client.initiate(&path).await?;
        let parts = vec![upload(&client, &path, &upload_id, 1, data(100, 0)).await?];
        client.abort(&path, &upload_id).await?;
        client.abort(&path, &upload_id).await?;
        let err = client
            .complete(&path, &upload_id, &parts)
            .await
            .expect_err("completed an aborted upload");
        assert!(err.to_string().contains("NoSuchUpload"), "{err}");
        assert_eq!(blob.get("k").await?, None);
        Ok(())
    }

    /// Serves HTTP/1.1 on a local port, answering the nth request with
    /// `statuses[n]`, or 500 past the end. Returns the server's URL, the
    /// number of requests answered so far, and a handle that stops the server
    /// when dropped.
    async fn fake_gcs(statuses: Vec<u16>) -> (Url, Arc<AtomicUsize>, AbortOnDropHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let url = Url::parse(&format!("http://{addr}")).expect("valid url");
        let answered = Arc::new(AtomicUsize::new(0));
        let server = mz_ore::task::spawn(|| "fake_gcs", {
            let answered = Arc::clone(&answered);
            async move {
                loop {
                    let (mut conn, _) = listener.accept().await.expect("accept");
                    // The test's requests have no body, so they end with the
                    // headers.
                    let mut req = Vec::new();
                    while !req.ends_with(b"\r\n\r\n") {
                        let mut chunk = [0; 4096];
                        let n = conn.read(&mut chunk).await.expect("read");
                        assert_ne!(n, 0, "connection closed mid-request");
                        req.extend_from_slice(&chunk[..n]);
                    }
                    let n = answered.fetch_add(1, Ordering::SeqCst);
                    let status = statuses.get(n).copied().unwrap_or(500);
                    let resp = format!(
                        "HTTP/1.1 {status} Fake\r\nETag: \"etag\"\r\n\
                        Content-Length: 0\r\nConnection: close\r\n\r\n"
                    );
                    conn.write_all(resp.as_bytes()).await.expect("write");
                }
            }
        })
        .abort_on_drop();
        (url, answered, server)
    }

    #[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `socket`
    #[mz_ore::test(tokio::test)]
    async fn gcs_upload_part_retries() {
        // (statuses the server answers with, whether the upload succeeds,
        // requests made)
        let cases = [
            (vec![429, 200], true, 2),
            (vec![503, 503, 503], false, UPLOAD_PART_ATTEMPTS),
            (vec![400], false, 1),
        ];
        for (statuses, succeeds, requests) in cases {
            let (endpoint, answered, _server) = fake_gcs(statuses.clone()).await;
            let client = GcsXmlClient {
                http: Client::builder().http1_only().build().expect("client"),
                credentials: google_cloud_auth::credentials::anonymous::Builder::new().build(),
                bucket: "bucket".to_owned(),
                metrics: S3BlobMetrics::new(&MetricsRegistry::new()),
                endpoint,
            };
            let res = client
                .upload_part(
                    "k",
                    &UploadId("u".to_owned()),
                    PartNumber(1),
                    Bytes::new(),
                    0,
                )
                .await;
            assert_eq!(res.is_ok(), succeeds, "{statuses:?}: {res:?}");
            assert_eq!(answered.load(Ordering::SeqCst), requests, "{statuses:?}");
        }
    }
}
