use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::StatusCode;
use axum::routing::post;
use serde::Deserialize;
#[cfg(test)]
use serde::Serialize;
use serde_json::value::RawValue;
use tokio::net::TcpListener;
use tokio::signal;
use tokio::time::timeout;

use uuid::Uuid;

use crate::ingest::batch::{Batch, MAX_PAYLOAD_BYTES, Source};
use crate::ingest::delivery::{Publisher, deliver};

const AUDIT_PATH: &str = "/v1/ingest/kubernetes-audit";
// Leave time to respond before kube-apiserver's 30-second request timeout.
const DELIVERY_TIMEOUT: Duration = Duration::from_secs(25);

#[derive(Deserialize)]
struct EventList<'a> {
    #[serde(rename = "apiVersion")]
    _api_version: AuditVersion,
    #[serde(rename = "kind")]
    _kind: AuditKind,
    #[serde(borrow)]
    items: Vec<&'a RawValue>,
}

#[derive(Deserialize)]
#[cfg_attr(test, derive(Serialize))]
enum AuditVersion {
    #[serde(rename = "audit.k8s.io/v1")]
    V1,
}

#[derive(Deserialize)]
#[cfg_attr(test, derive(Serialize))]
enum AuditKind {
    EventList,
}

const WEBHOOK_BATCH_NAMESPACE: Uuid = Uuid::from_u128(0x07da_243f_fee8_4c89_92ae_817e_375b_827d);

pub(crate) async fn serve(
    address: SocketAddr,
    publisher: impl Publisher + Send + Sync + 'static,
) -> io::Result<()> {
    let listener = TcpListener::bind(address).await?;
    tracing::info!(address = %listener.local_addr()?, path = AUDIT_PATH, "Audit webhook listening");
    axum::serve(listener, router(publisher))
        .with_graceful_shutdown(shutdown())
        .await
}

fn router<P: Publisher + Send + Sync + 'static>(publisher: P) -> Router {
    Router::new()
        .route(AUDIT_PATH, post(accept::<P>))
        .layer(DefaultBodyLimit::max(MAX_PAYLOAD_BYTES))
        .with_state(Arc::new(publisher))
}

async fn accept<P: Publisher>(State(publisher): State<Arc<P>>, body: Bytes) -> StatusCode {
    let Ok(events) = serde_json::from_slice::<EventList<'_>>(&body) else {
        return StatusCode::BAD_REQUEST;
    };
    if events.items.is_empty() || events.items.iter().any(|item| !item.get().starts_with('{')) {
        return StatusCode::BAD_REQUEST;
    }
    // A retried webhook with the same bytes must keep its ID across agent restarts.
    let id = Uuid::new_v5(&WEBHOOK_BATCH_NAMESPACE, &body);
    let Ok(batch) = Batch::new(Source::KubernetesAudit, id, body.to_vec()) else {
        return StatusCode::BAD_REQUEST;
    };

    match timeout(DELIVERY_TIMEOUT, deliver(publisher.as_ref(), batch)).await {
        Ok(Ok(receipt)) => {
            tracing::info!(
                batch_id = %receipt.batch_id,
                duplicate = receipt.duplicate,
                "Audit batch accepted"
            );
            StatusCode::NO_CONTENT
        }
        Ok(Err(error)) => {
            tracing::warn!(batch_id = %id, error = %error, "Audit webhook delivery failed");
            StatusCode::SERVICE_UNAVAILABLE
        }
        Err(_) => {
            tracing::warn!(batch_id = %id, "Audit webhook delivery timed out");
            StatusCode::SERVICE_UNAVAILABLE
        }
    }
}

async fn shutdown() {
    #[cfg(unix)]
    if let Ok(mut terminate) = signal::unix::signal(signal::unix::SignalKind::terminate()) {
        tokio::select! {
            _ = terminate.recv() => {},
            _ = signal::ctrl_c() => {},
        }
        return;
    }
    let _ = signal::ctrl_c().await;
}

#[cfg(test)]
mod tests {
    use std::future::{Future, ready};
    use std::sync::Mutex;

    use axum::body::Body;
    use axum::http::{Method, Request};
    use thiserror::Error;
    use tower::ServiceExt;
    use uuid::Uuid;

    use super::*;
    use crate::ingest::delivery::Receipt;

    type ReceivedBatches = Arc<Mutex<Vec<(Uuid, Vec<u8>)>>>;

    struct PublisherStub {
        batches: ReceivedBatches,
        fail: bool,
    }

    #[derive(Debug, Error)]
    enum PublishFailure {
        #[error("broker unavailable")]
        Unavailable,
        #[error("batch storage lock poisoned")]
        Poisoned,
    }

    impl Publisher for PublisherStub {
        type Error = PublishFailure;

        fn publish(
            &self,
            batch: Batch,
        ) -> impl Future<Output = Result<Receipt, Self::Error>> + Send {
            let batch_id = batch.id;
            let result = self
                .batches
                .lock()
                .map_err(|_| PublishFailure::Poisoned)
                .and_then(|mut batches| {
                    batches.push((batch_id, batch.payload));
                    if self.fail {
                        return Err(PublishFailure::Unavailable);
                    }
                    Ok(Receipt {
                        batch_id,
                        duplicate: false,
                    })
                });
            ready(result)
        }
    }

    #[derive(Serialize)]
    #[serde(rename_all = "camelCase")]
    struct AuditEvent {
        #[serde(rename = "auditID")]
        audit_id: String,
        level: &'static str,
        stage: &'static str,
        user_agent: String,
    }

    #[derive(Serialize)]
    #[serde(rename_all = "camelCase")]
    struct AuditFixture {
        api_version: AuditVersion,
        kind: AuditKind,
        items: Vec<AuditEvent>,
    }

    fn audit_event_list(seed: u64) -> AuditFixture {
        let mut rng = fastrand::Rng::with_seed(seed);
        AuditFixture {
            api_version: AuditVersion::V1,
            kind: AuditKind::EventList,
            items: (0..2)
                .map(|_| AuditEvent {
                    audit_id: Uuid::from_u128(rng.u128(..)).to_string(),
                    level: "Metadata",
                    stage: "RequestReceived",
                    user_agent: format!("fixture/{:x}", rng.u32(..)),
                })
                .collect(),
        }
    }

    async fn post_body(
        app: Router,
        body: Vec<u8>,
    ) -> Result<StatusCode, Box<dyn std::error::Error>> {
        let request = Request::builder()
            .method(Method::POST)
            .uri(AUDIT_PATH)
            .body(Body::from(body))?;
        Ok(app.oneshot(request).await?.status())
    }

    #[tokio::test]
    async fn test_preserves_payload_and_batch_id_across_requests_and_restart()
    -> Result<(), Box<dyn std::error::Error>> {
        let batches = ReceivedBatches::default();
        let unavailable = router(PublisherStub {
            batches: batches.clone(),
            fail: true,
        });
        let restarted = router(PublisherStub {
            batches: batches.clone(),
            fail: false,
        });
        let body = serde_json::to_vec(&audit_event_list(1))?;

        assert_eq!(
            post_body(unavailable, body.clone()).await?,
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            post_body(restarted, body.clone()).await?,
            StatusCode::NO_CONTENT
        );

        let batches = batches.lock().map_err(|_| PublishFailure::Poisoned)?;
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].1, body);
        assert_eq!(batches[0], batches[1]);
        Ok(())
    }

    #[tokio::test]
    async fn test_rejects_invalid_and_oversized_requests_before_delivery()
    -> Result<(), Box<dyn std::error::Error>> {
        let batches = ReceivedBatches::default();
        let app = router(PublisherStub {
            batches: batches.clone(),
            fail: false,
        });

        assert_eq!(
            post_body(app.clone(), b"{".to_vec()).await?,
            StatusCode::BAD_REQUEST
        );
        let mut other_kind = serde_json::to_value(audit_event_list(2))?;
        other_kind["kind"] = serde_json::Value::String("Event".into());
        let other_kind = serde_json::to_vec(&other_kind)?;
        assert_eq!(
            post_body(app.clone(), other_kind).await?,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            post_body(app, vec![b' '; MAX_PAYLOAD_BYTES + 1]).await?,
            StatusCode::PAYLOAD_TOO_LARGE,
        );
        assert!(
            batches
                .lock()
                .map_err(|_| PublishFailure::Poisoned)?
                .is_empty()
        );
        Ok(())
    }
}
