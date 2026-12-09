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
#[serde(rename_all = "camelCase")]
struct EventList<'a> {
    api_version: String,
    kind: String,
    #[serde(borrow)]
    items: Vec<&'a RawValue>,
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
    if events.api_version != "audit.k8s.io/v1"
        || events.kind != "EventList"
        || events.items.is_empty()
        || events.items.iter().any(|item| !item.get().starts_with('{'))
    {
        return StatusCode::BAD_REQUEST;
    }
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
    use std::sync::Mutex;

    use axum::body::Body;
    use axum::http::{Method, Request};
    use serde_json::json;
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
    #[error("broker unavailable")]
    struct Unavailable;

    impl Publisher for PublisherStub {
        type Error = Unavailable;

        async fn publish(&self, batch: Batch) -> Result<Receipt, Self::Error> {
            let batch_id = batch.id;
            self.batches.lock().unwrap().push((batch_id, batch.payload));
            if self.fail {
                return Err(Unavailable);
            }
            Ok(Receipt {
                batch_id,
                duplicate: false,
            })
        }
    }

    fn audit_event_list() -> Vec<u8> {
        serde_json::to_vec(&json!({
            "apiVersion": "audit.k8s.io/v1",
            "kind": "EventList",
            "items": [{ "auditID": Uuid::from_u128(1).to_string() }],
        }))
        .unwrap()
    }

    async fn post_body(app: Router, body: Vec<u8>) -> StatusCode {
        app.oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(AUDIT_PATH)
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap()
        .status()
    }

    #[tokio::test]
    async fn preserves_payload_and_batch_id_across_requests_and_restart() {
        let batches = ReceivedBatches::default();
        let unavailable = router(PublisherStub {
            batches: batches.clone(),
            fail: true,
        });
        let restarted = router(PublisherStub {
            batches: batches.clone(),
            fail: false,
        });
        let body = audit_event_list();

        assert_eq!(
            post_body(unavailable, body.clone()).await,
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            post_body(restarted, body.clone()).await,
            StatusCode::NO_CONTENT
        );

        let batches = batches.lock().unwrap();
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].1, body);
        assert_eq!(batches[0], batches[1]);
    }

    #[tokio::test]
    async fn rejects_invalid_and_oversized_requests_before_delivery() {
        let batches = ReceivedBatches::default();
        let app = router(PublisherStub {
            batches: batches.clone(),
            fail: false,
        });

        assert_eq!(
            post_body(app.clone(), b"{".to_vec()).await,
            StatusCode::BAD_REQUEST
        );
        let other_kind = serde_json::to_vec(&json!({
            "apiVersion": "audit.k8s.io/v1", "kind": "Event", "items": [{}],
        }))
        .unwrap();
        assert_eq!(
            post_body(app.clone(), other_kind).await,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            post_body(app, vec![b' '; MAX_PAYLOAD_BYTES + 1]).await,
            StatusCode::PAYLOAD_TOO_LARGE,
        );
        assert!(batches.lock().unwrap().is_empty());
    }
}
