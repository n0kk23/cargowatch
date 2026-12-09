mod environment;

use std::collections::HashMap;

use futures::StreamExt;
use jiff::Timestamp;
use k8s_openapi::api::apps::v1::Deployment;
use kube::runtime::{WatchStreamExt, watcher};
use kube::{Api, Client};
use thiserror::Error;

use crate::ingest::delivery::Publisher;

use super::delivery::{PublishError, publish};
use environment::Snapshot;

#[derive(Debug, Error)]
pub(crate) enum WatchError<E: std::error::Error + 'static> {
    #[error("could not configure the Kubernetes client")]
    Client(#[from] kube::Error),
    #[error("the Deployment watch ended")]
    Ended,
    #[error(transparent)]
    Publish(#[from] PublishError<E>),
}

pub(crate) async fn watch<P: Publisher>(
    namespaces: Vec<String>,
    publisher: &P,
) -> Result<(), WatchError<P::Error>> {
    let client = Client::try_default().await?;
    let watches = namespaces
        .iter()
        .map(|namespace| watch_namespace(client.clone(), namespace, publisher));
    futures::future::try_join_all(watches).await?;
    Ok(())
}

async fn watch_namespace<P: Publisher>(
    client: Client,
    namespace: &str,
    publisher: &P,
) -> Result<(), WatchError<P::Error>> {
    let api = Api::<Deployment>::namespaced(client, namespace);
    let stream = watcher(api, watcher::Config::default()).default_backoff();
    let mut stream = std::pin::pin!(stream);
    let mut snapshots = HashMap::<String, Snapshot>::new();
    let mut listed = HashMap::<String, Snapshot>::new();

    while let Some(event) = stream.next().await {
        match event {
            Ok(watcher::Event::Init) => listed.clear(),
            Ok(watcher::Event::InitApply(deployment)) => {
                if let Some(snapshot) = Snapshot::from_deployment(deployment) {
                    listed.insert(snapshot.uid.clone(), snapshot);
                }
            }
            Ok(watcher::Event::InitDone) => {
                let observed_at = Timestamp::now();
                for (uid, current) in &listed {
                    if let Some(change) = snapshots
                        .get(uid)
                        .and_then(|previous| previous.compare(current, observed_at))
                    {
                        publish(publisher, change).await?;
                    }
                }
                snapshots = std::mem::take(&mut listed);
                tracing::info!(namespace, "Deployment watch synchronized");
            }
            Ok(watcher::Event::Apply(deployment)) => {
                if let Some(current) = Snapshot::from_deployment(deployment) {
                    let change = snapshots
                        .get(&current.uid)
                        .and_then(|previous| previous.compare(&current, Timestamp::now()));
                    if let Some(change) = change {
                        publish(publisher, change).await?;
                    }
                    snapshots.insert(current.uid.clone(), current);
                }
            }
            Ok(watcher::Event::Delete(deployment)) => {
                if let Some(uid) = deployment.metadata.uid {
                    snapshots.remove(&uid);
                }
            }
            Err(_) => {
                tracing::warn!(namespace, "Deployment watch interrupted");
            }
        }
    }
    Err(WatchError::Ended)
}
