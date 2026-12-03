use super::recovery;
use super::{Bucket, replace};
use crate::payload::Payload;
use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum SnapshotStoreConfig {
    #[default]
    Local,
    Rapid {
        buckets: Vec<RapidBucket>,
        archive_bucket: String,
        #[serde(default)]
        archive_batch: ArchiveBatchConfig,
        // Omitted when default so records stay readable by releases that predate it.
        #[serde(default, skip_serializing_if = "RapidPlacement::is_all")]
        placement: RapidPlacement,
    },
}

/// Where a session's log segments are written: every configured zone, or only the zone that
/// opened first at assignment.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RapidPlacement {
    #[default]
    All,
    Nearest,
}

impl RapidPlacement {
    fn is_all(&self) -> bool {
        *self == Self::All
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveBatchConfig {
    pub bytes: usize,
    pub interval_ms: u64,
}

impl Default for ArchiveBatchConfig {
    fn default() -> Self {
        Self {
            bytes: 16 * 1024 * 1024,
            interval_ms: 10_000,
        }
    }
}

impl ArchiveBatchConfig {
    pub(crate) fn validate(&self) -> Result<()> {
        ensure!(
            self.bytes > 0 && self.bytes <= usize::MAX - 8 * 1024 * 1024,
            "archive batch bytes must be positive and leave room for one record"
        );
        ensure!(
            self.interval_ms > 0
                && std::time::Instant::now()
                    .checked_add(std::time::Duration::from_millis(self.interval_ms))
                    .is_some(),
            "archive batch interval must be positive and representable"
        );
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RapidBucket {
    pub bucket: String,
    pub zone: String,
}

impl SnapshotStoreConfig {
    pub(crate) fn rapid_settings(&self) -> Option<(&[RapidBucket], &str)> {
        match self {
            Self::Local => None,
            Self::Rapid {
                buckets,
                archive_bucket,
                ..
            } => Some((buckets, archive_bucket)),
        }
    }
    // Placement is excluded: each manifest names the zones its segment was written to.
    pub(crate) fn same_backend(&self, other: &Self) -> bool {
        self.rapid_settings() == other.rapid_settings()
    }

    pub(crate) fn validate(&self) -> Result<()> {
        use std::collections::HashSet;
        if let Self::Rapid {
            archive_batch,
            placement,
            buckets,
            ..
        } = self
        {
            archive_batch.validate()?;
            ensure!(
                placement.is_all() || buckets.len() == 2,
                "nearest Rapid placement requires two zones"
            );
        }
        let Some((buckets, archive_bucket)) = self.rapid_settings() else {
            return Ok(());
        };
        ensure!(
            (1..=2).contains(&buckets.len()),
            "append logs require one or two Rapid zones"
        );
        crate::storage::validate_bucket(archive_bucket)?;
        let mut zones = HashSet::new();
        let mut names = HashSet::new();
        for placement in buckets {
            crate::storage::validate_bucket(&placement.bucket)?;
            let (region, suffix) = placement
                .zone
                .rsplit_once('-')
                .ok_or_else(|| anyhow::anyhow!("Rapid placement must name a Google Cloud zone"))?;
            ensure!(
                suffix.len() == 1
                    && suffix.as_bytes()[0].is_ascii_lowercase()
                    && region.chars().last().is_some_and(|c| c.is_ascii_digit()),
                "invalid Rapid zone"
            );
            ensure!(
                zones.insert(&placement.zone),
                "Rapid buckets must occupy distinct zones"
            );
            ensure!(
                names.insert(&placement.bucket) && placement.bucket != archive_bucket,
                "Rapid and Standard buckets must be distinct"
            );
        }
        Ok(())
    }
}

/// The base a restore starts from, in a store that keeps bases.
pub(crate) enum Bases {
    /// The newest, or this one when the caller already listed it.
    Newest(Option<super::SqliteBase>),
    /// The newest below this version, after a restore from that base failed.
    Below(u64),
}

#[async_trait]
pub(crate) trait SnapshotStore: Send + Sync {
    async fn get(&self, object: &str) -> Result<Option<Payload>>;
    /// Resolves `snapshot`'s SQLite history. A store with bases starts from the one `bases` picks,
    /// falling back to older ones and then history alone, and may download it to `download`.
    async fn restore_sqlite(
        &self,
        snapshot: crate::storage::VerifiedSnapshot,
        _bases: Bases,
        _download: Option<&std::path::Path>,
    ) -> Result<recovery::RestoredSqlite> {
        let resolved =
            recovery::resolve(&mut recovery::StoredHistory(self), snapshot, None).await?;
        Ok(recovery::RestoredSqlite {
            sqlite: resolved.sqlite,
            progress: resolved.progress,
            base: resolved.base,
        })
    }
    /// Records the progress of a restore the node made for this host, as if the host had made it.
    async fn restored_elsewhere(
        &self,
        _snapshot: &crate::storage::VerifiedSnapshot,
        _progress: recovery::CheckpointProgress,
        _base: Option<super::BaseName>,
    ) -> Result<()> {
        Ok(())
    }
    async fn list(&self, prefix: &str) -> Result<Vec<String>>;
    async fn latest(&self, prefix: &str) -> Result<Option<(String, Payload)>>;
    async fn put(&self, object: &str, bytes: Payload) -> Result<()>;
    async fn start(
        &self,
        _stream: &crate::storage::StateStream,
        _resume: Option<(&crate::storage::SnapshotRef, recovery::CheckpointProgress)>,
    ) -> Result<()> {
        Ok(())
    }
    async fn recover(&self, prefix: &str) -> Result<Option<(String, Payload)>> {
        let latest = self.latest(prefix).await?;
        if let Some((object, bytes)) = &latest {
            self.put(object, bytes.clone()).await?;
        }
        Ok(latest)
    }
    async fn finish(
        &self,
        _stream: &crate::storage::StateStream,
        _deadline: tokio::time::Instant,
    ) -> Result<Option<recovery::CheckpointProgress>> {
        Ok(None)
    }
}

pub(crate) struct BucketSnapshots(pub Arc<dyn Bucket>);

#[async_trait]
impl SnapshotStore for BucketSnapshots {
    async fn get(&self, object: &str) -> Result<Option<Payload>> {
        Ok(self.0.get(object).await?.map(|object| object.bytes))
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        self.0.list(prefix).await
    }

    async fn latest(&self, prefix: &str) -> Result<Option<(String, Payload)>> {
        let newest = self
            .list(prefix)
            .await?
            .into_iter()
            .filter_map(|key| version(&key).map(|v| (v, key)))
            .max_by_key(|(version, _)| *version)
            .map(|(_, key)| key);
        match newest {
            Some(key) => Ok(self.get(&key).await?.map(|bytes| (key, bytes))),
            None => Ok(None),
        }
    }

    async fn put(&self, object: &str, bytes: Payload) -> Result<()> {
        ensure!(
            replace(self.0.as_ref(), object, None, bytes).await?,
            "conflicting immutable snapshot"
        );
        Ok(())
    }
}

/// A host's Standard GCS store. A wake appends to the history it restored instead of starting a
/// new one, so each write uploads only its change. What was logged since the actor's newest base
/// is sealed at sleep, and a base is due by the same rule as Rapid's (`Progress::seal`): when
/// none exists yet, logged deltas reach the base's size (min 1 MiB), or versions hit the cap
/// (256–4096, scaled by base size).
pub(crate) struct StandardSnapshots {
    snapshots: BucketSnapshots,
    session: tokio::sync::Mutex<Option<StandardSession>>,
}

struct StandardSession {
    stream: crate::storage::StateStream,
    latest: Option<crate::storage::SnapshotRef>,
    version: u64,
    progress: super::rapid::checkpoint::Progress,
}

impl StandardSnapshots {
    pub(crate) fn new(bucket: Arc<dyn Bucket>) -> Self {
        Self {
            snapshots: BucketSnapshots(bucket),
            session: tokio::sync::Mutex::new(None),
        }
    }

    async fn restore_from(
        &self,
        snapshot: crate::storage::VerifiedSnapshot,
        base: Option<super::SqliteBase>,
        download: Option<&std::path::Path>,
    ) -> Result<recovery::ResolvedSqlite> {
        let mut history = recovery::StoredHistory(&self.snapshots);
        let (resolved, downloaded) = tokio::join!(
            recovery::resolve(&mut history, snapshot, base.clone()),
            super::rapid::checkpoint::download_base(base.as_ref(), download)
        );
        let mut resolved = resolved?;
        if let (Some((dir, _)), Some(base), Some(path)) =
            (downloaded?, resolved.base.as_mut(), download)
        {
            tokio::fs::rename(dir.path().join("base.sqlite"), path).await?;
            base.downloaded = Some(path.to_owned());
        }
        Ok(resolved)
    }
}

#[async_trait]
impl SnapshotStore for StandardSnapshots {
    async fn get(&self, object: &str) -> Result<Option<Payload>> {
        self.snapshots.get(object).await
    }

    async fn restore_sqlite(
        &self,
        snapshot: crate::storage::VerifiedSnapshot,
        bases: Bases,
        download: Option<&std::path::Path>,
    ) -> Result<recovery::RestoredSqlite> {
        let head = snapshot.reference.clone();
        let bucket = &self.snapshots.0;
        let base = match bases {
            Bases::Newest(Some(base)) if base.name.version <= head.state_version => Some(base),
            Bases::Newest(_) => {
                super::rapid::base::base_at_or_below(bucket, &head, head.state_version)
                    .await
                    .unwrap_or_else(|error| {
                        tracing::warn!(error = %format!("{error:#}"), "SQLite bases unavailable; restoring from history");
                        None
                    })
            }
            Bases::Below(version) => match version.checked_sub(1) {
                Some(version) => {
                    super::rapid::base::base_at_or_below(bucket, &head, version).await?
                }
                None => None,
            },
        };
        let restored = match base {
            Some(base) => match self
                .restore_from(snapshot.clone(), Some(base.clone()), download)
                .await
            {
                Ok(restored) => restored,
                Err(error) => {
                    tracing::warn!(base = base.key, error = %format!("{error:#}"), "SQLite restore from base failed");
                    self.restore_from(snapshot, None, download).await?
                }
            },
            None => self.restore_from(snapshot, None, download).await?,
        };
        if let Some(session) = self.session.lock().await.as_mut() {
            let base = restored.base.as_ref().map(|base| base.name);
            session.progress.restored(restored.progress, base);
        }
        Ok(recovery::RestoredSqlite {
            sqlite: restored.sqlite,
            progress: restored.progress,
            base: restored.base,
        })
    }

    async fn restored_elsewhere(
        &self,
        _snapshot: &crate::storage::VerifiedSnapshot,
        progress: recovery::CheckpointProgress,
        base: Option<super::BaseName>,
    ) -> Result<()> {
        if let Some(session) = self.session.lock().await.as_mut() {
            session.progress.restored(progress, base);
        }
        Ok(())
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        self.snapshots.list(prefix).await
    }

    async fn latest(&self, prefix: &str) -> Result<Option<(String, Payload)>> {
        self.snapshots.latest(prefix).await
    }

    async fn put(&self, object: &str, bytes: Payload) -> Result<()> {
        let mut session = self.session.lock().await;
        let reference = match session.as_ref() {
            Some(session) => Some(session.stream.snapshot(&bytes)?),
            None => None,
        };
        let size = bytes.len();
        self.snapshots.put(object, bytes).await?;
        if let (Some(session), Some(reference)) = (session.as_mut(), reference) {
            session.version = reference.state_version;
            session.latest = Some(reference);
            session.progress.logged(size as u64);
        }
        Ok(())
    }

    async fn start(
        &self,
        stream: &crate::storage::StateStream,
        resume: Option<(&crate::storage::SnapshotRef, recovery::CheckpointProgress)>,
    ) -> Result<()> {
        let mut session = self.session.lock().await;
        ensure!(session.is_none(), "snapshot stream is already activated");
        *session = Some(StandardSession {
            stream: stream.clone(),
            latest: resume.map(|(head, _)| head.clone()),
            version: stream.base_version,
            progress: super::rapid::checkpoint::Progress::resume(
                resume.map(|(_, progress)| progress).unwrap_or_default(),
                stream.base_version,
            ),
        });
        Ok(())
    }

    async fn finish(
        &self,
        stream: &crate::storage::StateStream,
        _deadline: tokio::time::Instant,
    ) -> Result<Option<recovery::CheckpointProgress>> {
        let mut session = self.session.lock().await;
        let active = session
            .as_mut()
            .context("snapshot stream is not activated")?;
        ensure!(
            active.stream == *stream,
            "cannot finish another snapshot stream"
        );
        // A session that reopened a parked database never listed the actor's bases.
        if !active.progress.based()
            && let Some(head) = &active.latest
        {
            match super::rapid::base::base_at_or_below(
                &self.snapshots.0,
                head,
                head.state_version,
            )
            .await
            {
                Ok(base) => active.progress.found(base.map(|base| base.name)),
                Err(error) => tracing::warn!(error = %format!("{error:#}"),
                    "SQLite bases unavailable; a base is due"),
            }
        }
        let progress = active.progress.seal(active.version);
        *session = None;
        Ok(Some(progress))
    }
}

#[cfg(test)]
#[path = "../../tests/unit/bucket/persistence.rs"]
mod tests;

pub(super) fn version(object: &str) -> Option<u64> {
    object
        .rsplit('/')
        .next()?
        .strip_suffix(".json")?
        .parse()
        .ok()
}
