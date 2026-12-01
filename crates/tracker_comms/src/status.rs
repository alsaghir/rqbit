use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use std::time::SystemTime;

use parking_lot::RwLock;
use url::Url;

/// What a tracker said in reply to an announce.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Announced {
    /// Seeders the tracker reported, if it reported any.
    pub seeders: Option<u64>,
    /// Leechers the tracker reported, if it reported any.
    pub leechers: Option<u64>,
    /// Number of peer addresses in the reply.
    pub peers: usize,
    /// The tracker's "warning message", if any.
    pub warning: Option<String>,
}

/// Outcome of the most recent announce to one tracker.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AnnounceResult {
    /// The tracker accepted the announce.
    Ok(Announced),
    /// The tracker answered with a refusal (HTTP "failure reason", UDP error action).
    Rejected(String),
    /// The tracker could not be reached or its reply could not be understood.
    Failed(String),
}

/// Announce state of one tracker of one torrent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TrackerStatus {
    /// When the most recent announce finished.
    pub last_announce: SystemTime,
    /// Outcome of the most recent announce.
    pub last_result: AnnounceResult,
    /// Announces in a row that did not succeed; 0 after a success.
    pub consecutive_failures: u32,
    /// When the next announce is due.
    pub next_announce: SystemTime,
}

/// Announce state of every tracker of a torrent, shared between the announcers and readers.
#[derive(Clone, Debug, Default)]
pub struct TrackerStatuses(Arc<RwLock<HashMap<Url, TrackerStatus>>>);

impl TrackerStatuses {
    /// A copy of the current state of every tracker that was announced to at least once.
    pub fn snapshot(&self) -> HashMap<Url, TrackerStatus> {
        self.0.read().clone()
    }

    /// Forgets trackers for which `keep` returns false.
    pub fn retain(&self, mut keep: impl FnMut(&Url) -> bool) {
        self.0.write().retain(|url, _| keep(url));
    }

    pub(crate) fn remove(&self, url: &Url) {
        self.0.write().remove(url);
    }

    pub(crate) fn record(&self, url: &Url, result: AnnounceResult, next_in: Duration) {
        let now = SystemTime::now();
        let mut statuses = self.0.write();
        let consecutive_failures = match (&result, statuses.get(url)) {
            (AnnounceResult::Ok(_), _) => 0,
            (_, Some(previous)) => previous.consecutive_failures.saturating_add(1),
            (_, None) => 1,
        };
        statuses.insert(
            url.clone(),
            TrackerStatus {
                last_announce: now,
                last_result: result,
                consecutive_failures,
                next_announce: now + next_in,
            },
        );
    }
}

/// A tracker refused an announce; carries the reason the tracker gave.
#[derive(Debug)]
pub(crate) struct Rejected(pub String);

impl std::fmt::Display for Rejected {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "tracker returned failure. Failure reason: {}", self.0)
    }
}

impl std::error::Error for Rejected {}

impl AnnounceResult {
    pub(crate) fn from_error(error: &anyhow::Error) -> Self {
        match error.downcast_ref::<Rejected>() {
            Some(Rejected(reason)) => Self::Rejected(reason.clone()),
            None => Self::Failed(format!("{error:#}")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn url() -> Url {
        Url::parse("http://tracker.example/announce").unwrap()
    }

    fn ok() -> AnnounceResult {
        AnnounceResult::Ok(Announced {
            seeders: Some(1),
            leechers: Some(2),
            peers: 3,
            warning: None,
        })
    }

    #[test]
    fn failures_count_up_and_a_success_resets_them() {
        let statuses = TrackerStatuses::default();
        let failed = AnnounceResult::Failed("timeout".into());
        statuses.record(&url(), failed.clone(), Duration::from_secs(10));
        statuses.record(&url(), failed, Duration::from_secs(20));
        assert_eq!(statuses.snapshot()[&url()].consecutive_failures, 2);

        statuses.record(&url(), ok(), Duration::from_secs(30));
        let status = &statuses.snapshot()[&url()];
        assert_eq!(status.consecutive_failures, 0);
        assert_eq!(status.last_result, ok());
        assert_eq!(
            status
                .next_announce
                .duration_since(status.last_announce)
                .unwrap(),
            Duration::from_secs(30)
        );
    }

    #[test]
    fn a_rejection_keeps_the_trackers_reason() {
        let error =
            anyhow::Error::new(Rejected("unregistered torrent".into())).context("announcing");
        assert_eq!(
            AnnounceResult::from_error(&error),
            AnnounceResult::Rejected("unregistered torrent".into())
        );
    }
}
