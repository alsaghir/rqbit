use std::collections::HashMap;
use std::collections::HashSet;
use std::net::SocketAddr;
use std::net::SocketAddrV4;
use std::net::SocketAddrV6;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use anyhow::bail;
use backon::ExponentialBuilder;
use backon::Retryable;
use futures::FutureExt;
use futures::StreamExt;
use futures::future::Either;
use futures::stream::BoxStream;
use futures::stream::FuturesUnordered;
use tokio::sync::Notify;
use tokio::sync::broadcast;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;
use tracing::debug;
use tracing::debug_span;
use tracing::trace;
use tracing::trace_span;
use url::Url;

use crate::AnnounceResult;
use crate::Announced;
use crate::TrackerStatuses;
use crate::status::Rejected;
use crate::tracker_comms_http;
use crate::tracker_comms_udp;
use crate::tracker_comms_udp::UdpTrackerClient;
use librqbit_core::hash_id::Id20;

/// Structured fields for an HTTP/HTTPS tracker announce request.
#[derive(Debug, Clone)]
pub struct HttpTrackerAnnounce {
    pub tracker_url: Url,
    pub info_hash: Id20,
    pub peer_id: Id20,
    pub port: u16,
    pub uploaded: u64,
    pub downloaded: u64,
    pub left: u64,
    pub compact: bool,
    pub no_peer_id: bool,
    pub event: Option<tracker_comms_http::TrackerRequestEvent>,
    pub numwant: Option<u32>,
    pub key: u32,
}

/// Optional custom transport for HTTP/HTTPS tracker announces.
///
/// Implementations transmit the announce request and return the raw bencoded response body.
pub trait HttpTrackerTransport: Send + Sync {
    fn announce<'a>(
        &'a self,
        request: HttpTrackerAnnounce,
    ) -> Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<Vec<u8>, Box<dyn std::error::Error + Send + Sync>>,
                > + Send
                + 'a,
        >,
    >;
}

/// Action returned by [`TrackerAnnouncePolicy::prepare_announce`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrackerAnnounceAction {
    /// Transmit the announce with these counters and event.
    Send {
        event: Option<tracker_comms_http::TrackerRequestEvent>,
        uploaded: u64,
        downloaded: u64,
        left: u64,
        /// Optional delay after which the announcer sends a follow-up `stopped` announce.
        follow_up_stop_after: Option<Duration>,
    },
    /// Skip transmitting this announce.
    Skip,
}

/// Optional hook customizing tracker announce counters, events, and interval scaling.
pub trait TrackerAnnouncePolicy: Send + Sync {
    fn prepare_announce(
        &self,
        info_hash: Id20,
        requested_event: Option<tracker_comms_http::TrackerRequestEvent>,
        stats: &TrackerCommsStats,
    ) -> TrackerAnnounceAction;

    fn adjust_interval(&self, _info_hash: Id20, tracker_interval: Duration) -> Duration {
        tracker_interval
    }
}

pub struct TrackerComms {
    info_hash: Id20,
    peer_id: Id20,
    stats: Box<dyn TorrentStatsProvider>,
    force_tracker_interval: Option<Duration>,
    tx: Sender,
    // This MUST be set as trackers don't work with 0 port.
    announce_port: u16,
    reqwest_client: reqwest::Client,
    http_transport: Option<Arc<dyn HttpTrackerTransport>>,
    announce_policy: Option<Arc<dyn TrackerAnnouncePolicy>>,
    key: u32,
    statuses: TrackerStatuses,
}

/// A successful announce: when to announce next and what the tracker reported.
struct Reply {
    interval: Duration,
    announced: Announced,
    follow_up_stop_after: Option<Duration>,
}

#[derive(Default)]
pub enum TrackerCommsStatsState {
    #[default]
    None,
    Initializing,
    Paused,
    Live,
}

#[derive(Default)]
pub struct TrackerCommsStats {
    pub uploaded_bytes: u64,
    pub downloaded_bytes: u64,
    pub total_bytes: u64,
    pub torrent_state: TrackerCommsStatsState,
}

impl TrackerCommsStats {
    pub fn get_left_to_download_bytes(&self) -> u64 {
        let total = self.total_bytes;
        let down = self.downloaded_bytes;
        if total >= down {
            return total - down;
        }
        0
    }

    pub fn is_completed(&self) -> bool {
        self.downloaded_bytes >= self.total_bytes
    }
}

pub trait TorrentStatsProvider: Send + Sync {
    fn get(&self) -> TrackerCommsStats;
}

impl TorrentStatsProvider for () {
    fn get(&self) -> TrackerCommsStats {
        Default::default()
    }
}

type Sender = tokio::sync::mpsc::Sender<SocketAddr>;

async fn sleep_or_wake(duration: Duration, wake: &Notify) {
    tokio::select! {
        () = tokio::time::sleep(duration) => {}
        () = wake.notified() => {}
    }
}

struct WakeSleeper(Arc<Notify>);

impl backon::Sleeper for WakeSleeper {
    type Sleep = Pin<Box<dyn std::future::Future<Output = ()> + Send>>;

    fn sleep(&self, dur: Duration) -> Self::Sleep {
        let wake = Arc::clone(&self.0);
        Box::pin(async move {
            sleep_or_wake(dur, &wake).await;
        })
    }
}

enum SupportedTracker {
    Udp(Url),
    Http(Url),
}

impl SupportedTracker {
    fn new(url: Url) -> Option<Self> {
        match url.scheme() {
            "http" | "https" => Some(Self::Http(url)),
            "udp" => Some(Self::Udp(url)),
            _ => {
                debug!("unsupported tracker URL: {}", url);
                None
            }
        }
    }
}

impl std::fmt::Debug for SupportedTracker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SupportedTracker::Udp(u) => std::fmt::Display::fmt(u, f),
            SupportedTracker::Http(u) => std::fmt::Display::fmt(u, f),
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum UdpTrackerResolveResult {
    One(SocketAddr),
    Two(SocketAddrV4, SocketAddrV6),
}

async fn udp_tracker_to_socket_addrs(
    host: url::Host<&str>,
    port: u16,
) -> anyhow::Result<UdpTrackerResolveResult> {
    let res = match host {
        url::Host::Domain(name) => {
            // Use the first IPv4 and the first IPv6 addresses only.

            let mut v4: Option<SocketAddrV4> = None;
            let mut v6: Option<SocketAddrV6> = None;
            for addr in tokio::net::lookup_host((name, port))
                .await
                .with_context(|| format!("error looking up hostname {name}"))?
            {
                match (v4, v6, addr) {
                    (None, _, SocketAddr::V4(addr)) => v4 = Some(addr),
                    (_, None, SocketAddr::V6(addr)) => v6 = Some(addr),
                    _ => continue,
                }
            }
            let res = match (v4, v6) {
                (Some(v4), Some(v6)) => UdpTrackerResolveResult::Two(v4, v6),
                (Some(v4), None) => UdpTrackerResolveResult::One(v4.into()),
                (None, Some(v6)) => UdpTrackerResolveResult::One(v6.into()),
                _ => anyhow::bail!("zero addresses returned looking up {name}"),
            };
            trace!(?res, "resolved");
            res
        }
        url::Host::Ipv4(addr) => UdpTrackerResolveResult::One((addr, port).into()),
        url::Host::Ipv6(addr) => UdpTrackerResolveResult::One((addr, port).into()),
    };
    Ok(res)
}

impl TrackerComms {
    /// Announces to every tracker in `trackers` and yields the peers they return.
    ///
    /// `effective` maps the watched set to the trackers actually announced to. When the watched
    /// set changes, announcers for removed trackers stop and new trackers are announced to,
    /// without disturbing the others. Each announce outcome is recorded in `statuses`.
    ///
    /// Returns `None` when there is nothing to announce to and the set can no longer change.
    // TODO: fix too many args
    #[allow(clippy::too_many_arguments)]
    pub fn start(
        info_hash: Id20,
        peer_id: Id20,
        key: u32,
        mut trackers: watch::Receiver<HashSet<Url>>,
        effective: impl Fn(&HashSet<Url>) -> HashSet<Url> + Send + 'static,
        statuses: TrackerStatuses,
        mut reannounce: broadcast::Receiver<Option<Url>>,
        stats: Box<dyn TorrentStatsProvider>,
        force_interval: Option<Duration>,
        announce_port: u16,
        reqwest_client: reqwest::Client,
        http_transport: Option<Arc<dyn HttpTrackerTransport>>,
        announce_policy: Option<Arc<dyn TrackerAnnouncePolicy>>,
        udp_client: UdpTrackerClient,
    ) -> Option<BoxStream<'static, SocketAddr>> {
        let initial = effective(&trackers.borrow_and_update());
        let can_change = trackers.has_changed().is_ok();
        if initial.is_empty() && !can_change {
            debug!(?info_hash, "trackers list is empty");
            return None;
        }

        tracing::trace!(trackers = ?initial);

        let (tx, mut rx) = tokio::sync::mpsc::channel::<SocketAddr>(16);

        let s = async_stream::stream! {
            use futures::StreamExt;
            let comms = Arc::new(Self {
                info_hash,
                peer_id,
                stats,
                force_tracker_interval: force_interval,
                tx,
                announce_port,
                reqwest_client,
                http_transport,
                announce_policy,
                key,
                statuses,
            });
            let mut running: HashMap<Url, (CancellationToken, Arc<Notify>)> = HashMap::new();
            let mut futures = FuturesUnordered::new();
            let mut watching = can_change;
            let mut listening_reannounce = true;
            let mut wanted = Some(initial);
            loop {
                if let Some(wanted) = wanted.take() {
                    running.retain(|url, (token, _)| {
                        let keep = wanted.contains(url);
                        if !keep {
                            token.cancel();
                            comms.statuses.remove(url);
                        }
                        keep
                    });
                    for url in wanted {
                        if running.contains_key(&url) {
                            continue;
                        }
                        let Some(tracker) = SupportedTracker::new(url.clone()) else {
                            continue;
                        };
                        let token = CancellationToken::new();
                        let wake = Arc::new(Notify::new());
                        running.insert(url.clone(), (token.clone(), Arc::clone(&wake)));
                        let announcer = comms.add_tracker(tracker, &udp_client, wake);
                        futures.push(async move { (url, token.run_until_cancelled(announcer).await) });
                    }
                }
                if !watching && futures.is_empty() {
                    break;
                }
                tokio::select! {
                    addr = rx.recv() => {
                        if let Some(addr) = addr {
                            yield addr;
                        }
                    }
                    changed = trackers.changed(), if watching => {
                        match changed {
                            Ok(()) => wanted = Some(effective(&trackers.borrow_and_update())),
                            Err(_) => watching = false,
                        }
                    }
                    signal = reannounce.recv(), if listening_reannounce => {
                        match signal {
                            Ok(Some(url)) => {
                                if let Some((_, wake)) = running.get(&url) {
                                    wake.notify_one();
                                }
                            }
                            Ok(None) | Err(broadcast::error::RecvError::Lagged(_)) => {
                                for (_, wake) in running.values() {
                                    wake.notify_one();
                                }
                            }
                            Err(broadcast::error::RecvError::Closed) => {
                                listening_reannounce = false;
                            }
                        }
                    }
                    done = futures.next(), if !futures.is_empty() => {
                        // `None` means the tracker was removed; it is already out of `running`.
                        if let Some((url, Some(Err(e)))) = done {
                            debug!(%url, "error: {e}");
                            running.remove(&url);
                        }
                    }
                }
            }
        };

        Some(s.boxed())
    }

    /// Sends a best-effort `stopped` announce to each tracker in `trackers`, bounded by `timeout`.
    ///
    /// Failures and timeouts are logged and ignored so stopping a torrent or session never blocks
    /// on unreachable trackers.
    #[allow(clippy::too_many_arguments)]
    pub async fn announce_stopped(
        info_hash: Id20,
        peer_id: Id20,
        key: u32,
        announce_port: u16,
        stats: TrackerCommsStats,
        trackers: impl IntoIterator<Item = Url>,
        reqwest_client: &reqwest::Client,
        http_transport: Option<&Arc<dyn HttpTrackerTransport>>,
        announce_policy: Option<&Arc<dyn TrackerAnnouncePolicy>>,
        udp_client: &UdpTrackerClient,
        timeout: Duration,
    ) {
        let (uploaded, downloaded, left) = if let Some(policy) = announce_policy {
            match policy.prepare_announce(
                info_hash,
                Some(tracker_comms_http::TrackerRequestEvent::Stopped),
                &stats,
            ) {
                TrackerAnnounceAction::Skip => return,
                TrackerAnnounceAction::Send {
                    uploaded,
                    downloaded,
                    left,
                    ..
                } => (uploaded, downloaded, left),
            }
        } else {
            (
                stats.uploaded_bytes,
                stats.downloaded_bytes,
                stats.get_left_to_download_bytes(),
            )
        };
        let requests =
            trackers
                .into_iter()
                .filter_map(SupportedTracker::new)
                .map(|tracker| async move {
                    match tracker {
                        SupportedTracker::Http(url) => {
                            if let Err(error) = announce_stopped_http(
                                &url,
                                &info_hash,
                                &peer_id,
                                key,
                                announce_port,
                                uploaded,
                                downloaded,
                                left,
                                reqwest_client,
                                http_transport,
                            )
                            .await
                            {
                                debug!(%url, ?info_hash, "stopped announce failed: {error:#}");
                            }
                        }
                        SupportedTracker::Udp(url) => {
                            if let Err(error) = announce_stopped_udp(
                                &url,
                                info_hash,
                                peer_id,
                                key,
                                announce_port,
                                uploaded,
                                downloaded,
                                left,
                                udp_client,
                            )
                            .await
                            {
                                debug!(%url, ?info_hash, "stopped announce failed: {error:#}");
                            }
                        }
                    }
                });
        let _ = tokio::time::timeout(timeout, futures::future::join_all(requests)).await;
    }

    fn add_tracker(
        &self,
        url: SupportedTracker,
        client: &UdpTrackerClient,
        wake: Arc<Notify>,
    ) -> Either<
        impl std::future::Future<Output = anyhow::Result<()>> + '_ + Send,
        impl std::future::Future<Output = anyhow::Result<()>> + '_ + Send,
    > {
        let info_hash = self.info_hash;
        match url {
            SupportedTracker::Udp(url) => {
                let span = debug_span!(parent: None, "udp_tracker", tracker = %url, info_hash = ?info_hash);
                self.task_single_tracker_monitor_udp(url, client.clone(), wake)
                    .instrument(span)
                    .right_future()
            }
            SupportedTracker::Http(url) => {
                let span = debug_span!(
                    parent: None,
                    "http_tracker",
                    tracker = %url,
                    info_hash = ?info_hash
                );
                self.task_single_tracker_monitor_http(url, wake)
                    .instrument(span)
                    .left_future()
            }
        }
    }

    async fn task_single_tracker_monitor_http(
        &self,
        tracker_url: Url,
        wake: Arc<Notify>,
    ) -> anyhow::Result<()> {
        trace!(url=%tracker_url, "starting monitor");
        let mut event = Some(tracker_comms_http::TrackerRequestEvent::Started);
        let mut completed_sent = self.stats.get().is_completed();
        let mut last_interval = Duration::from_secs(60);

        loop {
            if event.is_none() && !completed_sent && self.stats.get().is_completed() {
                completed_sent = true;
                event = Some(tracker_comms_http::TrackerRequestEvent::Completed);
            }

            let reply = (|| self.tracker_one_request_http(&tracker_url, event))
                .retry(
                    ExponentialBuilder::new()
                        .without_max_times()
                        .with_jitter()
                        .with_factor(2.)
                        .with_min_delay(Duration::from_secs(10))
                        .with_max_delay(Duration::from_secs(600)),
                )
                .sleep(WakeSleeper(Arc::clone(&wake)))
                .notify(|err, retry_in| {
                    debug!(?retry_in, "error calling tracker: {err:#}");
                    self.statuses
                        .record(&tracker_url, AnnounceResult::from_error(err), retry_in);
                })
                .await
                .context("this shouldn't fail")?;

            event = None;
            if let Some(reply) = reply {
                let raw_interval = self.force_tracker_interval.unwrap_or(reply.interval);
                let interval = self
                    .announce_policy
                    .as_ref()
                    .map(|p| p.adjust_interval(self.info_hash, raw_interval))
                    .unwrap_or(raw_interval);
                last_interval = interval;
                self.statuses
                    .record(&tracker_url, AnnounceResult::Ok(reply.announced), interval);
                if let Some(delay) = reply.follow_up_stop_after {
                    if !delay.is_zero() {
                        sleep_or_wake(delay, &wake).await;
                    }
                    event = Some(tracker_comms_http::TrackerRequestEvent::Stopped);
                    continue;
                }
                debug!("sleeping for {:?} after calling tracker", interval);
                sleep_or_wake(interval, &wake).await;
            } else {
                debug!(
                    "announce skipped by policy; sleeping for {:?}",
                    last_interval
                );
                sleep_or_wake(last_interval, &wake).await;
            }
        }
    }

    async fn tracker_one_request_http(
        &self,
        tracker_url: &Url,
        event: Option<tracker_comms_http::TrackerRequestEvent>,
    ) -> anyhow::Result<Option<Reply>> {
        let stats = self.stats.get();
        let (event, uploaded, downloaded, left, follow_up_stop_after) =
            if let Some(policy) = &self.announce_policy {
                match policy.prepare_announce(self.info_hash, event, &stats) {
                    TrackerAnnounceAction::Skip => return Ok(None),
                    TrackerAnnounceAction::Send {
                        event,
                        uploaded,
                        downloaded,
                        left,
                        follow_up_stop_after,
                    } => (event, uploaded, downloaded, left, follow_up_stop_after),
                }
            } else {
                (
                    event,
                    stats.uploaded_bytes,
                    stats.downloaded_bytes,
                    stats.get_left_to_download_bytes(),
                    None,
                )
            };

        let bytes = if let Some(transport) = &self.http_transport {
            transport
                .announce(HttpTrackerAnnounce {
                    tracker_url: tracker_url.clone(),
                    info_hash: self.info_hash,
                    peer_id: self.peer_id,
                    port: self.announce_port,
                    uploaded,
                    downloaded,
                    left,
                    compact: true,
                    no_peer_id: false,
                    event,
                    numwant: None,
                    key: self.key,
                })
                .await
                .map_err(|e| anyhow::anyhow!("{e}"))?
        } else {
            let request = tracker_comms_http::TrackerRequest {
                info_hash: &self.info_hash,
                peer_id: &self.peer_id,
                port: self.announce_port,
                uploaded,
                downloaded,
                left,
                compact: true,
                no_peer_id: false,
                event,
                ip: None,
                numwant: None,
                key: Some(self.key),
                trackerid: None,
            };

            let mut url = tracker_url.clone();

            let mut queries = request.as_querystring();
            if let Some(url_query) = url.query() {
                queries.push_str(&format!("&{}", url_query));
            }
            url.set_query(Some(&queries));

            let response: reqwest::Response = self.reqwest_client.get(url).send().await?;
            if !response.status().is_success() {
                anyhow::bail!("tracker responded with {:?}", response.status());
            }
            response.bytes().await?.to_vec()
        };
        if let Ok((error, _)) =
            bencode::from_bytes_with_rest::<tracker_comms_http::TrackerError>(&bytes)
        {
            return Err(Rejected(error.failure_reason.to_string()).into());
        };
        let response = bencode::from_bytes_with_rest::<tracker_comms_http::TrackerResponse>(&bytes)
            .map_err(|e| {
                tracing::trace!("error deserializing TrackerResponse: {e:#}");
                e.into_kind()
            })?
            .0;

        let mut peers = 0;
        for peer in response.iter_peers() {
            self.tx.send(peer).await?;
            peers += 1;
        }
        Ok(Some(Reply {
            interval: Duration::from_secs(response.min_interval.unwrap_or(response.interval)),
            announced: Announced {
                seeders: response.complete,
                leechers: response.incomplete,
                peers,
                warning: response.warning_message.as_ref().map(|w| w.to_string()),
            },
            follow_up_stop_after,
        }))
    }

    async fn task_single_tracker_monitor_udp(
        &self,
        url: Url,
        client: UdpTrackerClient,
        wake: Arc<Notify>,
    ) -> anyhow::Result<()> {
        if url.scheme() != "udp" {
            bail!("expected UDP scheme in {}", url);
        }
        let (host, port) = (
            url.host().context("missing host")?,
            url.port().context("missing port")?,
        );

        let mut sleep_interval: Option<Duration> = None;
        let mut prev_addrs: Option<UdpTrackerResolveResult> = None;
        loop {
            if let Some(i) = sleep_interval {
                trace!(interval=?sleep_interval, "sleeping");
                sleep_or_wake(i, &wake).await;
            }

            // This should retry forever until the addrs are resolved.
            let addrs = (async || {
                udp_tracker_to_socket_addrs(host.clone(), port)
                    .instrument(trace_span!("resolve", ?host))
                    .await
                    .or_else(|err| prev_addrs.ok_or(err))
            })
            .retry(
                ExponentialBuilder::new()
                    .without_max_times()
                    .with_max_delay(Duration::from_secs(60))
                    .with_jitter(),
            )
            .sleep(WakeSleeper(Arc::clone(&wake)))
            .notify(|err, retry| {
                debug!(retry_in=?retry, "error resolving tracker: {err:#}");
                self.statuses
                    .record(&url, AnnounceResult::from_error(err), retry);
            })
            .await
            .context("this shouldn't happen: failed resolving tracker addrs")?;

            prev_addrs = Some(addrs);

            let result = match addrs {
                UdpTrackerResolveResult::One(addr) => {
                    self.tracker_one_request_udp(addr, &client)
                        .instrument(trace_span!("udp request", ?addr))
                        .await
                }
                UdpTrackerResolveResult::Two(v4, v6) => {
                    let (r4, r6) = tokio::join!(
                        self.tracker_one_request_udp(v4.into(), &client)
                            .instrument(trace_span!("udp request", addr=?v4)),
                        self.tracker_one_request_udp(v6.into(), &client)
                            .instrument(trace_span!("udp request", addr=?v6))
                    );
                    match (r4, r6) {
                        (Ok(reply), _) | (_, Ok(reply)) => Ok(reply),
                        // A refusal says more than a transport error on the other family.
                        (Err(e4), Err(e6)) if e4.downcast_ref::<Rejected>().is_some() => {
                            drop(e6);
                            Err(e4)
                        }
                        (Err(_), Err(e6)) => Err(e6),
                    }
                }
            };
            let (next, outcome) = match result {
                Ok(Some(reply)) => {
                    let interval = self
                        .announce_policy
                        .as_ref()
                        .map(|p| p.adjust_interval(self.info_hash, reply.interval))
                        .unwrap_or(reply.interval);
                    (interval, AnnounceResult::Ok(reply.announced))
                }
                Ok(None) => {
                    sleep_interval = Some(sleep_interval.unwrap_or(Duration::from_secs(60)));
                    continue;
                }
                Err(e) => (
                    sleep_interval.unwrap_or(Duration::from_secs(60)),
                    AnnounceResult::from_error(&e),
                ),
            };
            self.statuses.record(&url, outcome, next);
            sleep_interval = Some(next);
        }
    }

    async fn tracker_one_request_udp(
        &self,
        addr: SocketAddr,
        client: &UdpTrackerClient,
    ) -> anyhow::Result<Option<Reply>> {
        use tracker_comms_udp::*;

        let stats = self.stats.get();
        let default_event = match stats.torrent_state {
            TrackerCommsStatsState::None => None,
            TrackerCommsStatsState::Initializing => {
                Some(tracker_comms_http::TrackerRequestEvent::Started)
            }
            TrackerCommsStatsState::Paused => {
                Some(tracker_comms_http::TrackerRequestEvent::Stopped)
            }
            TrackerCommsStatsState::Live => {
                if stats.is_completed() {
                    Some(tracker_comms_http::TrackerRequestEvent::Completed)
                } else {
                    Some(tracker_comms_http::TrackerRequestEvent::Started)
                }
            }
        };
        let (event, uploaded, downloaded, left) = if let Some(policy) = &self.announce_policy {
            match policy.prepare_announce(self.info_hash, default_event, &stats) {
                TrackerAnnounceAction::Skip => return Ok(None),
                TrackerAnnounceAction::Send {
                    event,
                    uploaded,
                    downloaded,
                    left,
                    ..
                } => (event, uploaded, downloaded, left),
            }
        } else {
            (
                default_event,
                stats.uploaded_bytes,
                stats.downloaded_bytes,
                stats.get_left_to_download_bytes(),
            )
        };
        let request = AnnounceFields {
            info_hash: self.info_hash,
            peer_id: self.peer_id,
            downloaded,
            left,
            uploaded,
            event: match event {
                None => EVENT_NONE,
                Some(tracker_comms_http::TrackerRequestEvent::Started) => EVENT_STARTED,
                Some(tracker_comms_http::TrackerRequestEvent::Completed) => EVENT_COMPLETED,
                Some(tracker_comms_http::TrackerRequestEvent::Stopped) => EVENT_STOPPED,
            },
            key: self.key,
            port: self.announce_port,
        };

        match client.announce(addr, request).await {
            Ok(response) => {
                trace!(len = response.addrs.len(), "received announce response");
                let peers = response.addrs.len();
                for addr in response.addrs {
                    self.tx.send(addr).await.context("rx closed")?;
                }
                let sleep = response.interval.max(5);
                Ok(Some(Reply {
                    interval: Duration::from_secs(sleep as u64),
                    announced: Announced {
                        seeders: Some(response.seeders.into()),
                        leechers: Some(response.leechers.into()),
                        peers,
                        warning: None,
                    },
                    follow_up_stop_after: None,
                }))
            }
            Err(e) => {
                debug!(?addr, "error reading announce response: {e:#}");
                Err(e)
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn announce_stopped_http(
    tracker_url: &Url,
    info_hash: &Id20,
    peer_id: &Id20,
    key: u32,
    announce_port: u16,
    uploaded: u64,
    downloaded: u64,
    left: u64,
    reqwest_client: &reqwest::Client,
    http_transport: Option<&Arc<dyn HttpTrackerTransport>>,
) -> anyhow::Result<()> {
    if let Some(transport) = http_transport {
        let _ = transport
            .announce(HttpTrackerAnnounce {
                tracker_url: tracker_url.clone(),
                info_hash: *info_hash,
                peer_id: *peer_id,
                port: announce_port,
                uploaded,
                downloaded,
                left,
                compact: true,
                no_peer_id: false,
                event: Some(tracker_comms_http::TrackerRequestEvent::Stopped),
                numwant: Some(0),
                key,
            })
            .await
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        return Ok(());
    }
    let request = tracker_comms_http::TrackerRequest {
        info_hash,
        peer_id,
        port: announce_port,
        uploaded,
        downloaded,
        left,
        compact: true,
        no_peer_id: false,
        event: Some(tracker_comms_http::TrackerRequestEvent::Stopped),
        ip: None,
        numwant: Some(0),
        key: Some(key),
        trackerid: None,
    };
    let mut url = tracker_url.clone();
    let mut queries = request.as_querystring();
    if let Some(url_query) = url.query() {
        queries.push_str(&format!("&{url_query}"));
    }
    url.set_query(Some(&queries));
    let response = reqwest_client.get(url).send().await?;
    if !response.status().is_success() {
        bail!("tracker responded with {:?}", response.status());
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn announce_stopped_udp(
    url: &Url,
    info_hash: Id20,
    peer_id: Id20,
    key: u32,
    announce_port: u16,
    uploaded: u64,
    downloaded: u64,
    left: u64,
    udp_client: &UdpTrackerClient,
) -> anyhow::Result<()> {
    let (host, port) = (
        url.host().context("missing host")?,
        url.port().context("missing port")?,
    );
    let addrs = udp_tracker_to_socket_addrs(host, port).await?;
    let fields = || tracker_comms_udp::AnnounceFields {
        info_hash,
        peer_id,
        downloaded,
        left,
        uploaded,
        event: tracker_comms_udp::EVENT_STOPPED,
        key,
        port: announce_port,
    };
    match addrs {
        UdpTrackerResolveResult::One(addr) => {
            udp_client.announce(addr, fields()).await?;
        }
        UdpTrackerResolveResult::Two(v4, v6) => {
            let (r4, r6) = tokio::join!(
                udp_client.announce(v4.into(), fields()),
                udp_client.announce(v6.into(), fields()),
            );
            if r4.is_err() && r6.is_err() {
                r4?;
            }
        }
    }
    Ok(())
}
