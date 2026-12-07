use std::{
    collections::HashSet,
    net::Ipv4Addr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use anyhow::Context;
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    time::timeout,
};
use url::Url;

use crate::{
    AddTorrent, AddTorrentOptions, AnnounceResult, Announced, CreateTorrentOptions, Session,
    SessionOptions, SessionPersistenceConfig, create_torrent, spawn_utils::BlockingSpawner,
    torrent_state::ManagedTorrentHandle,
};

use super::test_util::{create_default_random_dir_with_torrents, local_session_options};

const TIMEOUT: Duration = Duration::from_secs(30);

const ACCEPTING: &[u8] = b"d8:completei3e10:incompletei4e8:intervali1800e5:peers0:e";
const REJECTING: &[u8] = b"d14:failure reason12:unregisterede";

/// An HTTP tracker on localhost that answers every announce with the same body.
struct Tracker {
    url: Url,
    announces: Arc<AtomicUsize>,
    requests: Arc<parking_lot::Mutex<Vec<String>>>,
}

impl Tracker {
    async fn start(body: &'static [u8]) -> anyhow::Result<Self> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let url = format!("http://{}/announce", listener.local_addr()?).parse()?;
        let announces = Arc::new(AtomicUsize::new(0));
        let requests = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let counter = Arc::clone(&announces);
        let log = Arc::clone(&requests);
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                counter.fetch_add(1, Ordering::SeqCst);
                let log = Arc::clone(&log);
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    let mut chunk = [0; 1024];
                    while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                        let n = stream.read(&mut chunk).await?;
                        anyhow::ensure!(n > 0, "connection closed mid-request");
                        request.extend_from_slice(&chunk[..n]);
                    }
                    if let Ok(text) = std::str::from_utf8(&request)
                        && let Some(line) = text.lines().next()
                    {
                        log.lock().push(line.to_owned());
                    }
                    let head = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    stream.write_all(head.as_bytes()).await?;
                    stream.write_all(body).await?;
                    anyhow::Ok(())
                });
            }
        });
        Ok(Self {
            url,
            announces,
            requests,
        })
    }

    fn announces(&self) -> usize {
        self.announces.load(Ordering::SeqCst)
    }

    fn requests(&self) -> Vec<String> {
        self.requests.lock().clone()
    }
}

/// A session seeding one small torrent; `state` enables JSON persistence there.
struct Seeding {
    _files: TempDir,
    session: Arc<Session>,
    handle: ManagedTorrentHandle,
}

async fn seed(
    trackers: &[&Tracker],
    paused: bool,
    state: Option<&TempDir>,
) -> anyhow::Result<Seeding> {
    let files = create_default_random_dir_with_torrents(1, 4096, Some("trackers"));
    let torrent = create_torrent(
        files.path(),
        CreateTorrentOptions::default(),
        &BlockingSpawner::new(1),
    )
    .await?;
    let session = Session::new_with_opts(files.path().into(), session_options(state)).await?;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(torrent.as_bytes()?),
            Some(AddTorrentOptions {
                paused,
                trackers: Some(trackers.iter().map(|t| t.url.to_string()).collect()),
                output_folder: Some(files.path().to_str().unwrap().to_owned()),
                overwrite: true,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .unwrap();
    Ok(Seeding {
        _files: files,
        session,
        handle,
    })
}

fn session_options(state: Option<&TempDir>) -> SessionOptions {
    SessionOptions {
        persistence: state.map(|state| SessionPersistenceConfig::Json {
            folder: Some(state.path().to_owned()),
        }),
        ..local_session_options(true)
    }
}

async fn wait_for(mut condition: impl FnMut() -> bool) -> anyhow::Result<()> {
    timeout(TIMEOUT, async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .context("condition not met in time")
}

fn last_result(handle: &ManagedTorrentHandle, tracker: &Tracker) -> Option<AnnounceResult> {
    handle
        .shared()
        .tracker_statuses()
        .get(&tracker.url)
        .map(|status| status.last_result.clone())
}

#[tokio::test(flavor = "multi_thread")]
async fn an_accepted_announce_reports_the_swarm_size() -> anyhow::Result<()> {
    let tracker = Tracker::start(ACCEPTING).await?;
    let seeding = seed(&[&tracker], false, None).await?;

    wait_for(|| last_result(&seeding.handle, &tracker).is_some()).await?;
    assert_eq!(
        last_result(&seeding.handle, &tracker),
        Some(AnnounceResult::Ok(Announced {
            seeders: Some(3),
            leechers: Some(4),
            peers: 0,
            warning: None,
        }))
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_announce_reports_the_trackers_reason() -> anyhow::Result<()> {
    let tracker = Tracker::start(REJECTING).await?;
    let seeding = seed(&[&tracker], false, None).await?;

    wait_for(|| last_result(&seeding.handle, &tracker).is_some()).await?;
    let status = &seeding.handle.shared().tracker_statuses()[&tracker.url];
    assert_eq!(
        status.last_result,
        AnnounceResult::Rejected("unregistered".into())
    );
    assert_eq!(status.consecutive_failures, 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn trackers_replaced_on_a_live_torrent_are_announced_to_without_a_restart()
-> anyhow::Result<()> {
    let old = Tracker::start(ACCEPTING).await?;
    let new = Tracker::start(ACCEPTING).await?;
    let seeding = seed(&[&old], false, None).await?;
    wait_for(|| last_result(&seeding.handle, &old).is_some()).await?;
    let live = seeding.handle.live().context("torrent is live")?;

    seeding
        .session
        .update_trackers(&seeding.handle, HashSet::from([new.url.clone()]))
        .await?;

    wait_for(|| last_result(&seeding.handle, &new).is_some()).await?;
    assert_eq!(new.announces(), 1);
    let statuses = seeding.handle.shared().tracker_statuses();
    assert!(
        !statuses.contains_key(&old.url),
        "removed tracker still has a status: {statuses:?}"
    );
    let still_live = seeding.handle.live().context("torrent is still live")?;
    assert!(Arc::ptr_eq(&live, &still_live), "torrent was restarted");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tracker_added_to_a_live_torrent_without_trackers_is_announced_to() -> anyhow::Result<()>
{
    let tracker = Tracker::start(ACCEPTING).await?;
    let seeding = seed(&[], false, None).await?;

    seeding
        .session
        .update_trackers(&seeding.handle, HashSet::from([tracker.url.clone()]))
        .await?;

    wait_for(|| last_result(&seeding.handle, &tracker).is_some()).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn edited_trackers_survive_a_session_restart() -> anyhow::Result<()> {
    let old = Tracker::start(ACCEPTING).await?;
    let new = Tracker::start(ACCEPTING).await?;
    let state = TempDir::with_prefix("trackers_state")?;
    let seeding = seed(&[&old], true, Some(&state)).await?;
    let info_hash = seeding.handle.info_hash();

    seeding
        .session
        .update_trackers(&seeding.handle, HashSet::from([new.url.clone()]))
        .await?;
    seeding.session.stop().await;
    let Seeding {
        _files: files,
        session,
        handle,
    } = seeding;
    drop(handle);
    drop(session);

    let restored =
        Session::new_with_opts(files.path().into(), session_options(Some(&state))).await?;
    let handle = restored.get(info_hash.into()).context("torrent restored")?;
    assert_eq!(handle.shared().trackers(), HashSet::from([new.url.clone()]));
    Ok(())
}

fn query_param<'a>(request_line: &'a str, name: &str) -> Option<&'a str> {
    let target = request_line.split_whitespace().nth(1)?;
    let query = target.split_once('?')?.1;
    query.split('&').find_map(|pair| {
        let (k, v) = pair.split_once('=')?;
        (k == name).then_some(v)
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn pausing_a_torrent_sends_a_stopped_announce_with_the_same_key() -> anyhow::Result<()> {
    let tracker = Tracker::start(ACCEPTING).await?;
    let seeding = seed(&[&tracker], false, None).await?;
    wait_for(|| last_result(&seeding.handle, &tracker).is_some()).await?;

    seeding.session.pause(&seeding.handle).await?;

    let requests = tracker.requests();
    assert_eq!(requests.len(), 2, "requests: {requests:?}");
    assert_eq!(query_param(&requests[0], "event"), Some("started"));
    assert_eq!(query_param(&requests[1], "event"), Some("stopped"));
    assert_eq!(query_param(&requests[1], "numwant"), Some("0"));
    assert_eq!(
        query_param(&requests[0], "key"),
        query_param(&requests[1], "key"),
        "stopped announce must reuse the started announce key"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn deleting_a_live_torrent_sends_a_stopped_announce() -> anyhow::Result<()> {
    let tracker = Tracker::start(ACCEPTING).await?;
    let seeding = seed(&[&tracker], false, None).await?;
    wait_for(|| last_result(&seeding.handle, &tracker).is_some()).await?;

    seeding
        .session
        .delete(seeding.handle.id().into(), false)
        .await?;

    let requests = tracker.requests();
    assert_eq!(requests.len(), 2, "requests: {requests:?}");
    assert_eq!(query_param(&requests[1], "event"), Some("stopped"));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn stopping_a_session_sends_a_stopped_announce() -> anyhow::Result<()> {
    let tracker = Tracker::start(ACCEPTING).await?;
    let seeding = seed(&[&tracker], false, None).await?;
    wait_for(|| last_result(&seeding.handle, &tracker).is_some()).await?;

    seeding.session.stop().await;

    let requests = tracker.requests();
    assert_eq!(requests.len(), 2, "requests: {requests:?}");
    assert_eq!(query_param(&requests[1], "event"), Some("stopped"));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn manual_reannounce_wakes_one_or_all_sleeping_trackers() -> anyhow::Result<()> {
    let first = Tracker::start(ACCEPTING).await?;
    let second = Tracker::start(ACCEPTING).await?;
    let seeding = seed(&[&first, &second], false, None).await?;
    wait_for(|| {
        last_result(&seeding.handle, &first).is_some()
            && last_result(&seeding.handle, &second).is_some()
    })
    .await?;
    assert_eq!(first.announces(), 1);
    assert_eq!(second.announces(), 1);

    seeding.handle.shared().reannounce(Some(first.url.clone()));
    wait_for(|| first.announces() == 2).await?;
    assert_eq!(second.announces(), 1);

    seeding.handle.shared().reannounce(None);
    wait_for(|| first.announces() == 3 && second.announces() == 2).await?;

    seeding.session.pause(&seeding.handle).await?;
    seeding.handle.shared().reannounce(None);
    Ok(())
}
