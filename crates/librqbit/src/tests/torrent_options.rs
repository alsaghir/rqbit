use std::{
    net::Ipv4Addr,
    num::NonZeroU32,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::Context;
use tempfile::TempDir;
use tokio::time::timeout;

use crate::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, Session, SessionOptions,
    SessionPersistenceConfig, create_torrent, listen::ListenerOptions,
    spawn_utils::BlockingSpawner, torrent_state::ManagedTorrentHandle,
};

use super::test_util::create_default_random_dir_with_torrents;

const TIMEOUT: Duration = Duration::from_secs(30);

fn session_options() -> SessionOptions {
    SessionOptions {
        dht: None,
        persistence: None,
        disable_local_service_discovery: true,
        listen: Some(ListenerOptions {
            listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

struct Swarm {
    _seeder_dir: TempDir,
    _leecher_dir: TempDir,
    seeder: ManagedTorrentHandle,
    leecher_session: Arc<Session>,
    torrent_bytes: bytes::Bytes,
    seeder_addr: std::net::SocketAddr,
    _seeder_session: Arc<Session>,
}

/// A live seeder of one `size`-byte file and an empty leecher session.
async fn swarm(size: usize) -> anyhow::Result<Swarm> {
    let seeder_dir = create_default_random_dir_with_torrents(1, size, Some("torrent_options"));
    let torrent = create_torrent(
        seeder_dir.path(),
        CreateTorrentOptions::default(),
        &BlockingSpawner::new(1),
    )
    .await?;
    let torrent_bytes = torrent.as_bytes()?;
    let seeder_session =
        Session::new_with_opts(seeder_dir.path().into(), session_options()).await?;
    let seeder = seeder_session
        .add_torrent(
            AddTorrent::from_bytes(torrent_bytes.clone()),
            Some(AddTorrentOptions {
                output_folder: Some(seeder_dir.path().to_str().unwrap().to_owned()),
                overwrite: true,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .unwrap();
    timeout(TIMEOUT, seeder.wait_until_completed()).await??;
    let seeder_addr = seeder_session
        .listen_addr()
        .context("seeder session listens")?;

    let leecher_dir = TempDir::with_prefix("torrent_options_leecher")?;
    let leecher_session =
        Session::new_with_opts(leecher_dir.path().into(), session_options()).await?;
    Ok(Swarm {
        _seeder_dir: seeder_dir,
        _leecher_dir: leecher_dir,
        seeder,
        leecher_session,
        torrent_bytes,
        seeder_addr,
        _seeder_session: seeder_session,
    })
}

impl Swarm {
    /// Downloads the torrent from the seeder and returns how long it took.
    async fn download(&self) -> anyhow::Result<Duration> {
        let started = Instant::now();
        let leecher = self
            .leecher_session
            .add_torrent(
                AddTorrent::from_bytes(self.torrent_bytes.clone()),
                Some(AddTorrentOptions {
                    initial_peers: Some(vec![self.seeder_addr]),
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .unwrap();
        timeout(TIMEOUT, leecher.wait_until_completed()).await??;
        Ok(started.elapsed())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn upload_limit_set_on_a_live_torrent_throttles_it() -> anyhow::Result<()> {
    const SIZE: u32 = 128 * 1024;
    const LIMIT: u32 = 32 * 1024;
    let swarm = swarm(SIZE as usize).await?;

    swarm
        .seeder
        .shared()
        .ratelimits
        .set_upload_bps(NonZeroU32::new(LIMIT));
    let elapsed = swarm.download().await?;

    // The limiter allows one second's worth as a burst, the rest is paced.
    let paced = Duration::from_secs_f64(f64::from(SIZE - LIMIT) / f64::from(LIMIT));
    assert!(
        elapsed >= paced,
        "downloaded in {elapsed:?}, faster than the {paced:?} the upload limit allows"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn dht_opt_out_survives_a_session_restart() -> anyhow::Result<()> {
    let files = create_default_random_dir_with_torrents(1, 4096, Some("torrent_options_dht"));
    let torrent = create_torrent(
        files.path(),
        CreateTorrentOptions::default(),
        &BlockingSpawner::new(1),
    )
    .await?;
    let state = TempDir::with_prefix("torrent_options_state")?;
    let options = || SessionOptions {
        persistence: Some(SessionPersistenceConfig::Json {
            folder: Some(state.path().to_owned()),
        }),
        ..session_options()
    };

    let session = Session::new_with_opts(files.path().into(), options()).await?;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(torrent.as_bytes()?),
            Some(AddTorrentOptions {
                paused: true,
                disable_dht: true,
                output_folder: Some(files.path().to_str().unwrap().to_owned()),
                overwrite: true,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .unwrap();
    assert!(!handle.shared().is_dht_enabled());
    session.stop().await;
    drop(handle);
    drop(session);

    let restored = Session::new_with_opts(files.path().into(), options()).await?;
    let handle = restored
        .get(torrent.info_hash().into())
        .context("torrent restored")?;
    assert!(!handle.shared().is_dht_enabled());
    Ok(())
}
