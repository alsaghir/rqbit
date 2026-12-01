use std::{sync::Arc, time::Duration};

use anyhow::Context;
use tempfile::TempDir;
use tokio::time::timeout;

use crate::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, Error, Session, create_torrent,
    spawn_utils::BlockingSpawner, torrent_state::ManagedTorrentHandle,
};

use super::test_util::{create_default_random_dir_with_torrents, local_session_options};

const TIMEOUT: Duration = Duration::from_secs(30);

struct Pair {
    _seed_files: TempDir,
    _leech_files: TempDir,
    seeder: Arc<Session>,
    _leecher: Arc<Session>,
    handle: ManagedTorrentHandle,
}

/// A seeder and a leecher that have no way of finding each other.
async fn pair(paused: bool) -> anyhow::Result<Pair> {
    let seed_files = create_default_random_dir_with_torrents(1, 16384, Some("add_peers"));
    let torrent = create_torrent(
        seed_files.path(),
        CreateTorrentOptions::default(),
        &BlockingSpawner::new(1),
    )
    .await?;

    let seeder =
        Session::new_with_opts(seed_files.path().into(), local_session_options(true)).await?;
    seeder
        .add_torrent(
            AddTorrent::from_bytes(torrent.as_bytes()?),
            Some(AddTorrentOptions {
                output_folder: Some(seed_files.path().to_str().unwrap().to_owned()),
                overwrite: true,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .unwrap()
        .wait_until_completed()
        .await?;

    let leech_files = TempDir::with_prefix("add_peers_leech")?;
    let leecher =
        Session::new_with_opts(leech_files.path().into(), local_session_options(false)).await?;
    let handle = leecher
        .add_torrent(
            AddTorrent::from_bytes(torrent.as_bytes()?),
            Some(AddTorrentOptions {
                paused,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .unwrap();
    handle.wait_until_initialized().await?;
    Ok(Pair {
        _seed_files: seed_files,
        _leech_files: leech_files,
        seeder,
        _leecher: leecher,
        handle,
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn a_live_torrent_downloads_from_an_added_peer() -> anyhow::Result<()> {
    let pair = pair(false).await?;
    let seeder = pair.seeder.listen_addr().context("seeder listens")?;
    assert_eq!(pair.handle.stats().progress_bytes, 0);

    assert_eq!(pair.handle.add_peers([seeder])?, 1);
    assert_eq!(
        pair.handle.add_peers([seeder])?,
        0,
        "a known peer is not new"
    );

    timeout(TIMEOUT, pair.handle.wait_until_completed())
        .await
        .context("download did not complete")??;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn adding_peers_to_a_paused_torrent_fails() -> anyhow::Result<()> {
    let pair = pair(true).await?;
    let seeder = pair.seeder.listen_addr().context("seeder listens")?;

    assert!(matches!(
        pair.handle.add_peers([seeder]),
        Err(Error::TorrentIsNotLive)
    ));
    Ok(())
}
