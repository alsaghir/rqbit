use std::{net::Ipv4Addr, num::NonZeroU32, ops::Range, sync::Arc, time::Duration};

use anyhow::Context;
use tempfile::TempDir;
use tokio::time::timeout;

use crate::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, PeerConnectionOptions, Session,
    SessionOptions, create_torrent, limits::LimitsConfig, listen::ListenerOptions,
    spawn_utils::BlockingSpawner, torrent_state::ManagedTorrentHandle,
};

use super::test_util::create_default_random_dir_with_torrents;

const TIMEOUT: Duration = Duration::from_secs(30);
const PIECE_LENGTH: u32 = 1024;
/// Three files of four pieces each.
const FILE_SIZE: usize = 4 * PIECE_LENGTH as usize;

struct Swarm {
    _seed_files: TempDir,
    _leech_files: TempDir,
    _seeder: Arc<Session>,
    leecher: Arc<Session>,
    handle: ManagedTorrentHandle,
}

/// A paused leecher with one seeder that uploads a piece per second, so the leecher's
/// completion order can be observed piece by piece.
async fn swarm() -> anyhow::Result<Swarm> {
    let seed_files = create_default_random_dir_with_torrents(3, FILE_SIZE, Some("priorities"));
    let torrent = create_torrent(
        seed_files.path(),
        CreateTorrentOptions {
            piece_length: Some(PIECE_LENGTH),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await?;

    let seeder = Session::new_with_opts(seed_files.path().into(), session_options(true)).await?;
    seeder
        .add_torrent(
            AddTorrent::from_bytes(torrent.as_bytes()?),
            Some(AddTorrentOptions {
                output_folder: Some(seed_files.path().to_str().unwrap().to_owned()),
                overwrite: true,
                ratelimits: LimitsConfig {
                    upload_bps: NonZeroU32::new(PIECE_LENGTH),
                    download_bps: None,
                },
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .unwrap()
        .wait_until_completed()
        .await?;

    let leech_files = TempDir::with_prefix("priorities_leech")?;
    let leecher = Session::new_with_opts(leech_files.path().into(), session_options(false)).await?;
    let handle = leecher
        .add_torrent(
            AddTorrent::from_bytes(torrent.as_bytes()?),
            Some(AddTorrentOptions {
                paused: true,
                initial_peers: Some(vec![seeder.listen_addr().context("seeder listens")?]),
                // One outstanding request: pieces arrive in the order they are picked.
                peer_opts: Some(PeerConnectionOptions {
                    max_request_window: Some(1),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .unwrap();
    handle.wait_until_initialized().await?;
    Ok(Swarm {
        _seed_files: seed_files,
        _leech_files: leech_files,
        _seeder: seeder,
        leecher,
        handle,
    })
}

fn session_options(listen: bool) -> SessionOptions {
    SessionOptions {
        dht: None,
        disable_local_service_discovery: true,
        listen: listen.then(|| ListenerOptions {
            listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn piece_range(handle: &ManagedTorrentHandle, name: &str) -> anyhow::Result<(usize, Range<usize>)> {
    handle
        .with_metadata(|m| {
            m.file_infos
                .iter()
                .position(|f| f.relative_filename.ends_with(name))
                .map(|id| (id, m.file_infos[id].piece_range_usize()))
        })?
        .with_context(|| format!("no file {name}"))
}

/// Pieces in the order the leecher completes them, until it has `count`.
async fn completion_order(
    handle: &ManagedTorrentHandle,
    count: usize,
) -> anyhow::Result<Vec<usize>> {
    let mut order = Vec::with_capacity(count);
    timeout(TIMEOUT, async {
        while order.len() < count {
            let have: Vec<usize> = handle
                .with_chunk_tracker(|c| c.get_have_pieces().as_slice().iter_ones().collect())?;
            for piece in have {
                if !order.contains(&piece) {
                    order.push(piece);
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        anyhow::Ok(())
    })
    .await
    .context("pieces not completed in time")??;
    Ok(order)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_preferred_file_downloads_first_with_its_first_and_last_pieces_leading()
-> anyhow::Result<()> {
    let swarm = swarm().await?;
    // The file that comes last by name, so the default order would fetch it last.
    let (file, pieces) = piece_range(&swarm.handle, "2.data")?;

    swarm.handle.set_preferred_files(&[file])?;
    swarm.leecher.unpause(&swarm.handle).await?;

    assert_eq!(
        completion_order(&swarm.handle, pieces.len()).await?,
        [
            pieces.start,
            pieces.end - 1,
            pieces.start + 1,
            pieces.start + 2
        ]
    );
    assert_eq!(swarm.handle.preferred_files(), [file]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn preferred_files_set_while_live_take_effect_immediately() -> anyhow::Result<()> {
    let swarm = swarm().await?;
    let (file, pieces) = piece_range(&swarm.handle, "2.data")?;

    swarm.leecher.unpause(&swarm.handle).await?;
    swarm.handle.set_preferred_files(&[file])?;

    // The first piece of the default order may already be on its way.
    let order = completion_order(&swarm.handle, pieces.len() + 1).await?;
    let preferred: Vec<usize> = order
        .iter()
        .copied()
        .filter(|p| pieces.contains(p))
        .collect();
    assert_eq!(
        preferred,
        [
            pieces.start,
            pieces.end - 1,
            pieces.start + 1,
            pieces.start + 2
        ]
    );
    assert!(
        order[1..].starts_with(&preferred) || order.starts_with(&preferred),
        "preferred pieces interleaved with others: {order:?}"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_index_outside_the_torrent_is_rejected() -> anyhow::Result<()> {
    let swarm = swarm().await?;
    assert!(swarm.handle.set_preferred_files(&[3]).is_err());
    assert!(swarm.handle.preferred_files().is_empty());
    Ok(())
}
