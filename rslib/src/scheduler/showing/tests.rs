// Copyright: Anki Software, LLC and contributors
// License: GNU AGPL, version 3 or later; http://www.gnu.org/licenses/agpl.html

//! Showing tests, on collections in temporary folders.

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anki_io::atomic_rename;
use anki_io::new_tempfile_in_parent_of;
use anki_proto::collection::OpChangesWithId;
use anki_proto::generic;
use anki_proto::scheduler::bury_or_suspend_cards_request::Mode as BuryOrSuspendMode;
use anki_proto::scheduler::card_answer::Rating;
use anki_proto::scheduler::queued_cards::Queue;
use anki_proto::scheduler::scheduling_state;
use anki_proto::scheduler::CardAnswer;
use anki_proto::showing as pb;
use anki_proto::showing::current_showing_response::Value;
use anki_proto::showing::not_ready::Reason;
use chrono::Timelike;
use rusqlite::params;
use rusqlite::Connection;
use serde_json::json;
use tempfile::TempDir;

use super::classify;
use super::grade::receipt_in;
use super::grade::with_receipt;
use super::grade::Receipt;
use super::store;
use super::store::lock;
use super::store::JournalKind;
use super::store::NewShowing;
use super::store::Origin;
use super::store::PickReason;
use super::store::RowState;
use super::store::Store;
use super::store::MIGRATIONS;
use super::wait::NO_MODEL_WAIT;
use super::wait::REPLAY_WAIT;
use super::Failpoint;
use super::Readiness;
use crate::card::CardQueue;
use crate::card::CardType;
use crate::collection::CollectionBuilder;
use crate::collection::RwkvReviewQueueScoreEntry;
use crate::config::BoolKey;
use crate::deckconfig::LeechAction;
use crate::error::DbErrorKind;
use crate::import_export::package::import_colpkg;
use crate::prelude::*;
use crate::revlog::RevlogEntry;
use crate::revlog::RevlogReviewKind;
use crate::scheduler::new::NewCardDueOrder;
use crate::scheduler::queue::QueueEntryKind;
use crate::services::SchedulerService;
use crate::services::ShowingService;

/// The store's file, as the app names it: beside the collection.
pub(super) fn store_path(dir: &TempDir) -> PathBuf {
    dir.path().join("showings.sqlite")
}

pub(super) fn open_store_at(col: &mut Collection, path: &Path) -> Result<()> {
    ShowingService::open_showing_store(
        col,
        generic::String {
            val: path.to_str().unwrap().to_string(),
        },
    )
}

/// A collection in a temporary folder, with its store open.
pub(super) fn open_with_store(name: &str) -> (Collection, TempDir) {
    let (mut col, dir) = open_fs_test_collection(name);
    open_store_at(&mut col, &store_path(&dir)).unwrap();
    (col, dir)
}

/// A process exit and a new start: the registry forgets the store, the
/// collection is closed and built again, and the app opens the store.
pub(super) fn restart(col: Collection, dir: &TempDir) -> Collection {
    store::forget(&col.col_path);
    let mut builder = col.as_builder();
    col.close(None).unwrap();
    let mut col = builder.build().unwrap();
    open_store_at(&mut col, &store_path(dir)).unwrap();
    col
}

/// What a full sync does to the collection: it is closed, a download puts
/// the server's file in its place (as full_download does: a temp file beside
/// it, then a rename), and Rust builds it again from the same paths
/// (backend/sync.rs). The app does not open the store again.
pub(super) fn full_sync(col: Collection, downloaded: Option<&Path>) -> Collection {
    let mut builder = col.as_builder();
    let col_path = col.col_path.clone();
    col.close(None).unwrap();
    if let Some(file) = downloaded {
        let tmp = new_tempfile_in_parent_of(&col_path).unwrap();
        std::fs::copy(file, tmp.path()).unwrap();
        atomic_rename(tmp, &col_path, true).unwrap();
    }
    builder.build().unwrap()
}

fn count(conn: &Connection, table: &str) -> i64 {
    conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
        row.get(0)
    })
    .unwrap()
}

fn user_version(conn: &Connection) -> i64 {
    conn.pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap()
}

fn meta(conn: &Connection, key: &str) -> String {
    conn.query_row("SELECT value FROM meta WHERE key = ?1", [key], |row| {
        row.get(0)
    })
    .unwrap()
}

/// A journal line: kind, code, showing, card id, detail.
type JournalLine = (String, String, Option<i64>, Option<i64>, String);

fn journal(store: &Store) -> Vec<JournalLine> {
    let conn = lock(&store.conn);
    let mut stmt = conn
        .prepare("SELECT kind, code, showing, card_id, detail FROM journal ORDER BY id")
        .unwrap();
    stmt.query_map([], |row| {
        Ok((
            row.get(0)?,
            row.get(1)?,
            row.get(2)?,
            row.get(3)?,
            row.get(4)?,
        ))
    })
    .unwrap()
    .collect::<rusqlite::Result<_>>()
    .unwrap()
}

/// A row as an issue writes it (issue comes with a later step).
fn insert_showing(store: &Store, card_id: i64, state: &str) -> i64 {
    let conn = lock(&store.conn);
    conn.execute(
        "INSERT INTO showing (state, card_id, note_id, root_deck_id, origin, reason,
           kind, card_type, card_mtime, readiness, issued_at)
         VALUES (?1, ?2, ?2, 1, 'pool', 'next', 2, 2, 0, 'n/a', ?3)",
        params![state, card_id, TimestampMillis::now().0],
    )
    .unwrap();
    conn.last_insert_rowid()
}

/// The message of an InvalidInput error.
fn refusal(err: &AnkiError) -> String {
    match err {
        AnkiError::InvalidInput { source } => source.message(),
        other => panic!("not InvalidInput: {other:?}"),
    }
}

/// The files of `dir` whose names start with `prefix`.
fn files_starting(dir: &Path, prefix: &str) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with(prefix)
        })
        .collect();
    files.sort();
    files
}

#[test]
fn store_is_created_at_the_current_version() -> Result<()> {
    let (mut col, dir) = open_with_store("create");
    let store = col.showing_store().unwrap();
    assert_eq!(store.path, store_path(&dir));
    let created_at = {
        let conn = lock(&store.conn);
        assert_eq!(user_version(&conn), MIGRATIONS.len() as i64);
        let mode: String = conn.pragma_query_value(None, "journal_mode", |row| row.get(0))?;
        assert_eq!(mode, "wal");
        for table in ["meta", "showing", "event", "journal"] {
            assert_eq!(count(&conn, table), if table == "meta" { 3 } else { 0 });
        }
        assert_eq!(
            meta(&conn, "col_crt"),
            col.storage.creation_stamp()?.0.to_string()
        );
        meta(&conn, "created_at")
    };
    assert!(journal(&store).is_empty());
    drop(store);

    // Opened again after a restart, the file keeps its meta.
    let mut col = restart(col, &dir);
    let store = col.showing_store().unwrap();
    let conn = lock(&store.conn);
    assert_eq!(meta(&conn, "created_at"), created_at);
    assert_eq!(user_version(&conn), MIGRATIONS.len() as i64);
    Ok(())
}

#[test]
fn a_failed_migration_step_leaves_the_store_as_it_was() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut conn = Connection::open(dir.path().join("showings.sqlite"))?;
    store::migrate(&mut conn, MIGRATIONS)?;
    assert_eq!(user_version(&conn), 1);

    // A second step whose last statement fails.
    let steps = [
        MIGRATIONS[0],
        "CREATE TABLE extra (a); CREATE TABLE showing (b);",
    ];
    assert!(store::migrate(&mut conn, &steps).is_err());
    assert_eq!(user_version(&conn), 1);
    let extra: i64 = conn.query_row(
        "SELECT count(*) FROM sqlite_master WHERE name = 'extra'",
        [],
        |row| row.get(0),
    )?;
    assert_eq!(extra, 0);

    // A step that succeeds is applied with its bump.
    let steps = [MIGRATIONS[0], "CREATE TABLE extra (a);"];
    store::migrate(&mut conn, &steps)?;
    assert_eq!(user_version(&conn), 2);
    assert_eq!(count(&conn, "extra"), 0);
    Ok(())
}

#[test]
fn a_newer_store_is_refused() -> Result<()> {
    let (mut col, dir) = open_fs_test_collection("newer");
    let path = store_path(&dir);
    let newer = MIGRATIONS.len() as i64 + 1;
    Connection::open(&path)?.pragma_update(None, "user_version", newer)?;
    let before = std::fs::read(&path)?;

    let err = open_store_at(&mut col, &path).unwrap_err();
    assert!(
        matches!(&err, AnkiError::DbError { source } if source.kind == DbErrorKind::FileTooNew),
        "{err:?}"
    );
    // Calls find no store, and the file is left untouched.
    assert!(col.showing_store().is_none());
    assert_eq!(std::fs::read(&path)?, before);
    assert!(files_starting(dir.path(), "showings.sqlite.corrupt").is_empty());
    Ok(())
}

#[test]
fn a_file_that_is_not_a_database_is_set_aside() -> Result<()> {
    let (mut col, dir) = open_fs_test_collection("notadb");
    let path = store_path(&dir);
    let garbage = b"not a database, ".repeat(300);
    std::fs::write(&path, &garbage)?;
    std::fs::write(dir.path().join("showings.sqlite-wal"), b"stale wal")?;

    open_store_at(&mut col, &path)?;

    // Renamed with its -wal, never deleted.
    let aside = files_starting(dir.path(), "showings.sqlite.corrupt-");
    assert_eq!(aside.len(), 2, "{aside:?}");
    assert_eq!(std::fs::read(&aside[0])?, garbage);
    assert!(aside[1].to_string_lossy().ends_with("-wal"));
    assert_eq!(std::fs::read(&aside[1])?, b"stale wal");

    // A fresh store took its place, and the journal says so.
    let store = col.showing_store().unwrap();
    assert_eq!(user_version(&lock(&store.conn)), MIGRATIONS.len() as i64);
    let lines = journal(&store);
    assert_eq!(lines.len(), 1);
    let (kind, code, _, _, detail) = &lines[0];
    assert_eq!((kind.as_str(), code.as_str()), ("store", "reset"));
    let aside_name = aside[0].file_name().unwrap().to_string_lossy();
    assert!(detail.contains(aside_name.as_ref()), "{detail}");
    Ok(())
}

#[test]
fn a_file_with_a_broken_header_is_set_aside() -> Result<()> {
    let (mut col, dir) = open_fs_test_collection("header");
    let path = store_path(&dir);
    // SQLite's header string, then an impossible page size: only SQLite
    // finds that this is not a database.
    let mut broken = b"SQLite format 3\0".to_vec();
    broken.extend(b"\xff\xff broken ".repeat(400));
    std::fs::write(&path, &broken)?;

    open_store_at(&mut col, &path)?;

    let aside = files_starting(dir.path(), "showings.sqlite.corrupt-");
    assert_eq!(std::fs::read(&aside[0])?, broken);
    let store = col.showing_store().unwrap();
    assert_eq!(user_version(&lock(&store.conn)), MIGRATIONS.len() as i64);
    let lines = journal(&store);
    assert_eq!(lines.len(), 1);
    let detail = &lines[0].4;
    assert!(detail.contains("not a database"), "{detail}");
    assert!(!detail.contains("no SQLite header"), "{detail}");
    Ok(())
}

#[test]
fn a_corrupt_store_is_set_aside() -> Result<()> {
    let (mut col, dir) = open_with_store("corrupt");
    let path = store_path(&dir);
    let (root_page, page_size) = {
        let store = col.showing_store().unwrap();
        insert_showing(&store, 7, "finished");
        let conn = lock(&store.conn);
        let root_page: i64 = conn.query_row(
            "SELECT rootpage FROM sqlite_master WHERE name = 'meta'",
            [],
            |row| row.get(0),
        )?;
        let page_size: i64 = conn.pragma_query_value(None, "page_size", |row| row.get(0))?;
        (root_page, page_size)
    };
    // A process exit closes the store, and its WAL goes into the file.
    store::forget(&col.col_path);
    assert!(!dir.path().join("showings.sqlite-wal").exists());

    // Damage the page of the meta table, which the open writes to.
    let mut bytes = std::fs::read(&path)?;
    let start = ((root_page - 1) * page_size) as usize;
    bytes[start..start + 64].fill(0xff);
    std::fs::write(&path, &bytes)?;

    open_store_at(&mut col, &path)?;

    let aside = files_starting(dir.path(), "showings.sqlite.corrupt-");
    let kept = std::fs::read(&aside[0])?;
    assert_eq!(kept.len(), bytes.len());
    assert_eq!(kept[start..start + 64], bytes[start..start + 64]);
    let store = col.showing_store().unwrap();
    assert_eq!(count(&lock(&store.conn), "showing"), 0);
    let lines = journal(&store);
    assert_eq!(lines.len(), 1);
    assert!(lines[0].4.contains("malformed"), "{}", lines[0].4);
    Ok(())
}

#[test]
fn open_store_idempotent() -> Result<()> {
    let (mut col, dir) = open_with_store("again");
    let first = col.showing_store().unwrap();
    insert_showing(&first, 3, "open");

    // The same path: nothing changes.
    open_store_at(&mut col, &store_path(&dir))?;
    let same = col.showing_store().unwrap();
    assert!(Arc::ptr_eq(&first, &same));
    assert_eq!(count(&lock(&same.conn), "showing"), 1);

    // Another path: it takes the place of the first.
    let other = dir.path().join("other.sqlite");
    open_store_at(&mut col, &other)?;
    let replaced = col.showing_store().unwrap();
    assert_eq!(replaced.path, other);
    assert_eq!(count(&lock(&replaced.conn), "showing"), 0);
    drop((first, same, replaced));

    // A restart with the first path finds its row again.
    let mut col = restart(col, &dir);
    let store = col.showing_store().unwrap();
    assert_eq!(store.path, store_path(&dir));
    assert_eq!(count(&lock(&store.conn), "showing"), 1);

    // No path: refused, and journaled in the store in place, which stays.
    let err = open_store_at(&mut col, Path::new("")).unwrap_err();
    assert_eq!(refusal(&err), "showing: no_path");
    assert_eq!(
        journal(&store).last().unwrap(),
        &(
            "refusal".to_string(),
            "no_path".to_string(),
            None,
            None,
            String::new()
        )
    );
    assert!(Arc::ptr_eq(&store, &col.showing_store().unwrap()));

    // An in-memory collection gets no store, and so no daily copy.
    let mut in_memory = Collection::new();
    let err = open_store_at(&mut in_memory, &dir.path().join("memory.sqlite")).unwrap_err();
    assert_eq!(refusal(&err), "showing: in_memory");
    assert!(in_memory.showing_store().is_none());
    assert!(!dir.path().join("memory.sqlite").exists());
    let err = ShowingService::backup_store(
        &mut in_memory,
        generic::String {
            val: dir.path().join("copy.sqlite").to_str().unwrap().to_string(),
        },
    )
    .unwrap_err();
    assert_eq!(refusal(&err), "showing: no_store");
    assert!(!dir.path().join("copy.sqlite").exists());
    Ok(())
}

#[test]
fn backup_holds_every_row() -> Result<()> {
    let (mut col, _dir) = open_with_store("backup");
    let store = col.showing_store().unwrap();
    // No checkpoint: the rows stay in the WAL.
    lock(&store.conn).pragma_update(None, "wal_autocheckpoint", 0)?;
    for card in 1..=20 {
        insert_showing(&store, card, "finished");
    }
    lock(&store.conn).execute(
        "INSERT INTO event (id, producer, showing, kind, at_ms, body)
         VALUES ('e1', 'app', 1, 'answer', 0, '{}')",
        [],
    )?;
    store.journal(JournalKind::Store, "test", Some(1), Some(CardId(1)), "");

    // A plain copy of the file misses rows that are still in the WAL.
    let plain = col.media_folder.with_file_name("plain.sqlite");
    std::fs::copy(&store.path, &plain)?;
    let plain_rows = Connection::open(&plain)?
        .query_row("SELECT count(*) FROM showing", [], |row| row.get(0))
        .unwrap_or(0i64);
    assert!(plain_rows < 20, "{plain_rows}");

    // The app's daily copy, in the media folder.
    let dest = col.media_folder.join("_showings.sqlite");
    let backup = |col: &mut Collection| {
        ShowingService::backup_store(
            col,
            generic::String {
                val: dest.to_str().unwrap().to_string(),
            },
        )
    };
    backup(&mut col)?;
    {
        let copy = Connection::open(&dest)?;
        assert_eq!(count(&copy, "showing"), 20);
        assert_eq!(count(&copy, "event"), 1);
        assert_eq!(count(&copy, "journal"), 1);
        assert_eq!(count(&copy, "meta"), 3);
        assert_eq!(user_version(&copy), MIGRATIONS.len() as i64);
    }

    // The next copy replaces it, and leaves no temporary file.
    insert_showing(&store, 21, "open");
    backup(&mut col)?;
    assert_eq!(count(&Connection::open(&dest)?, "showing"), 21);
    assert_eq!(files_starting(&col.media_folder, ""), vec![dest.clone()]);

    // Never onto the store itself: refused, and journaled.
    let err = ShowingService::backup_store(
        &mut col,
        generic::String {
            val: store.path.to_str().unwrap().to_string(),
        },
    )
    .unwrap_err();
    assert_eq!(refusal(&err), "showing: backup_onto_store");
    assert_eq!(count(&lock(&store.conn), "showing"), 21);
    assert_eq!(
        journal(&store).last().unwrap(),
        &(
            "refusal".to_string(),
            "backup_onto_store".to_string(),
            None,
            None,
            String::new()
        )
    );
    Ok(())
}

/// OpenShowingStore refuses a path the store must never take: the
/// collection's own file and its companions, into which the store's schema
/// would be written, and a file in the media folder, which media sync would
/// upload while it is open. Each refusal is journaled in the store in place,
/// which stays, and nothing is written at those paths.
#[test]
fn open_store_refuses_the_collection_and_the_media_folder() -> Result<()> {
    let (mut col, dir) = open_with_store("bad-path");
    let store = col.showing_store().unwrap();
    let in_media = col.media_folder.join("showings.sqlite");
    // The same file, through another folder: in the media folder once
    // resolved.
    std::fs::create_dir(dir.path().join("elsewhere"))?;
    let in_media_resolved = dir
        .path()
        .join("elsewhere")
        .join("..")
        .join(col.media_folder.file_name().unwrap())
        .join("showings.sqlite");
    for path in [
        col.col_path.clone(),
        store::with_suffix(&col.col_path, "-wal"),
        in_media.clone(),
        in_media_resolved,
    ] {
        let err = open_store_at(&mut col, &path).unwrap_err();
        assert_eq!(refusal(&err), "showing: bad_path", "{path:?}");
    }
    assert!(!in_media.exists());
    let tables: i64 = col.storage.db.query_row(
        "SELECT count(*) FROM sqlite_master WHERE name IN ('showing', 'event')",
        [],
        |row| row.get(0),
    )?;
    assert_eq!(tables, 0);
    assert!(Arc::ptr_eq(&store, &col.showing_store().unwrap()));
    assert_eq!(codes(&store), vec!["refusal/bad_path"; 4]);
    Ok(())
}

#[test]
fn a_full_download_keeps_the_store() -> Result<()> {
    let (mut col, _dir) = open_with_store("download");
    let store = col.showing_store().unwrap();
    insert_showing(&store, 5, "finished");
    store.journal(JournalKind::Store, "test", None, None, "");

    // The server's collection, with one card.
    let (mut server, _server_dir) = open_fs_test_collection("server");
    CardAdder::new().add(&mut server);
    let server_file = server.col_path.clone();
    server.close(None)?;

    let mut col = full_sync(col, Some(server_file.as_path()));
    assert_eq!(col.storage.get_all_cards().len(), 1);

    // No OpenShowingStore: the registry serves the same store to the new
    // instance, whose first call starts a new session.
    assert!(!store.session_is(&col.session_id));
    let after = col.showing_store().unwrap();
    assert!(Arc::ptr_eq(&store, &after));
    assert!(store.session_is(&col.session_id));
    assert_eq!(count(&lock(&store.conn), "showing"), 1);
    assert_eq!(journal(&store).len(), 1);

    // A rebuild without a download keeps it too.
    let mut col = full_sync(col, None);
    assert!(Arc::ptr_eq(&store, &col.showing_store().unwrap()));
    assert!(store.session_is(&col.session_id));
    Ok(())
}

#[test]
fn refusals_are_journaled() {
    let (col, _dir) = open_with_store("refusal");
    let err = col
        .showing_refusal::<()>("stale_number", Some(4), Some(CardId(9)))
        .unwrap_err();
    assert_eq!(refusal(&err), "showing: stale_number");
    let store = store::registered(&col.col_path).unwrap();
    assert_eq!(
        journal(&store),
        vec![(
            "refusal".to_string(),
            "stale_number".to_string(),
            Some(4),
            Some(9),
            String::new()
        )]
    );

    // With no store, the line goes to tracing, and the refusal is the same.
    let in_memory = Collection::new();
    let err = in_memory
        .showing_refusal::<()>("stale_number", None, None)
        .unwrap_err();
    assert_eq!(refusal(&err), "showing: stale_number");
}

/// The store's own guard of "at most one current showing": an issue while a
/// showing is open, and a void and reissue that would leave an older
/// showing current, are refused, and write nothing.
#[test]
fn one_current_row() -> Result<()> {
    let (mut col, _dir) = open_with_store("one-current");
    let new = new_cards(&mut col, 2);
    let store = col.showing_store().unwrap();
    let open = expect_showing(current(&mut col)?);
    let card = col.storage.get_card(new[1])?.unwrap();
    let err = store
        .issue(&NewShowing {
            card: &card,
            root: DeckId(1),
            origin: Origin::Pool,
            reason: PickReason::Next,
            kind: QueueEntryKind::New,
            readiness: "n/a",
            unscored: false,
            rwkv_r: None,
            helped: false,
        })
        .unwrap_err();
    assert_eq!(refusal(&err), "bug: a showing is already current");
    assert_eq!(count(&lock(&store.conn), "showing"), 1);

    // A finished showing after the open one, whose answer an Undo takes
    // back: its reissue would leave the open one current beside it.
    let finished = insert_showing(&store, new[1].0, "finished") as u64;
    let voided = store.row(finished)?.unwrap();
    let err = store
        .void_and_reissue(&[voided], Some(card.mtime))
        .unwrap_err();
    assert_eq!(refusal(&err), "bug: a showing is still current");
    assert_eq!(store.row(finished)?.unwrap().state, RowState::Finished);
    assert_eq!(store.row(open.number)?.unwrap().state, RowState::Open);
    assert_eq!(count(&lock(&store.conn), "showing"), 2);
    assert!(journal(&store).is_empty(), "{:?}", journal(&store));
    Ok(())
}

// Issue, redraw, end, and the reads that mark nothing.

fn current(col: &mut Collection) -> Result<pb::CurrentShowingResponse> {
    ShowingService::current_showing(col)
}

/// The showing CurrentShowing gave; any other answer fails the test.
fn expect_showing(response: pb::CurrentShowingResponse) -> pb::Showing {
    match response.value {
        Some(Value::Showing(showing)) => showing,
        other => panic!("not a showing: {other:?}"),
    }
}

/// The card a showing serves.
fn served(showing: &pb::Showing) -> CardId {
    CardId(
        showing.queued.as_ref().unwrap().cards[0]
            .card
            .as_ref()
            .unwrap()
            .id,
    )
}

/// The test-only pick by id, for the next issue.
fn pick_next(col: &mut Collection, card_id: CardId, helped: bool) {
    let store = col.showing_store().unwrap();
    lock(&store.session).next_pick = Some((card_id, helped));
}

fn end(
    col: &mut Collection,
    number: u64,
    reason: pb::EndReason,
    note: &str,
) -> Result<pb::ShowingState> {
    ShowingService::end_showing(
        col,
        pb::EndShowingRequest {
            number,
            reason: reason as i32,
            note: note.to_string(),
        },
    )
    .map(|ack| ack.state())
}

fn study_counts(col: &mut Collection) -> Result<anki_proto::scheduler::QueuedCards> {
    ShowingService::study_counts(col)
}

fn preview(
    col: &mut Collection,
    deck_id: DeckId,
    limit: u32,
) -> Result<anki_proto::scheduler::QueuedCards> {
    ShowingService::preview_cards(
        col,
        pb::PreviewCardsRequest {
            deck_id: deck_id.0,
            limit,
            skip_scheduling_states: false,
        },
    )
}

fn status(col: &mut Collection, deck_id: DeckId) -> Result<pb::ShowingStatusResponse> {
    ShowingService::showing_status(col, pb::ShowingStatusRequest { deck_id: deck_id.0 })
}

/// The cards a read lists.
fn listed(queued: &anki_proto::scheduler::QueuedCards) -> Vec<CardId> {
    queued
        .cards
        .iter()
        .map(|queued| CardId(queued.card.as_ref().unwrap().id))
        .collect()
}

/// New cards in the default deck, in Kuma's order.
fn new_cards(col: &mut Collection, count: usize) -> Vec<CardId> {
    (0..count)
        .map(|_| CardAdder::new().add(col)[0].id)
        .collect()
}

/// Puts the day's rollover 12 hours away, as fsrs/rescheduler.rs does: a
/// learning step that reaches the rollover becomes a day, and its card is due
/// tomorrow, however close to the rollover a test runs.
fn stable_day(col: &mut Collection) {
    let hour = TimestampSecs::now().local_datetime().unwrap().hour();
    col.set_rollover_for_current_scheduler(((hour + 12) % 24) as u8)
        .unwrap();
}

/// Moves every card's mtime back, before any queue is built: an edit in the
/// second a card was added would leave its mtime as it was.
fn age_cards(col: &mut Collection) {
    col.storage
        .db
        .execute("UPDATE cards SET mod = mod - 10", [])
        .unwrap();
}

/// Kuma's two pins: the shown card, and the queue's pin (None with no queue
/// or no pin).
fn pins(col: &Collection) -> (Option<CardId>, Option<CardId>) {
    (
        col.state.shown_card.map(|(card_id, _)| card_id),
        col.showing_queue_pin().flatten(),
    )
}

/// The rows open or waiting: never more than one.
fn current_rows(store: &Store) -> i64 {
    lock(&store.conn)
        .query_row(
            "SELECT count(*) FROM showing WHERE state IN ('open', 'waiting')",
            [],
            |row| row.get(0),
        )
        .unwrap()
}

/// A showing's state, end reason and end note, as "state/reason/note".
fn ending(store: &Store, number: u64) -> String {
    lock(&store.conn)
        .query_row(
            "SELECT state || '/' || coalesce(end_reason, '') || '/' || coalesce(end_note, '')
             FROM showing WHERE number = ?1",
            [number as i64],
            |row| row.get(0),
        )
        .unwrap()
}

fn reason(store: &Store, number: u64) -> String {
    lock(&store.conn)
        .query_row(
            "SELECT reason FROM showing WHERE number = ?1",
            [number as i64],
            |row| row.get(0),
        )
        .unwrap()
}

/// The answer the study screen builds from what was delivered: the states
/// given, the button, the time.
fn answer_from(
    queued: &anki_proto::scheduler::QueuedCards,
    rating: Rating,
    at: TimestampMillis,
) -> CardAnswer {
    let queued = &queued.cards[0];
    let states = queued.states.clone().unwrap();
    let new_state = match rating {
        Rating::Again => states.again,
        Rating::Hard => states.hard,
        Rating::Good => states.good,
        Rating::Easy => states.easy,
    };
    CardAnswer {
        card_id: queued.card.as_ref().unwrap().id,
        current_state: states.current,
        new_state,
        rating: rating as i32,
        answered_at_millis: at.0,
        milliseconds_taken: 4_000,
        ..Default::default()
    }
}

/// The answer to a showing, now.
fn answer_to(showing: &pb::Showing, rating: Rating) -> CardAnswer {
    answer_from(
        showing.queued.as_ref().unwrap(),
        rating,
        TimestampMillis::now(),
    )
}

/// GradeShowing, with the plan "plan".
fn grade(col: &mut Collection, number: u64, answer: CardAnswer) -> Result<OpChangesWithId> {
    ShowingService::grade_showing(
        col,
        pb::GradeShowingRequest {
            number,
            answer: Some(answer),
            survey_plan: "plan".to_string(),
        },
    )
}

/// Grades a showing as the study screen does. The review's id.
fn grade_shown(col: &mut Collection, showing: &pb::Showing, rating: Rating) -> Result<RevlogId> {
    let answer = answer_to(showing, rating);
    grade(col, showing.number, answer).map(|graded| RevlogId(graded.id))
}

/// As grade_shown, answered a millisecond after `undone` at the earliest. A
/// review's id is its answer's time, and a voided showing keeps the id of
/// the review its Undo took out (review_id is UNIQUE): an answer within the
/// same millisecond as that one would take its id, and the store could not
/// record it. A person cannot answer that fast; a test can.
fn grade_shown_after(
    col: &mut Collection,
    showing: &pb::Showing,
    rating: Rating,
    undone: RevlogId,
) -> Result<RevlogId> {
    let at = TimestampMillis(TimestampMillis::now().0.max(undone.0 + 1));
    let answer = answer_from(showing.queued.as_ref().unwrap(), rating, at);
    grade(col, showing.number, answer).map(|graded| RevlogId(graded.id))
}

/// PassHelped, 3 seconds, with the plan "helped plan".
fn pass_helped(col: &mut Collection, number: u64, rating: Rating) -> Result<pb::ShowingState> {
    ShowingService::pass_helped(
        col,
        pb::PassHelpedRequest {
            number,
            button: rating as i32,
            milliseconds_taken: 3_000,
            answered_at_millis: TimestampMillis::now().0,
            survey_plan: "helped plan".to_string(),
        },
    )
    .map(|ack| ack.state())
}

fn finish(
    col: &mut Collection,
    number: u64,
    events: Vec<pb::SurveyEvent>,
) -> Result<pb::FinishSurveyResponse> {
    ShowingService::finish_survey(
        col,
        pb::FinishSurveyRequest {
            number,
            events,
            abandoned: false,
        },
    )
}

fn event(id: &str, body: &str) -> pb::SurveyEvent {
    pb::SurveyEvent {
        id: id.to_string(),
        producer: "app".to_string(),
        kind: "answer".to_string(),
        at_millis: 1_000,
        body_json: body.to_string(),
    }
}

/// The waiting showing CurrentShowing gave; any other answer fails the test.
fn expect_waiting(response: pb::CurrentShowingResponse) -> pb::Waiting {
    match response.value {
        Some(Value::Waiting(waiting)) => waiting,
        other => panic!("not waiting: {other:?}"),
    }
}

fn newest_review(col: &Collection, card_id: CardId) -> RevlogId {
    col.storage
        .get_revlog_entries_for_card(card_id)
        .unwrap()
        .iter()
        .map(|review| review.id)
        .max()
        .unwrap()
}

fn revlog_count(col: &Collection) -> i64 {
    col.storage
        .db
        .query_row("SELECT count(*) FROM revlog", [], |row| row.get(0))
        .unwrap()
}

/// Test 1: two calls give one row, one number and one card, which Kuma's
/// pins hold.
#[test]
fn issue_and_redraw() -> Result<()> {
    let (mut col, _dir) = open_with_store("issue");
    let new = new_cards(&mut col, 3);

    let first = expect_showing(current(&mut col)?);
    assert_eq!((first.number, served(&first)), (1, new[0]));
    assert!(!first.outside_pool && !first.helped && !first.unscored);
    assert_eq!((first.replaces, first.fallback_reason.as_str()), (0, ""));
    let card = col.storage.get_card(new[0])?.unwrap();
    assert_eq!(col.state.shown_card, Some((card.id, card.mtime)));
    assert_eq!(col.showing_queue_pin(), Some(Some(card.id)));

    // Drawn again: the same number, card, states and counts.
    let again = expect_showing(current(&mut col)?);
    assert_eq!(again, first);
    let store = col.showing_store().unwrap();
    assert_eq!(count(&lock(&store.conn), "showing"), 1);
    let row = store.row(1)?.unwrap();
    assert_eq!(
        (row.state, row.origin, row.kind, reason(&store, 1)),
        (
            RowState::Open,
            Origin::Pool,
            QueueEntryKind::New,
            "next".to_string()
        )
    );
    assert_eq!(
        (row.card_id, row.note_id, row.root_deck_id, row.card_mtime),
        (card.id, card.note_id, DeckId(1), card.mtime)
    );
    assert_eq!(
        (row.readiness.as_str(), row.issued_at.0),
        ("n/a", first.issued_at_millis)
    );
    assert_eq!(col.state.shown_card, Some((card.id, card.mtime)));
    assert_eq!(col.showing_queue_pin(), Some(Some(card.id)));

    // What Kuma's own fetch gives, which marks the same card.
    let fetched = col.get_queued_cards(1, false, false)?.into();
    assert_eq!(again.queued, Some(fetched));
    assert!(journal(&store).is_empty());
    Ok(())
}

/// With no store, number 0: the card Kuma's own fetch gives, or Done; the
/// reads are Kuma's alone.
#[test]
fn no_store_gives_number_0() -> Result<()> {
    let mut col = Collection::new();
    match current(&mut col)?.value {
        Some(Value::Done(counts)) => assert_eq!(counts.new_count, 0),
        other => panic!("not done: {other:?}"),
    }
    let card = CardAdder::new().add(&mut col)[0].id;
    let showing = expect_showing(current(&mut col)?);
    assert_eq!(
        (showing.number, served(&showing), showing.issued_at_millis),
        (0, card, 0)
    );
    assert_eq!(study_counts(&mut col)?.new_count, 1);
    assert_eq!(listed(&preview(&mut col, DeckId(0), 5)?), vec![card]);
    assert!(!status(&mut col, DeckId(1))?.store_ok);
    assert_eq!(
        end(&mut col, 1, pb::EndReason::Left, "")?,
        pb::ShowingState::NotFound
    );
    Ok(())
}

/// Test 18: StudyCounts, PreviewCards and ShowingStatus leave the pins and
/// the showing as they were, and report a pending survey.
#[test]
fn reads_mark_nothing() -> Result<()> {
    let (mut col, _dir) = open_with_store("reads");
    let new = new_cards(&mut col, 4);
    // An open showing whose card is not Kuma's next: a card due in seven
    // days, picked by id.
    let outside = CardAdder::new().due_dates(["7"]).add(&mut col)[0].id;
    pick_next(&mut col, outside, false);
    let showing = expect_showing(current(&mut col)?);
    assert_eq!(served(&showing), outside);
    let store = col.showing_store().unwrap();
    let row = store.row(showing.number)?.unwrap();
    assert_eq!(pins(&col), (Some(outside), Some(outside)));

    let counts = study_counts(&mut col)?;
    assert!(counts.cards.is_empty());
    assert_eq!(
        (counts.new_count, counts.learning_count, counts.review_count),
        (4, 0, 0)
    );
    // Kuma's own fetch of one card would mark new[0].
    let one = preview(&mut col, DeckId(0), 1)?;
    assert_eq!(listed(&one), vec![new[0]]);
    assert!(one.cards[0].states.is_some());
    assert_eq!(listed(&preview(&mut col, DeckId(1), 5)?), new);
    let status_now = status(&mut col, DeckId(1))?;
    assert!(status_now.store_ok);
    assert_eq!(
        (status_now.open_number, status_now.open_root_deck_id),
        (showing.number, 1)
    );
    assert!(status_now.waiting.is_none());
    assert_eq!(pins(&col), (Some(outside), Some(outside)));
    assert_eq!(store.row(showing.number)?.unwrap(), row);
    assert_eq!(count(&lock(&store.conn), "showing"), 1);

    // Kuma's own one-card fetch moves both pins; the next showing call sets
    // them again.
    col.get_queued_cards(1, false, false)?;
    assert_eq!(pins(&col), (Some(new[0]), Some(new[0])));
    let again = expect_showing(current(&mut col)?);
    assert_eq!((again.number, served(&again)), (showing.number, outside));
    assert_eq!(pins(&col), (Some(outside), Some(outside)));

    // A pending survey is reported, and the reads still mark nothing.
    let review = grade_shown(&mut col, &again, Rating::Good)?;
    assert_eq!(review, newest_review(&col, outside));
    let row = store.row(showing.number)?.unwrap();
    let pins_now = pins(&col);
    assert_eq!(study_counts(&mut col)?.new_count, 4);
    assert_eq!(listed(&preview(&mut col, DeckId(0), 1)?), vec![new[0]]);
    assert_eq!(listed(&preview(&mut col, DeckId(0), 5)?), new);
    let status_now = status(&mut col, DeckId(1))?;
    let waiting = status_now.waiting.unwrap();
    assert_eq!(
        (
            waiting.number,
            CardId(waiting.card_id),
            waiting.review_id,
            waiting.button(),
            waiting.survey_plan.as_str(),
        ),
        (showing.number, outside, review.0, Rating::Good, "plan")
    );
    assert_eq!(status_now.open_number, 0);
    assert_eq!(pins(&col), pins_now);
    assert_eq!(store.row(showing.number)?.unwrap(), row);
    assert_eq!(expect_waiting(current(&mut col)?), waiting);

    // Waiting is global: on another deck, CurrentShowing and ShowingStatus
    // give it too, and it is still waiting back on its own.
    let other = DeckAdder::new("other").add(&mut col);
    CardAdder::new().deck(other.id).add(&mut col);
    col.set_current_deck(other.id)?;
    assert_eq!(expect_waiting(current(&mut col)?), waiting);
    assert_eq!(status(&mut col, other.id)?.waiting, Some(waiting.clone()));
    assert_eq!(status(&mut col, DeckId(0))?.waiting, Some(waiting.clone()));
    col.set_current_deck(DeckId(1))?;
    assert_eq!(store.row(showing.number)?.unwrap(), row);
    assert_eq!(expect_waiting(current(&mut col)?), waiting);
    Ok(())
}

/// Test 18, another deck: a preview builds that deck's queue on the side.
/// With the runtime loaded, deck_queue first installs that deck's RWKV
/// scores, which drops the live queue; the scores are installed by hand
/// here, as the runtime cannot be loaded from this module.
#[test]
fn previewing_another_deck_keeps_the_showing() -> Result<()> {
    let (mut col, _dir) = open_with_store("preview-other");
    new_cards(&mut col, 3);
    let other = DeckAdder::new("other")
        .with_config(|config| config.inner.rwkv_review_instant_order_enabled = true)
        .add(&mut col);
    let theirs: Vec<CardId> = (0..4)
        .map(|_| {
            CardAdder::new()
                .deck(other.id)
                .due_dates(["0"])
                .add(&mut col)[0]
                .id
        })
        .collect();
    let showing = expect_showing(current(&mut col)?);
    let card = served(&showing);
    let store = col.showing_store().unwrap();
    let row = store.row(showing.number)?.unwrap();
    let shown = col.state.shown_card;

    col.set_rwkv_review_queue_score_entries(
        other.id,
        theirs
            .iter()
            .map(|&card_id| (card_id, RwkvReviewQueueScoreEntry::new(0.5)))
            .collect(),
    )?;
    assert!(col.state.card_queues.is_none());
    let previewed = preview(&mut col, other.id, 3)?;
    assert_eq!(previewed.cards.len(), 3);
    assert!(listed(&previewed)
        .iter()
        .all(|card_id| theirs.contains(card_id)));
    assert_eq!(col.get_current_deck_id(), DeckId(1));
    assert_eq!(col.state.shown_card, shown);
    assert_eq!(store.row(showing.number)?.unwrap(), row);

    // The next showing call draws the same card again.
    let again = expect_showing(current(&mut col)?);
    assert_eq!((again.number, served(&again)), (showing.number, card));
    assert_eq!(pins(&col), (Some(card), Some(card)));
    Ok(())
}

/// Test 19: cards picked by id are served whatever Kuma's queue holds; a card
/// from outside the pool is graded, and Kuma's queue is dropped. A pick that
/// fails the checks gives way to Kuma's card.
#[test]
fn delivered_by_id() -> Result<()> {
    let (mut col, _dir) = open_with_store("by-id");
    stable_day(&mut col);
    let new = new_cards(&mut col, 2);
    let store = col.showing_store().unwrap();

    // A card due in seven days is outside the pool, and served.
    let future = CardAdder::new().due_dates(["7"]).add(&mut col)[0].id;
    pick_next(&mut col, future, false);
    let showing = expect_showing(current(&mut col)?);
    assert_eq!(served(&showing), future);
    assert!(showing.outside_pool);
    let queued = &showing.queued.as_ref().unwrap().cards[0];
    assert_eq!(queued.queue(), Queue::Review);
    assert_eq!(
        queued.states.clone().unwrap(),
        col.get_scheduling_states(future)?.into()
    );
    let row = store.row(showing.number)?.unwrap();
    assert_eq!(
        (row.origin, row.kind, reason(&store, showing.number)),
        (
            Origin::Outside,
            QueueEntryKind::Review,
            "forced".to_string()
        )
    );
    assert_eq!(pins(&col), (Some(future), Some(future)));
    let again = expect_showing(current(&mut col)?);
    assert_eq!(again, showing);

    // Graded, and the queue is gone.
    let review = grade_shown(&mut col, &again, Rating::Good)?;
    assert_eq!(review, newest_review(&col, future));
    assert!(col.state.card_queues.is_none());
    let row = store.row(showing.number)?.unwrap();
    assert_eq!(
        (row.state, row.review_id),
        (RowState::Waiting, Some(review))
    );
    assert_eq!(
        finish(&mut col, showing.number, vec![])?.state(),
        pb::ShowingState::Finished
    );

    // A learning card beyond the learn-ahead limit is served as LEARNING:
    // learn-ahead off, a step of one minute, the rollover far away.
    col.set_learn_ahead_secs(0)?;
    col.set_default_learn_steps(vec![1.0]);
    col.clear_study_queues();
    let learning = new[1];
    let states = col.get_scheduling_states(learning)?;
    let _ = SchedulerService::answer_card(
        &mut col,
        anki_proto::scheduler::CardAnswer {
            card_id: learning.0,
            current_state: Some(states.current.into()),
            new_state: Some(states.again.into()),
            rating: Rating::Again as i32,
            answered_at_millis: TimestampMillis::now().0,
            milliseconds_taken: 4_000,
            ..Default::default()
        },
    )?;
    let card = col.storage.get_card(learning)?.unwrap();
    assert_eq!(card.queue, CardQueue::Learn);
    assert!(card.due as i64 > TimestampSecs::now().0 + col.learn_ahead_secs() as i64);
    pick_next(&mut col, learning, false);
    let showing = expect_showing(current(&mut col)?);
    assert_eq!(served(&showing), learning);
    assert_eq!(
        showing.queued.as_ref().unwrap().cards[0].queue(),
        Queue::Learning
    );
    assert!(showing.outside_pool);
    assert_eq!(
        end(&mut col, showing.number, pb::EndReason::Left, "")?,
        pb::ShowingState::Ended
    );

    // A buried card picked by id is journaled, and Kuma's card is issued.
    col.bury_or_suspend_cards(&[future], BuryOrSuspendMode::BuryUser)?;
    pick_next(&mut col, future, false);
    let showing = expect_showing(current(&mut col)?);
    assert_eq!((served(&showing), showing.outside_pool), (new[0], false));
    assert_eq!(reason(&store, showing.number), "next");
    assert_eq!(
        journal(&store).last().unwrap(),
        &(
            "fallback".to_string(),
            "pick_failed".to_string(),
            None,
            Some(future.0),
            "buried".to_string()
        )
    );
    assert_eq!(current_rows(&store), 1);
    Ok(())
}

/// A pool pick that fails the card checks: our rule disagrees with Kuma's
/// queue (here its top card moved to another deck behind the queue's back,
/// its mtime kept). The card is served unnumbered, as Kuma gives it, with
/// error/check_mismatch journaled at each call, and no showing is stored, so
/// that it cannot loop.
#[test]
fn a_pool_pick_that_fails_the_checks_is_unnumbered() -> Result<()> {
    let (mut col, _dir) = open_with_store("mismatch");
    let new = new_cards(&mut col, 2);
    let other = DeckAdder::new("other").add(&mut col);
    age_cards(&mut col);
    let store = col.showing_store().unwrap();
    let first = expect_showing(current(&mut col)?);
    assert_eq!(served(&first), new[0]);
    assert_eq!(
        end(&mut col, first.number, pb::EndReason::Left, "")?,
        pb::ShowingState::Ended
    );
    col.storage.db.execute(
        "UPDATE cards SET did = ?1 WHERE id = ?2",
        params![other.id, new[0]],
    )?;
    for calls in 1..=2 {
        let unnumbered = expect_showing(current(&mut col)?);
        assert_eq!((unnumbered.number, served(&unnumbered)), (0, new[0]));
        let lines = journal(&store);
        assert_eq!(lines.len(), calls);
        assert_eq!(
            lines.last().unwrap(),
            &(
                "error".to_string(),
                "check_mismatch".to_string(),
                None,
                Some(new[0].0),
                "out_of_tree".to_string()
            )
        );
    }
    assert_eq!(count(&lock(&store.conn), "showing"), 1);
    assert_eq!(current_rows(&store), 0);
    Ok(())
}

/// The kinds of queue rebuild of test 21.
#[derive(Debug, Clone, Copy)]
enum Rebuild {
    ClearStudyQueues,
    ConfigUpdate,
    InvalidateRwkvReviewQueue,
    OneCardFetchAfterReordering,
    DeckAwayAndBack,
    OtherDeckQueue,
    PreservingAnotherCard,
    DayRollover,
    AsBuilder,
}

const REBUILDS: [Rebuild; 9] = [
    Rebuild::ClearStudyQueues,
    Rebuild::ConfigUpdate,
    Rebuild::InvalidateRwkvReviewQueue,
    Rebuild::OneCardFetchAfterReordering,
    Rebuild::DeckAwayAndBack,
    Rebuild::OtherDeckQueue,
    Rebuild::PreservingAnotherCard,
    Rebuild::DayRollover,
    Rebuild::AsBuilder,
];

/// A collection with four new cards in the default deck and one in `other`,
/// for test 21.
fn rebuild_collection() -> (Collection, TempDir, Vec<CardId>, DeckId) {
    let (mut col, dir) = open_with_store("rebuild");
    let new = new_cards(&mut col, 4);
    let other = DeckAdder::new("other").add(&mut col);
    CardAdder::new().deck(other.id).add(&mut col);
    age_cards(&mut col);
    (col, dir, new, other.id)
}

/// Rebuilds Kuma's queue in one of the ways of test 21.
fn rebuild_queue(
    mut col: Collection,
    rebuild: Rebuild,
    new: &[CardId],
    other: DeckId,
) -> Result<Collection> {
    match rebuild {
        Rebuild::ClearStudyQueues => col.clear_study_queues(),
        Rebuild::ConfigUpdate => {
            let mut preset = col.get_deck_config(DeckConfigId(1), false)?.unwrap();
            preset.inner.new_per_day = 50;
            col.transact(Op::UpdateDeckConfig, |col| {
                col.add_or_update_deck_config(&mut preset)
            })?;
        }
        Rebuild::InvalidateRwkvReviewQueue => col.invalidate_rwkv_review_queue(),
        Rebuild::OneCardFetchAfterReordering => {
            col.sort_cards(&[new[3]], 0, 1, NewCardDueOrder::Preserve, false)?;
            col.get_queued_cards(1, false, false)?;
        }
        Rebuild::DeckAwayAndBack => {
            col.set_current_deck(other)?;
            col.set_current_deck(DeckId(1))?;
        }
        Rebuild::OtherDeckQueue => {
            col.deck_queue(other)?;
        }
        Rebuild::PreservingAnotherCard => {
            col.rebuild_queued_cards_preserving_current_card(new[1])?;
            assert_eq!(pins(&col).1, Some(new[1]));
        }
        Rebuild::DayRollover => {
            let crt = col.storage.creation_stamp()?;
            col.set_creation_stamp(TimestampSecs(crt.0 - 86_400))?;
        }
        Rebuild::AsBuilder => return Ok(full_sync(col, None)),
    }
    Ok(col)
}

/// Test 21, an open showing: after every kind of rebuild, it comes back
/// with its number, its card and both pins, and it can be graded. Its card
/// is not Kuma's first, so that only the redraw (the day check, the pin,
/// the build) keeps it first in a queue the redraw builds again: there, its
/// answer pops it from the top, and Kuma keeps the queue.
#[test]
fn every_rebuild_keeps_an_open_showing() -> Result<()> {
    for rebuild in REBUILDS {
        let (mut col, _dir, new, other) = rebuild_collection();
        pick_next(&mut col, new[2], false);
        let showing = expect_showing(current(&mut col)?);
        assert_eq!(
            (served(&showing), showing.outside_pool),
            (new[2], false),
            "{rebuild:?}"
        );

        let mut col = rebuild_queue(col, rebuild, &new, other)?;
        if matches!(
            rebuild,
            Rebuild::ClearStudyQueues
                | Rebuild::ConfigUpdate
                | Rebuild::InvalidateRwkvReviewQueue
                | Rebuild::DeckAwayAndBack
                | Rebuild::AsBuilder
        ) {
            assert!(col.state.card_queues.is_none(), "{rebuild:?}");
        }
        let built_again = matches!(
            rebuild,
            Rebuild::ClearStudyQueues
                | Rebuild::ConfigUpdate
                | Rebuild::InvalidateRwkvReviewQueue
                | Rebuild::DeckAwayAndBack
                | Rebuild::DayRollover
                | Rebuild::AsBuilder
        );

        let again = expect_showing(current(&mut col)?);
        assert_eq!(
            (again.number, served(&again)),
            (showing.number, new[2]),
            "{rebuild:?}"
        );
        assert_eq!(pins(&col), (Some(new[2]), Some(new[2])), "{rebuild:?}");
        if built_again {
            // A fetch of two cards marks none.
            let top = listed(&col.get_queued_cards(2, false, true)?.into());
            assert_eq!(top.first(), Some(&new[2]), "{rebuild:?}");
        }
        let store = col.showing_store().unwrap();
        assert_eq!(count(&lock(&store.conn), "showing"), 1, "{rebuild:?}");
        let review = grade_shown(&mut col, &again, Rating::Good)
            .unwrap_or_else(|err| panic!("{rebuild:?}: {err:?}"));
        assert_eq!(
            store.row(showing.number)?.unwrap().review_id,
            Some(review),
            "{rebuild:?}"
        );
        if built_again {
            assert!(col.state.card_queues.is_some(), "{rebuild:?}");
        }
    }
    Ok(())
}

/// Test 21, a pending survey: after every kind of rebuild, CurrentShowing
/// gives the waiting showing again, and once its survey is finished the next
/// showing is issued.
#[test]
fn every_rebuild_keeps_a_pending_survey() -> Result<()> {
    for rebuild in REBUILDS {
        let (mut col, _dir, new, other) = rebuild_collection();
        let showing = expect_showing(current(&mut col)?);
        let review = grade_shown(&mut col, &showing, Rating::Good)?;
        let waiting = expect_waiting(current(&mut col)?);
        assert_eq!(
            (waiting.number, waiting.review_id),
            (showing.number, review.0)
        );

        let mut col = rebuild_queue(col, rebuild, &new, other)?;
        assert_eq!(expect_waiting(current(&mut col)?), waiting, "{rebuild:?}");
        assert_eq!(
            finish(&mut col, showing.number, vec![])?.state(),
            pb::ShowingState::Finished,
            "{rebuild:?}"
        );
        let next = expect_showing(current(&mut col)?);
        assert_eq!(next.number, showing.number + 1, "{rebuild:?}");
        assert_ne!(served(&next), new[0], "{rebuild:?}");
        let store = col.showing_store().unwrap();
        assert_eq!(current_rows(&store), 1, "{rebuild:?}");
    }
    Ok(())
}

/// Decision C: the app ends the showing, then suspends its card. A
/// suspension it does not announce is found at the next check.
#[test]
fn end_showing_suspend() -> Result<()> {
    let (mut col, _dir) = open_with_store("end");
    let new = new_cards(&mut col, 3);
    let store = col.showing_store().unwrap();
    let first = expect_showing(current(&mut col)?);
    assert_eq!((first.number, served(&first)), (1, new[0]));

    assert_eq!(
        end(&mut col, 1, pb::EndReason::Suspended, "too easy")?,
        pb::ShowingState::Ended
    );
    assert_eq!(ending(&store, 1), "ended/suspended/too easy");
    assert_eq!(pins(&col), (None, None));
    col.bury_or_suspend_cards(&[new[0]], BuryOrSuspendMode::Suspend)?;
    let second = expect_showing(current(&mut col)?);
    assert_eq!((second.number, served(&second)), (2, new[1]));

    // Ending it again changes nothing, and keeps its note.
    assert_eq!(
        end(&mut col, 1, pb::EndReason::Left, "again")?,
        pb::ShowingState::Ended
    );
    assert_eq!(ending(&store, 1), "ended/suspended/too easy");

    // An unannounced suspension.
    col.bury_or_suspend_cards(&[new[1]], BuryOrSuspendMode::Suspend)?;
    let third = expect_showing(current(&mut col)?);
    assert_eq!((third.number, served(&third)), (3, new[2]));
    assert_eq!(ending(&store, 2), "ended/suspended/");
    // A final showing without a note gets one.
    assert_eq!(
        end(&mut col, 2, pb::EndReason::Other, "found later")?,
        pb::ShowingState::Ended
    );
    assert_eq!(ending(&store, 2), "ended/suspended/found later");

    // Number 0 and unknown numbers: nothing to end.
    for number in [0, 99] {
        assert_eq!(
            end(&mut col, number, pb::EndReason::Left, "")?,
            pb::ShowingState::NotFound
        );
    }

    // A waiting showing is refused: its sheet ends through FinishSurvey.
    grade_shown(&mut col, &third, Rating::Good)?;
    let err = end(&mut col, 3, pb::EndReason::Left, "").unwrap_err();
    assert_eq!(refusal(&err), "showing: pending_survey");
    assert_eq!(store.row(3)?.unwrap().state, RowState::Waiting);
    assert_eq!(
        journal(&store).last().unwrap(),
        &(
            "refusal".to_string(),
            "pending_survey".to_string(),
            Some(3),
            Some(new[2].0),
            String::new()
        )
    );
    assert_eq!(current_rows(&store), 1);
    Ok(())
}

/// An open showing ends, with the reason of the check its card fails, and
/// the next one is issued.
#[test]
fn an_open_showing_ends_when_a_check_fails() -> Result<()> {
    for expected in [
        "deck_changed",
        "out_of_tree",
        "deleted",
        "buried",
        "suspended",
        "card_changed",
    ] {
        let (mut col, _dir) = open_with_store("check");
        let new = new_cards(&mut col, 2);
        let other = DeckAdder::new("other").add(&mut col);
        let theirs = CardAdder::new().deck(other.id).add(&mut col)[0].id;
        age_cards(&mut col);
        let first = expect_showing(current(&mut col)?);
        let card = served(&first);
        match expected {
            "deck_changed" => {
                col.set_current_deck(other.id)?;
            }
            "out_of_tree" => {
                col.set_deck(&[card], other.id)?;
            }
            "deleted" => {
                let note_id = col.storage.get_card(card)?.unwrap().note_id;
                col.remove_notes(&[note_id])?;
            }
            "buried" => {
                col.bury_or_suspend_cards(&[card], BuryOrSuspendMode::BuryUser)?;
            }
            "suspended" => {
                col.bury_or_suspend_cards(&[card], BuryOrSuspendMode::Suspend)?;
            }
            _ => {
                col.set_due_date(&[card], "0", None)?;
            }
        }
        let next = expect_showing(current(&mut col)?);
        let store = col.showing_store().unwrap();
        assert_eq!(ending(&store, 1), format!("ended/{expected}/"));
        assert_eq!(next.number, 2, "{expected}");
        let (next_cards, root) = match expected {
            "deck_changed" => (vec![theirs], other.id),
            // Changed, the card can come back under a new number.
            "card_changed" => (vec![new[1], card], DeckId(1)),
            _ => (vec![new[1]], DeckId(1)),
        };
        assert!(next_cards.contains(&served(&next)), "{expected}");
        assert_eq!(store.row(2)?.unwrap().root_deck_id, root, "{expected}");
        assert_eq!(pins(&col).0, Some(served(&next)), "{expected}");
        assert_eq!(current_rows(&store), 1);
    }
    Ok(())
}

/// A waiting showing stands while its review is in the log, or, helped,
/// while its card exists; otherwise it is lost, and the next one issued.
#[test]
fn a_waiting_showing_without_its_review_is_lost() -> Result<()> {
    let (mut col, _dir) = open_with_store("lost");
    let new = new_cards(&mut col, 3);
    let store = col.showing_store().unwrap();
    let graded = expect_showing(current(&mut col)?);
    let review = grade_shown(&mut col, &graded, Rating::Good)?;
    assert_eq!(review, newest_review(&col, new[0]));
    assert!(matches!(
        current(&mut col)?.value,
        Some(Value::Waiting(waiting)) if waiting.review_id == review.0
    ));

    // The review leaves the log (by hand here; a restored backup does it).
    col.storage
        .db
        .execute("DELETE FROM revlog WHERE id = ?1", [review])?;
    let helped = new[2];
    pick_next(&mut col, helped, true);
    let next = expect_showing(current(&mut col)?);
    assert_eq!((next.number, served(&next), next.helped), (2, helped, true));
    assert_eq!(store.row(1)?.unwrap().state, RowState::Lost);
    assert_eq!(
        journal(&store).last().unwrap(),
        &(
            "lost".to_string(),
            "review_gone".to_string(),
            Some(1),
            Some(new[0].0),
            String::new()
        )
    );

    // A helped pass has no review: it stands while its card exists.
    assert_eq!(
        pass_helped(&mut col, 2, Rating::Good)?,
        pb::ShowingState::Waiting
    );
    assert!(matches!(
        current(&mut col)?.value,
        Some(Value::Waiting(waiting)) if waiting.helped && waiting.review_id == 0
    ));
    let note_id = col.storage.get_card(helped)?.unwrap().note_id;
    col.remove_notes(&[note_id])?;
    let next = expect_showing(current(&mut col)?);
    assert_eq!(next.number, 3);
    assert_eq!(store.row(2)?.unwrap().state, RowState::Lost);
    assert_eq!(journal(&store).last().unwrap().1, "card_gone");
    assert_eq!(current_rows(&store), 1);

    // A lost showing's survey still keeps its events, and it stays lost.
    let response = finish(&mut col, 1, vec![event("lost", "{}")])?;
    assert_eq!(
        (response.state(), response.finished_at_millis),
        (pb::ShowingState::Lost, 0)
    );
    assert_eq!(count(&lock(&store.conn), "event"), 1);
    assert_eq!(store.row(1)?.unwrap().state, RowState::Lost);
    Ok(())
}

/// A suspended card that Kuma's pool serves (its preset includes suspended
/// cards in the learnable pool) passes the checks, as Kuma's answer accepts
/// it: issued and drawn again as NEW, as the builder gathers it, also when
/// picked by id. Once the preset leaves it out, the check ends its showing.
#[test]
fn a_suspended_card_of_the_pool_is_issued_and_drawn_again() -> Result<()> {
    let (mut col, _dir) = open_with_store("suspended-pool");
    let card = CardAdder::new().add(&mut col).pop().unwrap();
    let mut preset = suspend_in_pool(&mut col, &[card.id], 1)?;

    let showing = expect_showing(current(&mut col)?);
    assert_eq!((served(&showing), showing.outside_pool), (card.id, false));
    let queued = &showing.queued.as_ref().unwrap().cards[0];
    assert_eq!(queued.queue(), Queue::New);
    assert_eq!(
        queued.card.as_ref().unwrap().queue,
        CardQueue::Suspended as i32
    );
    assert_eq!(expect_showing(current(&mut col)?), showing);
    let store = col.showing_store().unwrap();
    assert_eq!(
        store.row(showing.number)?.unwrap().kind,
        QueueEntryKind::New
    );
    assert_eq!(
        end(&mut col, showing.number, pb::EndReason::Left, "")?,
        pb::ShowingState::Ended
    );

    pick_next(&mut col, card.id, false);
    let by_id = expect_showing(current(&mut col)?);
    assert_eq!((served(&by_id), by_id.outside_pool), (card.id, false));
    assert_eq!(by_id.queued.as_ref().unwrap().cards[0].queue(), Queue::New);

    preset.inner.include_suspended_cards_in_learnable_pool = false;
    col.transact(Op::UpdateDeckConfig, |col| {
        col.add_or_update_deck_config(&mut preset)
    })?;
    assert!(matches!(current(&mut col)?.value, Some(Value::Done(_))));
    assert_eq!(ending(&store, by_id.number), "ended/suspended/");
    assert_eq!(current_rows(&store), 0);
    Ok(())
}

/// The setup of queue/builder/suspended_tests.rs: `cards` become suspended
/// review cards (interval 17, due in 12 days, 8 reviews), and the default
/// preset puts suspended cards in the learnable pool, `new_per_day` of them a
/// day. Returns the preset.
fn suspend_in_pool(col: &mut Collection, cards: &[CardId], new_per_day: u32) -> Result<DeckConfig> {
    let today = col.timing_today()?.days_elapsed as i32;
    for &card_id in cards {
        let mut card = col.storage.get_card(card_id)?.unwrap();
        card.queue = CardQueue::Suspended;
        card.ctype = CardType::Review;
        card.interval = 17;
        card.due = today + 12;
        card.reps = 8;
        col.storage.update_card(&card)?;
    }
    let mut preset = col.get_deck_config(DeckConfigId(1), false)?.unwrap();
    preset.inner.include_suspended_cards_in_learnable_pool = true;
    preset.inner.new_per_day = new_per_day;
    col.transact(Op::UpdateDeckConfig, |col| {
        col.add_or_update_deck_config(&mut preset)
    })?;
    Ok(preset)
}

// Grade, helped pass and survey.

/// Twin collections from one file, so that their note, card and review ids
/// are the same: the first with its store, the second Kuma alone.
fn twin(col: Collection, dir: &TempDir) -> (Collection, Collection) {
    let path = col.col_path.clone();
    col.close(None).unwrap();
    let copy = dir.path().join("twin.anki2");
    std::fs::copy(&path, &copy).unwrap();
    let mut showings = CollectionBuilder::new(&path)
        .with_desktop_media_paths()
        .build()
        .unwrap();
    open_store_at(&mut showings, &store_path(dir)).unwrap();
    let kuma = CollectionBuilder::new(&copy)
        .with_desktop_media_paths()
        .build()
        .unwrap();
    (showings, kuma)
}

/// Waits for the next second if this one is nearly over, so that a pair of
/// fetches and answers on twin collections reads one second from the clock
/// (an answer's learning due and a card's elapsed time come from it).
fn same_second() {
    let into = TimestampMillis::now().0.rem_euclid(1000);
    if into > 700 {
        std::thread::sleep(std::time::Duration::from_millis((1010 - into) as u64));
    }
}

/// Custom data without the receipt, as serde_json writes it; "" for none.
fn without_receipt(data: &str) -> String {
    match serde_json::from_str::<serde_json::Value>(data) {
        Ok(serde_json::Value::Object(mut object)) => {
            object.remove("sh");
            if object.is_empty() {
                String::new()
            } else {
                serde_json::to_string(&object).unwrap()
            }
        }
        _ => data.to_string(),
    }
}

/// Two fetches of twin collections deliver the same: the same cards, states,
/// contexts and counts, the cards' mtime and receipt aside, and a learning
/// card's due time within a second.
fn assert_same_queued(
    a: &anki_proto::scheduler::QueuedCards,
    b: &anki_proto::scheduler::QueuedCards,
    step: usize,
) {
    let (mut a, mut b) = (a.clone(), b.clone());
    assert_eq!(a.cards.len(), b.cards.len(), "step {step}");
    for (queued_a, queued_b) in a.cards.iter_mut().zip(b.cards.iter_mut()) {
        let (card_a, card_b) = (
            queued_a.card.as_mut().unwrap(),
            queued_b.card.as_mut().unwrap(),
        );
        for card in [&mut *card_a, &mut *card_b] {
            card.mtime_secs = 0;
            card.custom_data = without_receipt(&card.custom_data);
        }
        if card_a.queue == CardQueue::Learn as i32
            && card_b.queue == card_a.queue
            && (card_a.due - card_b.due).abs() <= 1
        {
            card_b.due = card_a.due;
        }
    }
    assert_eq!(a, b, "step {step}");
}

/// A card of twin collections is the same, its mtime and receipt aside, and
/// a learning card's due time within a second.
fn assert_same_card(a: &Card, b: &Card) {
    let (mut a, mut b) = (a.clone(), b.clone());
    for card in [&mut a, &mut b] {
        card.mtime = TimestampSecs(0);
        card.custom_data = without_receipt(&card.custom_data);
    }
    if a.queue == CardQueue::Learn && b.queue == CardQueue::Learn {
        assert!((a.due - b.due).abs() <= 1, "{a:?} {b:?}");
        b.due = a.due;
    }
    assert_eq!(a, b);
}

/// After the same answer on twin collections: the same card, the same
/// reviews of it in full, ids included, and the same tags on its note.
fn assert_same_answer(a: &Collection, b: &Collection, card_id: CardId) {
    let card_a = a.storage.get_card(card_id).unwrap().unwrap();
    let card_b = b.storage.get_card(card_id).unwrap().unwrap();
    assert_same_card(&card_a, &card_b);
    assert_eq!(
        a.storage.get_revlog_entries_for_card(card_id).unwrap(),
        b.storage.get_revlog_entries_for_card(card_id).unwrap()
    );
    assert_eq!(
        a.storage.get_note(card_a.note_id).unwrap().unwrap().tags,
        b.storage.get_note(card_b.note_id).unwrap().unwrap().tags
    );
}

#[test]
fn the_receipt_fits_or_is_stripped() {
    assert_eq!(with_receipt("", 7), Receipt::Merged(r#"{"sh":7}"#.into()));
    assert_eq!(with_receipt("{}", 7), Receipt::Merged(r#"{"sh":7}"#.into()));
    // The script's data is kept, in serde_json's order, and an older receipt
    // is replaced.
    assert_eq!(
        with_receipt(r#"{"x": 1, "sh": 3}"#, 12),
        Receipt::Merged(r#"{"sh":12,"x":1}"#.into())
    );
    // 95 bytes: no room.
    let data = format!(r#"{{"x":"{}"}}"#, "a".repeat(87));
    assert_eq!(data.len(), 95);
    assert_eq!(with_receipt(&data, 7), Receipt::Stripped(data.clone()));
    // An older receipt in 100 bytes: replaced by a number as long, stripped
    // for a longer one.
    let old = format!(r#"{{"sh":5,"x":"{}"}}"#, "b".repeat(85));
    assert_eq!(old.len(), 100);
    assert_eq!(
        with_receipt(&old, 6),
        Receipt::Merged(old.replace("5", "6"))
    );
    assert_eq!(
        with_receipt(&old, 10),
        Receipt::Stripped(format!(r#"{{"x":"{}"}}"#, "b".repeat(85)))
    );
    // Not an object, or no room even without the receipt: left as it is.
    let long = format!(r#"{{"x":"{}"}}"#, "c".repeat(100));
    for base in [
        "[1]",
        "null",
        "not json",
        r#"{"long_key_9":1}"#,
        long.as_str(),
    ] {
        assert_eq!(with_receipt(base, 7), Receipt::Untouched, "{base}");
    }
}

/// Test 2: a grade saves Kuma's answer once, with the receipt in the card.
/// The call returns the new review's id, and the showing waits for its
/// survey. On an id collision, Kuma saves the review under max + 1, and the
/// showing gets that id.
#[test]
fn grade_once() -> Result<()> {
    let (mut col, _dir) = open_with_store("grade");
    let new = new_cards(&mut col, 2);
    let store = col.showing_store().unwrap();
    let showing = expect_showing(current(&mut col)?);
    assert_eq!(served(&showing), new[0]);
    let answer = answer_to(&showing, Rating::Good);
    let graded = grade(&mut col, showing.number, answer.clone())?;

    let reviews = col.storage.get_revlog_entries_for_card(new[0])?;
    assert_eq!(reviews.len(), 1);
    assert_eq!(graded.id, reviews[0].id.0);
    assert_eq!(graded.id, answer.answered_at_millis);
    assert!(graded.changes.unwrap().card);
    let card = col.storage.get_card(new[0])?.unwrap();
    assert_eq!(card.custom_data, format!(r#"{{"sh":{}}}"#, showing.number));
    assert_eq!(card.reps, 1);
    assert_eq!(col.can_undo(), Some(&Op::AnswerCard));
    let row = store.row(showing.number)?.unwrap();
    assert_eq!(
        (row.state, row.review_id, row.receipt, row.grade_started),
        (
            RowState::Waiting,
            Some(RevlogId(graded.id)),
            Some(true),
            None
        )
    );
    assert_eq!(
        (
            row.button,
            row.answer_ms,
            row.answered_at,
            row.survey_plan.as_deref()
        ),
        (
            Some(Rating::Good as i32),
            Some(4_000),
            Some(TimestampMillis(answer.answered_at_millis)),
            Some("plan")
        )
    );

    // Asked again: the showing waits for its survey.
    let waiting = expect_waiting(current(&mut col)?);
    assert_eq!(
        (
            waiting.number,
            CardId(waiting.card_id),
            waiting.review_id,
            waiting.button(),
            waiting.milliseconds_taken,
            waiting.answered_at_millis,
        ),
        (
            showing.number,
            new[0],
            graded.id,
            Rating::Good,
            4_000,
            answer.answered_at_millis
        )
    );
    assert_eq!(
        (waiting.survey_plan.as_str(), waiting.helped),
        ("plan", false)
    );
    assert!(journal(&store).is_empty());

    // A review already holds the answer's time as its id.
    assert_eq!(
        finish(&mut col, showing.number, vec![])?.state(),
        pb::ShowingState::Finished
    );
    let next = expect_showing(current(&mut col)?);
    assert_eq!(served(&next), new[1]);
    let answer = answer_to(&next, Rating::Good);
    col.storage.add_revlog_entry(
        &RevlogEntry {
            id: RevlogId(answer.answered_at_millis),
            cid: new[0],
            ..Default::default()
        },
        false,
    )?;
    let max: i64 = col
        .storage
        .db
        .query_row("SELECT max(id) FROM revlog", [], |row| row.get(0))?;
    let graded = grade(&mut col, next.number, answer)?;
    assert_eq!(graded.id, max + 1);
    assert_eq!(newest_review(&col, new[1]).0, max + 1);
    assert_eq!(
        store.row(next.number)?.unwrap().review_id,
        Some(RevlogId(max + 1))
    );
    Ok(())
}

/// Test 3: a wrong card, an old or unknown number, another deck and a second
/// grade are refused before Kuma's answer: the review log, the cards and
/// Undo are as they were, and each refusal is one journal line.
#[test]
fn refused_grades_change_nothing() -> Result<()> {
    let (mut col, _dir) = open_with_store("refused");
    let new = new_cards(&mut col, 3);
    let other = DeckAdder::new("other").add(&mut col);
    let store = col.showing_store().unwrap();
    let first = expect_showing(current(&mut col)?);
    assert_eq!(
        end(&mut col, first.number, pb::EndReason::Left, "")?,
        pb::ShowingState::Ended
    );
    let showing = expect_showing(current(&mut col)?);
    assert_eq!((showing.number, served(&showing)), (2, new[0]));

    let refused = |col: &mut Collection, number: u64, answer: &CardAnswer, code: &str| {
        let before = (
            revlog_count(col),
            col.storage.get_all_cards(),
            col.undo_status().last_step,
        );
        let lines = journal(&store).len();
        let err = grade(col, number, answer.clone()).unwrap_err();
        assert_eq!(refusal(&err), format!("showing: {code}"));
        let after = (
            revlog_count(col),
            col.storage.get_all_cards(),
            col.undo_status().last_step,
        );
        assert_eq!(after, before, "{code}");
        let lines_after = journal(&store);
        assert_eq!(lines_after.len(), lines + 1, "{code}");
        assert_eq!(
            lines_after.last().unwrap(),
            &(
                "refusal".to_string(),
                code.to_string(),
                Some(number as i64),
                Some(answer.card_id),
                String::new()
            )
        );
    };
    let answer = answer_to(&showing, Rating::Good);
    let mut wrong = answer.clone();
    wrong.card_id = new[1].0;
    refused(&mut col, showing.number, &wrong, "wrong_card");
    refused(&mut col, first.number, &answer, "stale_number");
    refused(&mut col, 99, &answer, "stale_number");
    col.set_current_deck(other.id)?;
    refused(&mut col, showing.number, &answer, "other_deck");
    col.set_current_deck(DeckId(1))?;

    // Graded once; then refused as a second grade, and an old number while
    // the survey is pending.
    let graded = grade(&mut col, showing.number, answer.clone())?;
    refused(&mut col, showing.number, &answer, "already_graded");
    refused(&mut col, first.number, &answer, "pending_survey");
    assert_eq!(revlog_count(&col), 1);
    assert_eq!(
        store.row(showing.number)?.unwrap().review_id,
        Some(RevlogId(graded.id))
    );
    assert_eq!(
        finish(&mut col, showing.number, vec![])?.state(),
        pb::ShowingState::Finished
    );
    refused(&mut col, showing.number, &answer, "already_graded");
    Ok(())
}

/// A grade whose card no longer passes the checks ends its showing, with the
/// reason, and is refused with it, before Kuma's answer.
#[test]
fn a_grade_of_a_card_that_fails_the_checks_is_refused() -> Result<()> {
    for expected in ["suspended", "card_changed", "deleted"] {
        let (mut col, _dir) = open_with_store("grade-checks");
        let new = new_cards(&mut col, 2);
        age_cards(&mut col);
        let store = col.showing_store().unwrap();
        let showing = expect_showing(current(&mut col)?);
        let answer = answer_to(&showing, Rating::Good);
        match expected {
            "suspended" => {
                col.bury_or_suspend_cards(&[new[0]], BuryOrSuspendMode::Suspend)?;
            }
            "card_changed" => {
                col.set_due_date(&[new[0]], "3", None)?;
            }
            _ => {
                let note_id = col.storage.get_card(new[0])?.unwrap().note_id;
                col.remove_notes(&[note_id])?;
            }
        }
        let reviews = revlog_count(&col);
        let err = grade(&mut col, showing.number, answer).unwrap_err();
        assert_eq!(refusal(&err), format!("showing: {expected}"));
        assert_eq!(ending(&store, showing.number), format!("ended/{expected}/"));
        assert_eq!(revlog_count(&col), reviews, "{expected}");
        assert_eq!(pins(&col), (None, None), "{expected}");
        assert_eq!(current_rows(&store), 0, "{expected}");
        assert_eq!(journal(&store).last().unwrap().1, expected, "{expected}");
    }
    Ok(())
}

/// Test 4: a grade saves what Kuma's own answer saves, also with states a
/// custom scheduling script changed (another interval, data of its own): on
/// twin collections, the same card and the same review, the receipt aside.
#[test]
fn a_grade_equals_a_plain_answer() -> Result<()> {
    let (mut col, dir) = open_fs_test_collection("plain");
    let card_id = CardAdder::new().due_dates(["0"]).add(&mut col)[0].id;
    let (mut a, mut b) = twin(col, &dir);
    same_second();
    let showing = expect_showing(current(&mut a)?);
    let kuma: anki_proto::scheduler::QueuedCards = b.get_queued_cards(1, false, false)?.into();
    assert_same_queued(showing.queued.as_ref().unwrap(), &kuma, 0);
    // As a custom scheduling script: five more days, and data of its own.
    let script = |answer: &mut CardAnswer| -> u32 {
        let new_state = answer.new_state.as_mut().unwrap();
        new_state.custom_data = Some(r#"{"x":1}"#.to_string());
        match &mut new_state.kind {
            Some(scheduling_state::Kind::Normal(scheduling_state::Normal {
                kind: Some(scheduling_state::normal::Kind::Review(review)),
            })) => {
                review.scheduled_days += 5;
                review.scheduled_days
            }
            _ => panic!("Good is not a review"),
        }
    };
    let at = TimestampMillis::now();
    let mut answer = answer_from(showing.queued.as_ref().unwrap(), Rating::Good, at);
    let scheduled_days = script(&mut answer);
    let mut plain = answer_from(&kuma, Rating::Good, at);
    assert_eq!(script(&mut plain), scheduled_days);
    let graded = grade(&mut a, showing.number, answer)?;
    let _ = SchedulerService::answer_card(&mut b, plain)?;

    assert_eq!(graded.id, at.0);
    assert_same_answer(&a, &b, card_id);
    let card = a.storage.get_card(card_id)?.unwrap();
    assert_eq!(card.interval, scheduled_days);
    let data: serde_json::Value = serde_json::from_str(&card.custom_data).unwrap();
    assert_eq!(data, json!({"sh": showing.number, "x": 1}));
    assert_eq!(
        b.storage.get_card(card_id)?.unwrap().custom_data,
        r#"{"x":1}"#
    );
    Ok(())
}

/// Test 5: at a leech, a grade tags and suspends the note's card as Kuma's
/// own answer does (twin collections), and the showing waits for its survey.
#[test]
fn a_grade_at_a_leech_equals_a_plain_answer() -> Result<()> {
    let (mut col, dir) = open_fs_test_collection("leech");
    col.update_default_deck_config(|config| {
        config.leech_action = LeechAction::Suspend as i32;
        config.leech_threshold = 2;
    });
    let card_id = CardAdder::new().due_dates(["0"]).add(&mut col)[0].id;
    let mut card = col.storage.get_card(card_id)?.unwrap();
    card.lapses = 1;
    col.storage.update_card(&card)?;
    let (mut a, mut b) = twin(col, &dir);
    same_second();
    let showing = expect_showing(current(&mut a)?);
    let kuma: anki_proto::scheduler::QueuedCards = b.get_queued_cards(1, false, false)?.into();
    assert_same_queued(showing.queued.as_ref().unwrap(), &kuma, 0);
    let at = TimestampMillis::now();
    let answer = answer_from(showing.queued.as_ref().unwrap(), Rating::Again, at);
    let graded = grade(&mut a, showing.number, answer)?;
    let _ = SchedulerService::answer_card(&mut b, answer_from(&kuma, Rating::Again, at))?;

    assert_eq!(graded.id, at.0);
    assert_same_answer(&a, &b, card_id);
    let card = a.storage.get_card(card_id)?.unwrap();
    assert_eq!(card.queue, CardQueue::Suspended);
    let tags = a.storage.get_note(card.note_id)?.unwrap().tags;
    assert!(tags.iter().any(|tag| tag == "leech"), "{tags:?}");
    // Its card suspended, the showing still waits for its survey.
    assert_eq!(expect_waiting(current(&mut a)?).number, showing.number);
    Ok(())
}

/// Test 7: with no room for the receipt, the grade is saved all the same:
/// the custom data without "sh", the showing waiting with receipt 0, the
/// grade's start and button kept for the lookup, and a journal line. An
/// older receipt that leaves no room for the new number is stripped.
#[test]
fn no_room_for_the_receipt() -> Result<()> {
    let (mut col, _dir) = open_with_store("no-room");
    let new = new_cards(&mut col, 2);
    let store = col.showing_store().unwrap();
    let data = format!(r#"{{"x":"{}"}}"#, "a".repeat(87));
    let showing = expect_showing(current(&mut col)?);
    let mut answer = answer_to(&showing, Rating::Good);
    answer.new_state.as_mut().unwrap().custom_data = Some(data.clone());
    let graded = grade(&mut col, showing.number, answer.clone())?;

    assert_eq!(graded.id, newest_review(&col, new[0]).0);
    assert_eq!(col.storage.get_card(new[0])?.unwrap().custom_data, data);
    let row = store.row(showing.number)?.unwrap();
    assert_eq!(
        (row.state, row.review_id, row.receipt),
        (RowState::Waiting, Some(RevlogId(graded.id)), Some(false))
    );
    assert_eq!(
        (row.grade_started, row.button),
        (
            Some(TimestampMillis(answer.answered_at_millis)),
            Some(Rating::Good as i32)
        )
    );
    assert_eq!(
        journal(&store),
        vec![(
            "limit".to_string(),
            "no_room".to_string(),
            Some(showing.number as i64),
            Some(new[0].0),
            "stripped".to_string()
        )]
    );
    assert_eq!(
        finish(&mut col, showing.number, vec![])?.state(),
        pb::ShowingState::Finished
    );

    // The card holds an older receipt in 100 bytes, which the script gives
    // back whole: number 10 does not fit where 5 did.
    for _ in 0..8 {
        insert_showing(&store, 0, "ended");
    }
    let old = format!(r#"{{"sh":5,"x":"{}"}}"#, "b".repeat(85));
    let mut card = col.storage.get_card(new[1])?.unwrap();
    card.custom_data = old.clone();
    col.storage.update_card(&card)?;
    let showing = expect_showing(current(&mut col)?);
    assert_eq!((showing.number, served(&showing)), (10, new[1]));
    let mut answer = answer_to(&showing, Rating::Good);
    answer.new_state.as_mut().unwrap().custom_data = Some(old);
    let graded = grade(&mut col, showing.number, answer)?;
    assert_eq!(graded.id, newest_review(&col, new[1]).0);
    assert_eq!(
        col.storage.get_card(new[1])?.unwrap().custom_data,
        format!(r#"{{"x":"{}"}}"#, "b".repeat(85))
    );
    let row = store.row(showing.number)?.unwrap();
    assert_eq!((row.state, row.receipt), (RowState::Waiting, Some(false)));
    Ok(())
}

/// Test 10: a process killed after a grade started, before Kuma's answer
/// (BeforeAnswer): the showing is open, the card and the review log as they
/// were. When Kuma refuses a grade (a stale current state, with 95 bytes of
/// data), what the grade's start wrote goes, so that a later plain answer of
/// the card is not credited to the showing: it ends as card_changed.
#[test]
fn a_grade_started_and_not_saved() -> Result<()> {
    let (mut col, _dir) = open_with_store("not-saved");
    let new = new_cards(&mut col, 2);
    age_cards(&mut col);
    let store = col.showing_store().unwrap();
    let showing = expect_showing(current(&mut col)?);
    let card = col.storage.get_card(new[0])?.unwrap();
    lock(&store.session).failpoint = Some(Failpoint::BeforeAnswer);
    let err = grade(&mut col, showing.number, answer_to(&showing, Rating::Good)).unwrap_err();
    assert_eq!(refusal(&err), "showing: failpoint before_answer");
    assert_eq!(store.row(showing.number)?.unwrap().state, RowState::Open);
    assert_eq!(col.storage.get_card(new[0])?.unwrap(), card);
    assert_eq!(revlog_count(&col), 0);
    let again = expect_showing(current(&mut col)?);
    assert_eq!(again.number, showing.number);

    // Kuma refuses the answer: its current state is stale.
    let mut answer = answer_to(&again, Rating::Good);
    answer.current_state = answer.new_state.clone();
    answer.new_state.as_mut().unwrap().custom_data =
        Some(format!(r#"{{"x":"{}"}}"#, "a".repeat(87)));
    let err = grade(&mut col, again.number, answer).unwrap_err();
    assert!(refusal(&err).starts_with("card was modified"), "{err:?}");
    let row = store.row(again.number)?.unwrap();
    assert_eq!(
        (row.state, row.grade_started, row.button, row.receipt),
        (RowState::Open, None, None, None)
    );
    let codes: Vec<_> = journal(&store)
        .into_iter()
        .map(|(kind, code, ..)| format!("{kind}/{code}"))
        .collect();
    assert_eq!(codes, vec!["limit/no_room", "error/answer_failed"]);
    assert_eq!(col.storage.get_card(new[0])?.unwrap(), card);
    assert_eq!(revlog_count(&col), 0);

    // A plain answer of the card (number 0), then the next read: the
    // showing ends, not credited with that answer.
    let fetched: anki_proto::scheduler::QueuedCards = col.get_queued_cards(1, false, false)?.into();
    assert_eq!(listed(&fetched), vec![new[0]]);
    let plain = grade(
        &mut col,
        0,
        answer_from(&fetched, Rating::Good, TimestampMillis::now()),
    )?;
    assert_eq!(plain.id, newest_review(&col, new[0]).0);
    let next = expect_showing(current(&mut col)?);
    assert_eq!(next.number, showing.number + 1);
    assert_eq!(ending(&store, showing.number), "ended/card_changed/");
    Ok(())
}

/// Test 10, with no room for the receipt and a restart: the process is
/// killed once the grade's start and button are stored, before Kuma's answer
/// (BeforeAnswer). At the restart, reconcile finds no answer and the card as
/// it was: the grade never reached Kuma, so what its start wrote goes
/// (recovery/not_saved), and the same number is drawn again. A later answer
/// of the card by another path, with the same button, is then not credited
/// to the showing, which ends as card_changed.
#[test]
fn a_grade_started_and_not_saved_through_a_restart() -> Result<()> {
    let (mut col, dir) = open_with_store("not-saved-restart");
    let new = new_cards(&mut col, 2);
    age_cards(&mut col);
    let store = col.showing_store().unwrap();
    let showing = expect_showing(current(&mut col)?);
    let card = col.storage.get_card(new[0])?.unwrap();
    let mut answer = answer_to(&showing, Rating::Good);
    answer.new_state.as_mut().unwrap().custom_data = Some(no_room_data());
    lock(&store.session).failpoint = Some(Failpoint::BeforeAnswer);
    grade(&mut col, showing.number, answer.clone()).unwrap_err();
    let row = store.row(showing.number)?.unwrap();
    assert_eq!(
        (row.state, row.grade_started, row.button, row.receipt),
        (
            RowState::Open,
            Some(TimestampMillis(answer.answered_at_millis)),
            Some(Rating::Good as i32),
            Some(false)
        )
    );
    drop(store);

    let mut col = restart(col, &dir);
    let store = col.showing_store().unwrap();
    let row = store.row(showing.number)?.unwrap();
    assert_eq!(
        (row.state, row.grade_started, row.button, row.receipt),
        (RowState::Open, None, None, None)
    );
    assert_eq!(codes(&store), vec!["limit/no_room", "recovery/not_saved"]);
    let again = expect_showing(current(&mut col)?);
    assert_eq!((again.number, served(&again)), (showing.number, new[0]));
    assert_eq!(col.storage.get_card(new[0])?.unwrap(), card);
    assert_eq!(revlog_count(&col), 0);

    // Number 0 on the pinned card, with the same button.
    let fetched: anki_proto::scheduler::QueuedCards = col.get_queued_cards(1, false, false)?.into();
    assert_eq!(listed(&fetched), vec![new[0]]);
    let plain = grade(
        &mut col,
        0,
        answer_from(&fetched, Rating::Good, TimestampMillis::now()),
    )?;
    assert_eq!(plain.id, newest_review(&col, new[0]).0);
    let next = expect_showing(current(&mut col)?);
    assert_eq!(next.number, showing.number + 1);
    assert_eq!(ending(&store, showing.number), "ended/card_changed/");
    assert_eq!(store.row(showing.number)?.unwrap().review_id, None);
    Ok(())
}

/// Test 11, without a restart: a pending survey is given again, with its
/// button and plan, until FinishSurvey; a second FinishSurvey gives the first
/// one's result and writes nothing. FinishSurvey is refused on an open
/// showing. Events are stored by id: the same id with another content keeps
/// the first, and is reported and journaled.
#[test]
fn a_survey_finishes_once() -> Result<()> {
    let (mut col, _dir) = open_with_store("finish");
    new_cards(&mut col, 3);
    let store = col.showing_store().unwrap();
    let showing = expect_showing(current(&mut col)?);
    let err = finish(&mut col, showing.number, vec![event("e0", "{}")]).unwrap_err();
    assert_eq!(refusal(&err), "showing: not_answered");
    assert_eq!(count(&lock(&store.conn), "event"), 0);

    let answer = answer_to(&showing, Rating::Hard);
    let graded = grade(&mut col, showing.number, answer.clone())?;
    for _ in 0..2 {
        let waiting = expect_waiting(current(&mut col)?);
        assert_eq!(
            (
                waiting.number,
                waiting.review_id,
                waiting.button(),
                waiting.survey_plan.as_str()
            ),
            (showing.number, graded.id, Rating::Hard, "plan")
        );
        assert_eq!(
            (waiting.milliseconds_taken, waiting.answered_at_millis),
            (4_000, answer.answered_at_millis)
        );
    }
    let events = vec![event("e1", r#"{"a":1}"#), event("e2", r#"{"b":2}"#)];
    let first = finish(&mut col, showing.number, events.clone())?;
    assert_eq!(first.state(), pb::ShowingState::Finished);
    assert!(first.finished_at_millis > 0);
    assert!(first.clashes.is_empty());
    let lines = journal(&store);
    assert_eq!(finish(&mut col, showing.number, events)?, first);
    assert_eq!(journal(&store), lines);
    assert_eq!(count(&lock(&store.conn), "event"), 2);
    let row = store.row(showing.number)?.unwrap();
    assert_eq!(
        (row.state, row.finished_at, row.abandoned),
        (
            RowState::Finished,
            Some(TimestampMillis(first.finished_at_millis)),
            Some(false)
        )
    );

    // The next showing is issued; its abandoned sheet sends an event under
    // an id already stored with another content.
    let next = expect_showing(current(&mut col)?);
    assert_eq!(next.number, showing.number + 1);
    grade_shown(&mut col, &next, Rating::Good)?;
    let response = ShowingService::finish_survey(
        &mut col,
        pb::FinishSurveyRequest {
            number: next.number,
            events: vec![event("e2", r#"{"b":3}"#), event("e3", "{}")],
            abandoned: true,
        },
    )?;
    assert_eq!(response.state(), pb::ShowingState::Finished);
    assert_eq!(response.clashes, vec!["e2".to_string()]);
    assert_eq!(count(&lock(&store.conn), "event"), 3);
    let kept: (i64, String) = lock(&store.conn).query_row(
        "SELECT showing, body FROM event WHERE id = 'e2'",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    assert_eq!(kept, (showing.number as i64, r#"{"b":2}"#.to_string()));
    assert_eq!(
        journal(&store).last().unwrap(),
        &(
            "error".to_string(),
            "event_clash".to_string(),
            Some(next.number as i64),
            None,
            "e2".to_string()
        )
    );
    assert_eq!(store.row(next.number)?.unwrap().abandoned, Some(true));

    // Number 0 and unknown numbers: nothing to finish, nothing stored.
    for number in [0, 99] {
        let response = finish(&mut col, number, vec![event("e9", "{}")])?;
        assert_eq!(response.state(), pb::ShowingState::NotFound);
    }
    assert_eq!(count(&lock(&store.conn), "event"), 3);
    Ok(())
}

/// A store that can be read but not written (here its event table is
/// gone): FinishSurvey fails, and its error goes back to the app. The study
/// screen is not held by the same survey for ever: CurrentShowing gives
/// number 0, Kuma's next card, and ShowingStatus no pending survey, until
/// the session ends. Then the survey is given again, and finishes.
#[test]
fn a_survey_the_store_cannot_finish_does_not_hold_the_study_screen() -> Result<()> {
    let (mut col, dir) = open_with_store("finish-failed");
    let new = new_cards(&mut col, 2);
    let store = col.showing_store().unwrap();
    let showing = expect_showing(current(&mut col)?);
    grade_shown(&mut col, &showing, Rating::Good)?;
    lock(&store.conn).execute_batch("ALTER TABLE event RENAME TO event_away")?;
    assert!(finish(&mut col, showing.number, vec![event("e1", "{}")]).is_err());
    assert_eq!(codes(&store).last().unwrap(), "error/finish_failed");

    for _ in 0..2 {
        let unnumbered = expect_showing(current(&mut col)?);
        assert_eq!((unnumbered.number, served(&unnumbered)), (0, new[1]));
    }
    assert!(status(&mut col, DeckId(1))?.waiting.is_none());
    assert_eq!(store.row(showing.number)?.unwrap().state, RowState::Waiting);
    assert_eq!(count(&lock(&store.conn), "showing"), 1);

    lock(&store.conn).execute_batch("ALTER TABLE event_away RENAME TO event")?;
    drop(store);
    let mut col = restart(col, &dir);
    assert_eq!(expect_waiting(current(&mut col)?).number, showing.number);
    finish_survey(&mut col, showing.number, vec![event("e1", "{}")]);
    let next = expect_showing(current(&mut col)?);
    assert_eq!((next.number, served(&next)), (showing.number + 1, new[1]));
    Ok(())
}

/// PassHelped, without a restart: a helped showing that was passed waits
/// for its survey with no review, its pins gone, and nothing in the
/// collection moves. It is refused on a showing that is not helped.
#[test]
fn pass_helped_moves_nothing() -> Result<()> {
    let (mut col, _dir) = open_with_store("helped");
    let new = new_cards(&mut col, 3);
    let store = col.showing_store().unwrap();
    let plain = expect_showing(current(&mut col)?);
    let err = pass_helped(&mut col, plain.number, Rating::Good).unwrap_err();
    assert_eq!(refusal(&err), "showing: not_helped");
    assert_eq!(store.row(plain.number)?.unwrap().state, RowState::Open);
    assert_eq!(
        end(&mut col, plain.number, pb::EndReason::Left, "")?,
        pb::ShowingState::Ended
    );

    pick_next(&mut col, new[1], true);
    let helped = expect_showing(current(&mut col)?);
    assert_eq!((served(&helped), helped.helped), (new[1], true));
    assert_eq!(pins(&col), (Some(new[1]), Some(new[1])));
    let cards = col.storage.get_all_cards();
    let reviews = revlog_count(&col);
    let changed = col.storage.get_collection_timestamps()?.collection_change;
    let undo = (col.undo_status().last_step, col.can_undo().cloned());

    assert_eq!(
        pass_helped(&mut col, helped.number, Rating::Good)?,
        pb::ShowingState::Waiting
    );
    assert_eq!(col.storage.get_all_cards(), cards);
    assert_eq!(revlog_count(&col), reviews);
    assert_eq!(
        col.storage.get_collection_timestamps()?.collection_change,
        changed
    );
    assert_eq!((col.undo_status().last_step, col.can_undo().cloned()), undo);
    assert_eq!(pins(&col), (None, None));
    let row = store.row(helped.number)?.unwrap();
    assert_eq!(
        (row.state, row.review_id, row.receipt, row.grade_started),
        (RowState::Waiting, None, None, None)
    );
    assert_eq!(
        (row.button, row.answer_ms, row.survey_plan.as_deref()),
        (Some(Rating::Good as i32), Some(3_000), Some("helped plan"))
    );

    let waiting = expect_waiting(current(&mut col)?);
    assert_eq!(
        (
            waiting.number,
            CardId(waiting.card_id),
            waiting.helped,
            waiting.review_id,
            waiting.button()
        ),
        (helped.number, new[1], true, 0, Rating::Good)
    );
    let err = pass_helped(&mut col, helped.number, Rating::Good).unwrap_err();
    assert_eq!(refusal(&err), "showing: already_graded");
    assert_eq!(
        finish(&mut col, helped.number, vec![])?.state(),
        pb::ShowingState::Finished
    );
    let next = expect_showing(current(&mut col)?);
    assert_eq!((next.number, served(&next)), (helped.number + 1, new[0]));
    Ok(())
}

/// A suspended card that Kuma's pool serves is graded as Kuma grades it (the
/// setup of suspended_tests.rs, twin collections): accepted, unsuspended as
/// a review card, the same card and review as Kuma's own answer.
#[test]
fn a_suspended_card_of_the_pool_is_graded_as_kuma_grades_it() -> Result<()> {
    let (mut col, dir) = open_fs_test_collection("suspended-graded");
    let card_id = CardAdder::new().add(&mut col)[0].id;
    suspend_in_pool(&mut col, &[card_id], 1)?;
    let (mut a, mut b) = twin(col, &dir);
    same_second();
    let showing = expect_showing(current(&mut a)?);
    let kuma: anki_proto::scheduler::QueuedCards = b.get_queued_cards(1, false, false)?.into();
    assert_eq!(served(&showing), card_id);
    assert_eq!(
        showing.queued.as_ref().unwrap().cards[0].queue(),
        Queue::New
    );
    assert_same_queued(showing.queued.as_ref().unwrap(), &kuma, 0);
    let at = TimestampMillis::now();
    let answer = answer_from(showing.queued.as_ref().unwrap(), Rating::Good, at);
    let graded = grade(&mut a, showing.number, answer)?;
    let _ = SchedulerService::answer_card(&mut b, answer_from(&kuma, Rating::Good, at))?;

    assert_eq!(graded.id, at.0);
    assert_same_answer(&a, &b, card_id);
    let card = a.storage.get_card(card_id)?.unwrap();
    assert_eq!((card.queue, card.reps), (CardQueue::Review, 9));
    let store = a.showing_store().unwrap();
    assert_eq!(store.row(showing.number)?.unwrap().state, RowState::Waiting);
    Ok(())
}

/// Number 0: GradeShowing(0) is Kuma's plain answer, with its review id,
/// journaled, and nothing stored; an open showing is left as it was. With no
/// store, the session is Kuma's alone, and another number is refused.
#[test]
fn number_0_is_kuma_alone() -> Result<()> {
    let mut col = Collection::new();
    let card_id = CardAdder::new().add(&mut col)[0].id;
    let showing = expect_showing(current(&mut col)?);
    assert_eq!((showing.number, served(&showing)), (0, card_id));
    let graded = grade(&mut col, 0, answer_to(&showing, Rating::Good))?;
    assert_eq!(graded.id, newest_review(&col, card_id).0);
    assert_eq!(col.storage.get_card(card_id)?.unwrap().custom_data, "");
    let err = grade(&mut col, 5, answer_to(&showing, Rating::Good)).unwrap_err();
    assert_eq!(refusal(&err), "showing: stale_number");

    let (mut col, _dir) = open_with_store("number-0");
    let new = new_cards(&mut col, 2);
    let store = col.showing_store().unwrap();
    let showing = expect_showing(current(&mut col)?);
    assert_eq!(served(&showing), new[0]);
    let row = store.row(showing.number)?.unwrap();
    let states = col.get_scheduling_states(new[1])?;
    let graded = grade(
        &mut col,
        0,
        CardAnswer {
            card_id: new[1].0,
            current_state: Some(states.current.into()),
            new_state: Some(states.good.into()),
            rating: Rating::Good as i32,
            answered_at_millis: TimestampMillis::now().0,
            milliseconds_taken: 4_000,
            ..Default::default()
        },
    )?;
    assert_eq!(graded.id, newest_review(&col, new[1]).0);
    assert_eq!(col.storage.get_card(new[1])?.unwrap().custom_data, "");
    assert_eq!(store.row(showing.number)?.unwrap(), row);
    assert_eq!(count(&lock(&store.conn), "showing"), 1);
    assert_eq!(
        journal(&store),
        vec![(
            "fallback".to_string(),
            "plain_grade".to_string(),
            None,
            Some(new[1].0),
            graded.id.to_string()
        )]
    );
    let again = expect_showing(current(&mut col)?);
    assert_eq!((again.number, served(&again)), (showing.number, new[0]));
    Ok(())
}

/// GradeShowing(0) is the answer Kuma alone would save, and Kuma alone never
/// writes "sh": an old receipt the script gives back, which leaves its data
/// no room, is taken out (limit/stripped), and the answer is saved. Data
/// that fits is left as it is, an old receipt included.
#[test]
fn a_plain_grade_strips_an_old_receipt_without_room() -> Result<()> {
    let (mut col, _dir) = open_with_store("plain-strip");
    let new = new_cards(&mut col, 2);
    let store = col.showing_store().unwrap();
    let own = format!(r#"{{"x":"{}"}}"#, "a".repeat(86));
    let with_old = format!(r#"{{"sh":12345,"x":"{}"}}"#, "a".repeat(86));
    assert_eq!((own.len(), with_old.len()), (94, 105));
    let fits = r#"{"sh":12345,"x":1}"#.to_string();
    for (card_id, data, saved) in [(new[0], &with_old, &own), (new[1], &fits, &fits)] {
        let fetched: anki_proto::scheduler::QueuedCards =
            col.get_queued_cards(1, false, false)?.into();
        assert_eq!(listed(&fetched), vec![card_id]);
        let mut answer = answer_from(&fetched, Rating::Good, TimestampMillis::now());
        answer.new_state.as_mut().unwrap().custom_data = Some(data.clone());
        let graded = grade(&mut col, 0, answer)?;
        assert_eq!(graded.id, newest_review(&col, card_id).0);
        assert_eq!(&col.storage.get_card(card_id)?.unwrap().custom_data, saved);
    }
    assert_eq!(
        codes(&store),
        vec![
            "limit/stripped",
            "fallback/plain_grade",
            "fallback/plain_grade"
        ]
    );
    assert_eq!(journal(&store)[0].3, Some(new[0].0));
    Ok(())
}

/// Test 20: a forced grade can bury a sibling of its card. After a card from
/// outside the pool, Kuma's queue is dropped even where Kuma would keep it,
/// so the sibling is gone from the next list and from the next showing, with
/// no "card modified" error.
#[test]
fn a_sibling_buried_by_a_forced_grade_is_gone() -> Result<()> {
    let (mut col, _dir) = open_with_store("sibling");
    col.update_default_deck_config(|config| config.bury_reviews = true);
    let pair = CardAdder::new()
        .siblings(2)
        .due_dates(["7", "0"])
        .add(&mut col);
    let (future, due) = (pair[0].id, pair[1].id);
    let other = new_cards(&mut col, 1)[0];
    age_cards(&mut col);
    let store = col.showing_store().unwrap();
    let before = listed(&col.get_queued_cards(100, false, true)?.into());
    assert!(
        before.contains(&due) && !before.contains(&future),
        "{before:?}"
    );

    pick_next(&mut col, future, false);
    let showing = expect_showing(current(&mut col)?);
    assert_eq!((served(&showing), showing.outside_pool), (future, true));
    // Rebuilt, Kuma's queue gathers the pinned card first: its answer is
    // then the queue's top, and Kuma keeps the queue.
    col.clear_study_queues();
    let again = expect_showing(current(&mut col)?);
    assert_eq!(again.number, showing.number);
    assert!(col.showing_in_queue(future)?);
    grade_shown(&mut col, &again, Rating::Good)?;
    assert_eq!(
        col.storage.get_card(due)?.unwrap().queue,
        CardQueue::SchedBuried
    );
    assert!(col.state.card_queues.is_none());
    assert_eq!(
        listed(&col.get_queued_cards(100, false, true)?.into()),
        vec![other]
    );
    assert_eq!(
        finish(&mut col, showing.number, vec![])?.state(),
        pb::ShowingState::Finished
    );
    let next = expect_showing(current(&mut col)?);
    assert_eq!(served(&next), other);
    assert!(journal(&store).is_empty());
    Ok(())
}

/// With the default pick, a session of showings shows and grades what Kuma
/// alone does. On twin collections, 30 answers through learning steps: on
/// the one, CurrentShowing (asked twice), GradeShowing and FinishSurvey; on
/// the other, Kuma's fetch and answer; in lockstep, each pair in one second
/// and with one answer time. Then again with suspended cards in the
/// learnable pool.
#[test]
fn default_pick_equals_kuma() -> Result<()> {
    let ratings = [
        Rating::Again,
        Rating::Good,
        Rating::Good,
        Rating::Hard,
        Rating::Easy,
        Rating::Good,
        Rating::Again,
        Rating::Good,
    ];
    for suspended in [false, true] {
        let (mut col, dir) = open_fs_test_collection("default-pick");
        stable_day(&mut col);
        col.set_default_learn_steps(vec![1.0, 10.0]);
        let cards = new_cards(&mut col, 16);
        if suspended {
            suspend_in_pool(&mut col, &[cards[1], cards[6], cards[11]], 20)?;
        }
        let (mut a, mut b) = twin(col, &dir);
        let mut last_at = 0;
        for step in 0..30 {
            same_second();
            let showing = expect_showing(current(&mut a)?);
            let kuma: anki_proto::scheduler::QueuedCards =
                b.get_queued_cards(1, false, false)?.into();
            assert_ne!(showing.number, 0, "step {step}");
            assert_same_queued(showing.queued.as_ref().unwrap(), &kuma, step);
            assert_eq!(expect_showing(current(&mut a)?), showing, "step {step}");

            let rating = ratings[step % ratings.len()];
            last_at = TimestampMillis::now().0.max(last_at + 1);
            let at = TimestampMillis(last_at);
            let answer = answer_from(showing.queued.as_ref().unwrap(), rating, at);
            let graded = grade(&mut a, showing.number, answer)?;
            let _ = SchedulerService::answer_card(&mut b, answer_from(&kuma, rating, at))?;
            let card_id = served(&showing);
            assert_eq!(
                RevlogId(graded.id),
                newest_review(&b, card_id),
                "step {step}"
            );
            assert_same_answer(&a, &b, card_id);
            assert_eq!(
                finish(&mut a, showing.number, vec![])?.state(),
                pb::ShowingState::Finished,
                "step {step}"
            );
        }
        for &card_id in &cards {
            assert_same_answer(&a, &b, card_id);
        }
        assert_eq!((revlog_count(&a), revlog_count(&b)), (30, 30));
        let store = a.showing_store().unwrap();
        assert_eq!(count(&lock(&store.conn), "showing"), 30);
        assert!(journal(&store).is_empty(), "{:?}", journal(&store));
    }
    Ok(())
}

// Recovery and Undo.

/// The journal's lines as "kind/code".
fn codes(store: &Store) -> Vec<String> {
    journal(store)
        .into_iter()
        .map(|(kind, code, ..)| format!("{kind}/{code}"))
        .collect()
}

/// FinishSurvey, which must finish the survey.
fn finish_survey(col: &mut Collection, number: u64, events: Vec<pb::SurveyEvent>) {
    assert_eq!(
        finish(col, number, events).unwrap().state(),
        pb::ShowingState::Finished
    );
}

/// PassHelped with Good, which must leave the showing waiting.
fn pass_good(col: &mut Collection, number: u64) {
    assert_eq!(
        pass_helped(col, number, Rating::Good).unwrap(),
        pb::ShowingState::Waiting
    );
}

/// Custom data of 95 bytes: no room for the receipt.
fn no_room_data() -> String {
    format!(r#"{{"x":"{}"}}"#, "a".repeat(87))
}

/// Gives a card the mtime `mtime`, as an answer saved in the second the card
/// last changed leaves it.
fn set_card_mtime(col: &mut Collection, card_id: CardId, mtime: TimestampSecs) {
    col.storage
        .db
        .execute(
            "UPDATE cards SET mod = ?1 WHERE id = ?2",
            params![mtime, card_id],
        )
        .unwrap();
}

/// Test 8: a restart with a showing open. The same number comes back with
/// its card, drawn by id, and Kuma's pins hold it again; also a card from
/// outside the pool, which Kuma's queue lacks.
#[test]
fn a_restart_keeps_an_open_showing() -> Result<()> {
    let (mut col, dir) = open_with_store("restart-open");
    let new = new_cards(&mut col, 3);
    let showing = expect_showing(current(&mut col)?);
    assert_eq!(served(&showing), new[0]);

    let mut col = restart(col, &dir);
    assert_eq!(pins(&col), (None, None));
    let again = expect_showing(current(&mut col)?);
    assert_eq!(
        (again.number, served(&again), again.issued_at_millis),
        (showing.number, new[0], showing.issued_at_millis)
    );
    assert_eq!(
        again.queued.as_ref().unwrap().cards[0].states,
        showing.queued.as_ref().unwrap().cards[0].states
    );
    assert_eq!(pins(&col), (Some(new[0]), Some(new[0])));

    // A card from outside the pool.
    assert_eq!(
        end(&mut col, showing.number, pb::EndReason::Left, "")?,
        pb::ShowingState::Ended
    );
    let future = CardAdder::new().due_dates(["7"]).add(&mut col)[0].id;
    pick_next(&mut col, future, false);
    let outside = expect_showing(current(&mut col)?);
    assert_eq!((served(&outside), outside.outside_pool), (future, true));
    let mut col = restart(col, &dir);
    let again = expect_showing(current(&mut col)?);
    assert_eq!(
        (again.number, served(&again), again.outside_pool),
        (outside.number, future, true)
    );
    assert_eq!(
        again.queued.as_ref().unwrap().cards[0].queue(),
        Queue::Review
    );
    assert_eq!(pins(&col), (Some(future), Some(future)));
    let store = col.showing_store().unwrap();
    assert!(journal(&store).is_empty(), "{:?}", journal(&store));
    assert_eq!(current_rows(&store), 1);
    Ok(())
}

/// Test 9: a process killed once Kuma's answer is saved, before the store
/// writes the grade (AfterCommit). After a restart, reconcile finds the
/// answer in the review log: through the card's receipt, or, with no room
/// for it, by the grade's start and button. The showing waits for its survey
/// with the real review, and the card is never graded twice. In the same
/// process, the next CurrentShowing finds it the same way.
#[test]
fn a_grade_started_and_saved() -> Result<()> {
    for (no_room, restarted) in [(false, true), (true, true), (false, false), (true, false)] {
        let label = format!("no room {no_room}, restarted {restarted}");
        let (mut col, dir) = open_with_store("saved");
        let new = new_cards(&mut col, 2);
        age_cards(&mut col);
        let store = col.showing_store().unwrap();
        let showing = expect_showing(current(&mut col)?);
        let mut answer = answer_to(&showing, Rating::Hard);
        if no_room {
            answer.new_state.as_mut().unwrap().custom_data = Some(no_room_data());
        }
        lock(&store.session).failpoint = Some(Failpoint::AfterCommit);
        let err = grade(&mut col, showing.number, answer.clone()).unwrap_err();
        assert_eq!(refusal(&err), "showing: failpoint after_commit");
        let review = newest_review(&col, new[0]);
        assert_eq!(review.0, answer.answered_at_millis);
        assert_eq!(store.row(showing.number)?.unwrap().state, RowState::Open);
        drop(store);

        let mut col = if restarted { restart(col, &dir) } else { col };
        let waiting = expect_waiting(current(&mut col)?);
        assert_eq!(
            (
                waiting.number,
                CardId(waiting.card_id),
                waiting.review_id,
                waiting.button()
            ),
            (showing.number, new[0], review.0, Rating::Hard),
            "{label}"
        );
        assert_eq!(
            (
                waiting.answered_at_millis,
                waiting.milliseconds_taken,
                waiting.survey_plan.as_str()
            ),
            (answer.answered_at_millis, 4_000, ""),
            "{label}"
        );
        let store = col.showing_store().unwrap();
        let row = store.row(showing.number)?.unwrap();
        assert_eq!(
            (row.state, row.review_id, row.receipt),
            (RowState::Waiting, Some(review), Some(!no_room)),
            "{label}"
        );
        let code = if no_room { "lookup" } else { "receipt" };
        assert_eq!(
            journal(&store).last().unwrap(),
            &(
                "recovery".to_string(),
                code.to_string(),
                Some(showing.number as i64),
                Some(new[0].0),
                review.0.to_string()
            ),
            "{label}"
        );
        assert_eq!(pins(&col).0, None, "{label}");

        // Given again until its survey finishes; then the next card.
        assert_eq!(expect_waiting(current(&mut col)?), waiting, "{label}");
        assert_eq!(
            finish(&mut col, showing.number, vec![])?.state(),
            pb::ShowingState::Finished
        );
        let next = expect_showing(current(&mut col)?);
        assert_eq!(served(&next), new[1], "{label}");
        assert_eq!(revlog_count(&col), 1, "{label}");
    }
    Ok(())
}

/// An answer saved in the second its card last changed leaves the card's
/// mtime as it was: the receipt alone tells that the showing was answered.
/// CurrentShowing gives it waiting, never drawn again for a second grade;
/// FinishSurvey resolves it, and finishes its survey.
#[test]
fn a_saved_grade_is_found_by_its_receipt_alone() -> Result<()> {
    let (mut col, _dir) = open_with_store("receipt-alone");
    let new = new_cards(&mut col, 2);
    let store = col.showing_store().unwrap();
    let showing = expect_showing(current(&mut col)?);
    let issued_mtime = store.row(showing.number)?.unwrap().card_mtime;
    lock(&store.session).failpoint = Some(Failpoint::AfterCommit);
    grade(&mut col, showing.number, answer_to(&showing, Rating::Good)).unwrap_err();
    set_card_mtime(&mut col, new[0], issued_mtime);
    let waiting = expect_waiting(current(&mut col)?);
    assert_eq!(
        (waiting.number, waiting.review_id),
        (showing.number, newest_review(&col, new[0]).0)
    );
    assert_eq!(
        finish(&mut col, showing.number, vec![])?.state(),
        pb::ShowingState::Finished
    );

    let next = expect_showing(current(&mut col)?);
    assert_eq!(served(&next), new[1]);
    let issued_mtime = store.row(next.number)?.unwrap().card_mtime;
    lock(&store.session).failpoint = Some(Failpoint::AfterCommit);
    grade(&mut col, next.number, answer_to(&next, Rating::Good)).unwrap_err();
    set_card_mtime(&mut col, new[1], issued_mtime);
    let response = finish(&mut col, next.number, vec![event("e1", "{}")])?;
    assert_eq!(response.state(), pb::ShowingState::Finished);
    let row = store.row(next.number)?.unwrap();
    assert_eq!(
        (row.state, row.review_id),
        (RowState::Finished, Some(newest_review(&col, new[1])))
    );
    assert_eq!(count(&lock(&store.conn), "event"), 1);
    assert_eq!(codes(&store), vec!["recovery/receipt", "recovery/receipt"]);
    assert_eq!(revlog_count(&col), 2);
    Ok(())
}

/// A card can hold "sh" with the number of a new showing it never answered:
/// left by a store that was reset (numbers start again at 1), or synced from
/// another device's store. With the card unchanged and no answer since the
/// issue, that receipt is no change: the showing is drawn again under its
/// number, through a restart too, and FinishSurvey finds it unanswered.
#[test]
fn a_stale_receipt_keeps_the_showing_open() -> Result<()> {
    let (mut col, dir) = open_with_store("stale-receipt");
    let new = new_cards(&mut col, 2);
    let mut card = col.storage.get_card(new[0])?.unwrap();
    card.custom_data = r#"{"sh":1}"#.to_string();
    col.storage.update_card(&card)?;
    age_cards(&mut col);
    let store = col.showing_store().unwrap();
    let first = expect_showing(current(&mut col)?);
    assert_eq!((first.number, served(&first)), (1, new[0]));
    let again = expect_showing(current(&mut col)?);
    assert_eq!(again, first);
    assert_eq!(store.row(1)?.unwrap().state, RowState::Open);
    assert!(journal(&store).is_empty(), "{:?}", journal(&store));

    let err = finish(&mut col, 1, vec![]).unwrap_err();
    assert_eq!(refusal(&err), "showing: not_answered");
    drop(store);
    let mut col = restart(col, &dir);
    let after = expect_showing(current(&mut col)?);
    assert_eq!((after.number, served(&after)), (1, new[0]));
    let store = col.showing_store().unwrap();
    assert_eq!(current_rows(&store), 1);
    assert_eq!(codes(&store), vec!["refusal/not_answered"]);
    Ok(())
}

/// A grade with no room for the receipt, saved in the second its card last
/// changed, whose store write is lost (AfterCommit): the card's mtime is as
/// it was at issue, and it holds no receipt. The grade's start finds the
/// answer: after a restart the showing waits for its survey, and a second
/// grade is refused. With the start lost too, the card's answer that no
/// showing holds ends the showing: it is never drawn again for a second
/// grade.
#[test]
fn a_saved_grade_without_receipt_or_new_mtime_is_never_given_twice() -> Result<()> {
    for start_kept in [true, false] {
        let label = format!("start kept {start_kept}");
        let (mut col, dir) = open_with_store("same-second");
        let new = new_cards(&mut col, 2);
        let store = col.showing_store().unwrap();
        let showing = expect_showing(current(&mut col)?);
        let issued_mtime = store.row(showing.number)?.unwrap().card_mtime;
        let mut answer = answer_to(&showing, Rating::Good);
        answer.new_state.as_mut().unwrap().custom_data = Some(no_room_data());
        lock(&store.session).failpoint = Some(Failpoint::AfterCommit);
        grade(&mut col, showing.number, answer.clone()).unwrap_err();
        set_card_mtime(&mut col, new[0], issued_mtime);
        if !start_kept {
            lock(&store.conn).execute(
                "UPDATE showing SET grade_started = NULL, button = NULL, receipt = NULL
                 WHERE number = ?1",
                [showing.number as i64],
            )?;
        }
        let review = newest_review(&col, new[0]);
        drop(store);

        let mut col = restart(col, &dir);
        let store = col.showing_store().unwrap();
        let code = if start_kept {
            let waiting = expect_waiting(current(&mut col)?);
            assert_eq!(
                (waiting.number, waiting.review_id),
                (showing.number, review.0),
                "{label}"
            );
            assert_eq!(codes(&store).last().unwrap(), "recovery/lookup", "{label}");
            "already_graded"
        } else {
            let next = expect_showing(current(&mut col)?);
            assert_ne!(next.number, showing.number, "{label}");
            assert_eq!(
                ending(&store, showing.number),
                "ended/card_changed/",
                "{label}"
            );
            "stale_number"
        };
        let err = grade(&mut col, showing.number, answer).unwrap_err();
        assert_eq!(refusal(&err), format!("showing: {code}"), "{label}");
        assert_eq!(revlog_count(&col), 1, "{label}");
    }
    Ok(())
}

/// The review log is looked up before an open showing is graded, passed
/// with help, or ended: when the answer it holds is the showing's own (its
/// reply was lost, here with the card's mtime as at issue), the showing waits
/// for its survey, and the call is refused rather than given a second answer
/// or ending it.
#[test]
fn a_saved_grade_is_found_before_any_other_call() -> Result<()> {
    for call in ["grade", "pass", "end"] {
        let (mut col, _dir) = open_with_store("found-first");
        let new = new_cards(&mut col, 2);
        let store = col.showing_store().unwrap();
        pick_next(&mut col, new[0], call == "pass");
        let showing = expect_showing(current(&mut col)?);
        let issued_mtime = store.row(showing.number)?.unwrap().card_mtime;
        let answer = answer_to(&showing, Rating::Good);
        lock(&store.session).failpoint = Some(Failpoint::AfterCommit);
        grade(&mut col, showing.number, answer.clone()).unwrap_err();
        set_card_mtime(&mut col, new[0], issued_mtime);
        let err = match call {
            "grade" => grade(&mut col, showing.number, answer).unwrap_err(),
            "pass" => pass_helped(&mut col, showing.number, Rating::Good).unwrap_err(),
            _ => end(&mut col, showing.number, pb::EndReason::Left, "").unwrap_err(),
        };
        let code = if call == "end" {
            "pending_survey"
        } else {
            "already_graded"
        };
        assert_eq!(refusal(&err), format!("showing: {code}"), "{call}");
        let row = store.row(showing.number)?.unwrap();
        assert_eq!(
            (row.state, row.review_id),
            (RowState::Waiting, Some(newest_review(&col, new[0]))),
            "{call}"
        );
        assert_eq!(revlog_count(&col), 1, "{call}");
        assert_eq!(
            codes(&store),
            vec!["recovery/receipt".to_string(), format!("refusal/{code}")],
            "{call}"
        );
    }
    Ok(())
}

/// Test 11, with a restart: a pending survey is given again after a restart,
/// with its button, time and plan; FinishSurvey, before and after another
/// restart, gives one result.
#[test]
fn a_restart_keeps_a_pending_survey() -> Result<()> {
    let (mut col, dir) = open_with_store("restart-pending");
    let new = new_cards(&mut col, 2);
    let showing = expect_showing(current(&mut col)?);
    let answer = answer_to(&showing, Rating::Easy);
    let graded = grade(&mut col, showing.number, answer.clone())?;
    let waiting = expect_waiting(current(&mut col)?);

    let mut col = restart(col, &dir);
    let again = expect_waiting(current(&mut col)?);
    assert_eq!(again, waiting);
    assert_eq!(
        (
            again.review_id,
            again.button(),
            again.survey_plan.as_str(),
            again.answered_at_millis,
            again.milliseconds_taken
        ),
        (
            graded.id,
            Rating::Easy,
            "plan",
            answer.answered_at_millis,
            4_000
        )
    );
    let events = vec![event("e1", r#"{"a":1}"#)];
    let first = finish(&mut col, showing.number, events.clone())?;
    assert_eq!(first.state(), pb::ShowingState::Finished);

    let mut col = restart(col, &dir);
    assert_eq!(finish(&mut col, showing.number, events)?, first);
    let next = expect_showing(current(&mut col)?);
    assert_eq!((next.number, served(&next)), (showing.number + 1, new[1]));
    let store = col.showing_store().unwrap();
    assert!(journal(&store).is_empty(), "{:?}", journal(&store));
    Ok(())
}

/// Reconcile, first step: a collection whose creation stamp changed (a day
/// shift) is journaled once, and the meta takes the new stamp; it is not the
/// collection's identity, so a pending survey stands.
#[test]
fn a_changed_crt_is_journaled_not_the_identity() -> Result<()> {
    let (mut col, dir) = open_with_store("crt");
    new_cards(&mut col, 2);
    let showing = expect_showing(current(&mut col)?);
    grade_shown(&mut col, &showing, Rating::Good)?;
    let crt = col.storage.creation_stamp()?;
    col.set_creation_stamp(TimestampSecs(crt.0 - 86_400))?;

    let mut col = restart(col, &dir);
    assert_eq!(expect_waiting(current(&mut col)?).number, showing.number);
    let store = col.showing_store().unwrap();
    assert_eq!(
        journal(&store),
        vec![(
            "store".to_string(),
            "crt_changed".to_string(),
            None,
            None,
            format!("{} -> {}", crt.0, crt.0 - 86_400)
        )]
    );
    assert_eq!(
        meta(&lock(&store.conn), "col_crt"),
        (crt.0 - 86_400).to_string()
    );
    drop(store);
    let mut col = restart(col, &dir);
    let store = col.showing_store().unwrap();
    assert_eq!(journal(&store).len(), 1);
    assert_eq!(store.row(showing.number)?.unwrap().state, RowState::Waiting);
    Ok(())
}

/// PassHelped, with a restart: the helped showing still waits for its
/// survey, with its button and plan and no review.
#[test]
fn a_helped_pass_waits_through_a_restart() -> Result<()> {
    let (mut col, dir) = open_with_store("helped-restart");
    let new = new_cards(&mut col, 2);
    pick_next(&mut col, new[1], true);
    let helped = expect_showing(current(&mut col)?);
    assert_eq!(
        pass_helped(&mut col, helped.number, Rating::Hard)?,
        pb::ShowingState::Waiting
    );
    let waiting = expect_waiting(current(&mut col)?);

    let mut col = restart(col, &dir);
    let again = expect_waiting(current(&mut col)?);
    assert_eq!(again, waiting);
    assert_eq!(
        (
            again.helped,
            again.review_id,
            again.button(),
            again.survey_plan.as_str()
        ),
        (true, 0, Rating::Hard, "helped plan")
    );
    assert_eq!(
        finish(&mut col, helped.number, vec![])?.state(),
        pb::ShowingState::Finished
    );
    let next = expect_showing(current(&mut col)?);
    assert_eq!(served(&next), new[0]);
    assert_eq!(revlog_count(&col), 0);
    let store = col.showing_store().unwrap();
    assert!(journal(&store).is_empty(), "{:?}", journal(&store));
    Ok(())
}

/// Test 13: another collection in place. An older copy of the collection,
/// exported before two grades, is imported over it: both graded showings are
/// lost, the open one ends as replaced, and one journal line gives the
/// counts. A finished helped pass, which has no review, stays finished. The
/// next issue works.
#[test]
fn another_collection_marks_the_lost_showings() -> Result<()> {
    let (mut col, dir) = open_with_store("replaced");
    let new = new_cards(&mut col, 4);
    let store = col.showing_store().unwrap();
    pick_next(&mut col, new[3], true);
    let helped = expect_showing(current(&mut col)?);
    pass_good(&mut col, helped.number);
    finish_survey(&mut col, helped.number, vec![]);

    // The older copy: the collection is exported, which closes it, and
    // opened again.
    let older = dir.path().join("older.colpkg");
    let mut builder = col.as_builder();
    col.export_colpkg(&older, false, false)?;
    let mut col = builder.build()?;

    let mut graded = Vec::new();
    for _ in 0..2 {
        let showing = expect_showing(current(&mut col)?);
        grade_shown(&mut col, &showing, Rating::Good)?;
        finish_survey(&mut col, showing.number, vec![]);
        graded.push(showing.number);
    }
    let open = expect_showing(current(&mut col)?);
    assert_eq!(served(&open), new[2]);

    // The import, as a restore does it: the collection closes, the older
    // file takes its place, and it opens again, with the store registered.
    let col_path = col.col_path.clone();
    let (media_folder, media_db) = (col.media_folder.clone(), col.media_db.clone());
    let progress = col.new_progress_handler();
    let mut builder = col.as_builder();
    col.close(None)?;
    import_colpkg(
        &older.to_string_lossy(),
        &col_path.to_string_lossy(),
        &media_folder,
        &media_db,
        progress,
    )?;
    let mut col = builder.build()?;
    assert_eq!(revlog_count(&col), 0);

    let next = expect_showing(current(&mut col)?);
    assert_eq!(
        (next.number, served(&next), next.replaces),
        (open.number + 1, new[0], 0)
    );
    for &number in &graded {
        assert_eq!(store.row(number)?.unwrap().state, RowState::Lost);
    }
    assert_eq!(ending(&store, open.number), "ended/replaced/");
    assert_eq!(store.row(helped.number)?.unwrap().state, RowState::Finished);
    assert_eq!(
        journal(&store).last().unwrap(),
        &(
            "lost".to_string(),
            "other_collection".to_string(),
            None,
            None,
            format!(
                "2 of 2 answered showings lost; open showing {} ended",
                open.number
            )
        )
    );
    assert_eq!(current_rows(&store), 1);
    Ok(())
}

/// Test 14: Undo of a showing's answer voids the showing, ends a later
/// current showing, and issues the card again under a new number that names
/// the voided one: with the survey finished and the next showing open, with
/// the survey pending, and with a helped pass waiting. One showing is
/// current afterwards; it draws the restored card, and is graded as usual.
#[test]
fn undo_voids_and_the_next_number_names_it() -> Result<()> {
    for after in ["open", "pending", "helped"] {
        let (mut col, _dir) = open_with_store("undo");
        let new = new_cards(&mut col, 3);
        let store = col.showing_store().unwrap();
        let showing = expect_showing(current(&mut col)?);
        let card = col.storage.get_card(new[0])?.unwrap();
        let review = grade_shown(&mut col, &showing, Rating::Good)?;
        let later = if after == "pending" {
            None
        } else {
            finish_survey(&mut col, showing.number, vec![event("e1", "{}")]);
            if after == "helped" {
                pick_next(&mut col, new[2], true);
            }
            let later = expect_showing(current(&mut col)?);
            if after == "helped" {
                pass_good(&mut col, later.number);
            }
            Some(later)
        };

        let undone = col.undo()?;
        assert_eq!(undone.output.undone_op, Op::AnswerCard, "{after}");
        assert!(col.storage.get_revlog_entry(review)?.is_none(), "{after}");
        assert_eq!(col.storage.get_card(new[0])?.unwrap(), card, "{after}");
        let voided = store.row(showing.number)?.unwrap();
        assert_eq!(voided.state, RowState::Voided, "{after}");
        if let Some(later) = &later {
            assert_eq!(ending(&store, later.number), "ended/undo/", "{after}");
        }
        assert_eq!(current_rows(&store), 1, "{after}");
        let reissued = store.current()?.unwrap();
        assert_eq!(
            reissued.number,
            later.as_ref().map_or(showing.number, |later| later.number) + 1,
            "{after}"
        );
        assert_eq!(
            (
                reissued.state,
                reissued.card_id,
                reissued.replaces,
                reissued.card_mtime
            ),
            (RowState::Open, card.id, Some(showing.number), card.mtime),
            "{after}"
        );
        assert_eq!(
            (
                reissued.note_id,
                reissued.root_deck_id,
                reissued.origin,
                reissued.kind,
                reissued.helped,
                reissued.readiness.as_str()
            ),
            (
                voided.note_id,
                voided.root_deck_id,
                voided.origin,
                voided.kind,
                voided.helped,
                voided.readiness.as_str()
            ),
            "{after}"
        );
        let detail = match &later {
            Some(later) => format!(
                "issued again as {}; ended {}",
                reissued.number, later.number
            ),
            None => format!("issued again as {}", reissued.number),
        };
        assert_eq!(
            journal(&store).last().unwrap(),
            &(
                "undo".to_string(),
                "voided".to_string(),
                Some(showing.number as i64),
                Some(new[0].0),
                detail
            ),
            "{after}"
        );

        // CurrentShowing draws the restored card, and it is graded as usual,
        // with the new number in its receipt.
        let again = expect_showing(current(&mut col)?);
        assert_eq!(
            (again.number, served(&again), again.replaces),
            (reissued.number, new[0], showing.number),
            "{after}"
        );
        assert_eq!(pins(&col), (Some(new[0]), Some(new[0])), "{after}");
        let regraded = grade_shown_after(&mut col, &again, Rating::Good, review)?;
        assert_eq!(
            store.row(again.number)?.unwrap().review_id,
            Some(regraded),
            "{after}"
        );
        assert_eq!(
            receipt_in(&col.storage.get_card(new[0])?.unwrap().custom_data),
            Some(again.number),
            "{after}"
        );
        assert_eq!(revlog_count(&col), 1, "{after}");
    }
    Ok(())
}

/// Test 15: a refused Redo leaves the history whole. A plain answer's Undo
/// keeps its Redo and touches no showing. Once an Undo voided a showing,
/// there is nothing to redo (an older step undone before it went too),
/// redo() gives UndoEmpty, and the undo steps are as they were. A failed
/// Undo voids nothing: Kuma's transaction has cleared Undo and Redo.
#[test]
fn a_refused_redo_leaves_the_history_whole() -> Result<()> {
    let (mut col, _dir) = open_with_store("redo");
    let new = new_cards(&mut col, 4);
    let store = col.showing_store().unwrap();

    // A plain answer (number 0), with a showing open.
    let showing = expect_showing(current(&mut col)?);
    assert_eq!(served(&showing), new[0]);
    let row = store.row(showing.number)?.unwrap();
    let states = col.get_scheduling_states(new[1])?;
    let plain = grade(
        &mut col,
        0,
        CardAnswer {
            card_id: new[1].0,
            current_state: Some(states.current.into()),
            new_state: Some(states.good.into()),
            rating: Rating::Good as i32,
            answered_at_millis: TimestampMillis::now().0,
            milliseconds_taken: 4_000,
            ..Default::default()
        },
    )?;
    col.undo()?;
    assert_eq!(revlog_count(&col), 0);
    assert_eq!(col.can_redo(), Some(&Op::AnswerCard));
    col.redo()?;
    assert_eq!(newest_review(&col, new[1]).0, plain.id);
    assert_eq!(store.row(showing.number)?.unwrap(), row);
    let lines = codes(&store);
    assert_eq!(lines, vec!["fallback/plain_grade"]);

    // The showing's answer, then an older step undone before the answer's.
    let again = expect_showing(current(&mut col)?);
    assert_eq!(again.number, showing.number);
    let answered = grade_shown(&mut col, &again, Rating::Good)?;
    finish_survey(&mut col, showing.number, vec![]);
    col.bury_or_suspend_cards(&[new[3]], BuryOrSuspendMode::BuryUser)?;
    col.undo()?;
    assert_eq!(col.can_redo(), Some(&Op::Bury));
    col.undo()?;
    assert_eq!(store.row(showing.number)?.unwrap().state, RowState::Voided);
    assert_eq!(col.can_redo(), None);
    assert_eq!(col.can_undo(), Some(&Op::AnswerCard));
    let before = col.undo_status();
    assert!(matches!(col.redo(), Err(AnkiError::UndoEmpty)));
    let after = col.undo_status();
    assert_eq!(
        (after.undo, after.redo, after.last_step),
        (before.undo, before.redo, before.last_step)
    );
    assert_eq!(current_rows(&store), 1);

    // A failed Undo: the card is removed behind Undo's back, so Kuma cannot
    // restore it.
    let reissued = expect_showing(current(&mut col)?);
    assert_eq!(reissued.replaces, showing.number);
    grade_shown_after(&mut col, &reissued, Rating::Good, answered)?;
    finish_survey(&mut col, reissued.number, vec![]);
    let open = expect_showing(current(&mut col)?);
    col.storage.remove_card(new[0])?;
    let lines = journal(&store).len();
    assert!(col.undo().is_err());
    assert_eq!(
        store.row(reissued.number)?.unwrap().state,
        RowState::Finished
    );
    assert_eq!(store.row(open.number)?.unwrap().state, RowState::Open);
    assert_eq!(current_rows(&store), 1);
    let journal_now = journal(&store);
    assert_eq!(journal_now.len(), lines + 1);
    assert_eq!(
        journal_now.last().unwrap(),
        &(
            "undo".to_string(),
            "failed".to_string(),
            Some(reissued.number as i64),
            Some(new[0].0),
            String::new()
        )
    );
    assert_eq!((col.can_undo(), col.can_redo()), (None, None));
    Ok(())
}

/// Test 15, a process killed after Kuma's Undo of a showing's answer is
/// saved, before the store voids it (AfterUndoCommit), with its survey
/// finished and the next showing open. After a restart, reconcile finds its
/// review gone: it is lost, the open showing ends, no showing is current,
/// and the next one is issued.
#[test]
fn a_kill_after_undo_loses_the_showing() -> Result<()> {
    let (mut col, dir) = open_with_store("undo-kill");
    let new = new_cards(&mut col, 3);
    let store = col.showing_store().unwrap();
    let showing = expect_showing(current(&mut col)?);
    grade_shown(&mut col, &showing, Rating::Good)?;
    finish_survey(&mut col, showing.number, vec![]);
    let open = expect_showing(current(&mut col)?);
    assert_eq!(served(&open), new[1]);
    lock(&store.session).failpoint = Some(Failpoint::AfterUndoCommit);
    col.undo()?;
    assert_eq!(revlog_count(&col), 0);
    assert_eq!(
        store.row(showing.number)?.unwrap().state,
        RowState::Finished
    );
    assert_eq!(store.row(open.number)?.unwrap().state, RowState::Open);
    drop(store);

    let mut col = restart(col, &dir);
    let store = col.showing_store().unwrap();
    assert_eq!(store.row(showing.number)?.unwrap().state, RowState::Lost);
    assert_eq!(ending(&store, open.number), "ended/replaced/");
    assert_eq!(current_rows(&store), 0);
    assert_eq!(codes(&store).last().unwrap(), "lost/other_collection");
    let next = expect_showing(current(&mut col)?);
    assert_eq!(
        (next.number, served(&next), next.replaces),
        (open.number + 1, new[0], 0)
    );
    Ok(())
}

/// Two showings of one card (05 #1): an Again under the one, then a grade
/// under the next, give two reviews, each its showing's own. Killed once the
/// second answer is saved (AfterCommit), a restart gives the second showing
/// its own review.
#[test]
fn two_showings_one_card() -> Result<()> {
    let (mut col, dir) = open_with_store("two-showings");
    stable_day(&mut col);
    col.set_default_learn_steps(vec![1.0]);
    let card = new_cards(&mut col, 1)[0];
    age_cards(&mut col);
    let store = col.showing_store().unwrap();
    let first = expect_showing(current(&mut col)?);
    assert_eq!(served(&first), card);
    let first_review = grade_shown(&mut col, &first, Rating::Again)?;
    finish_survey(&mut col, first.number, vec![]);

    let second = expect_showing(current(&mut col)?);
    assert_eq!((second.number, served(&second)), (first.number + 1, card));
    lock(&store.session).failpoint = Some(Failpoint::AfterCommit);
    grade(&mut col, second.number, answer_to(&second, Rating::Good)).unwrap_err();
    let second_review = newest_review(&col, card);
    assert_ne!(second_review, first_review);
    drop(store);

    let mut col = restart(col, &dir);
    let waiting = expect_waiting(current(&mut col)?);
    assert_eq!(
        (waiting.number, waiting.review_id, waiting.button()),
        (second.number, second_review.0, Rating::Good)
    );
    let store = col.showing_store().unwrap();
    assert_eq!(
        store.row(first.number)?.unwrap().review_id,
        Some(first_review)
    );
    assert_eq!(codes(&store).last().unwrap(), "recovery/receipt");
    assert_eq!(revlog_count(&col), 2);
    Ok(())
}

/// An internal error in showing code: CurrentShowing journals it and gives
/// number 0, Kuma's own next card. The store is left as it was, and the next
/// call issues as usual.
#[test]
fn internal_error_number_0() -> Result<()> {
    let (mut col, _dir) = open_with_store("internal");
    let new = new_cards(&mut col, 2);
    let store = col.showing_store().unwrap();
    lock(&store.session).failpoint = Some(Failpoint::InCurrent);
    let unnumbered = expect_showing(current(&mut col)?);
    assert_eq!((unnumbered.number, served(&unnumbered)), (0, new[0]));
    assert_eq!(count(&lock(&store.conn), "showing"), 0);
    let lines = journal(&store);
    assert_eq!(lines.len(), 1);
    assert_eq!(
        (lines[0].0.as_str(), lines[0].1.as_str()),
        ("error", "current_showing")
    );
    assert!(
        lines[0].4.contains("failpoint in_current"),
        "{}",
        lines[0].4
    );

    let next = expect_showing(current(&mut col)?);
    assert_eq!((next.number, served(&next)), (1, new[0]));
    Ok(())
}

// Readiness: the wait for RWKV's numbers.

/// The default deck's preset with RWKV-Instant on, and FSRS on, as
/// rwkv/offline_scheduling_tests.rs sets them.
fn instant_on(col: &mut Collection) {
    col.set_config_bool(BoolKey::Fsrs, true, false).unwrap();
    col.update_default_deck_config(|config| config.rwkv_review_instant_order_enabled = true);
}

/// What hook 4 records for an Instant deck from now on, in place of what
/// RWKV's offline layer gives; None: what it gives.
fn force_readiness(col: &mut Collection, outcome: Option<Readiness>) {
    let store = col.showing_store().unwrap();
    lock(&store.session).readiness_override = outcome;
}

/// Moves the start of the not-ready episode under way, and of the session,
/// back by `by`, as if the issue had waited that much longer.
fn wait_longer(store: &Store, by: Duration) {
    let mut session = lock(&store.session);
    if let Some((day, since)) = session.not_ready_since {
        session.not_ready_since = Some((day, since.checked_sub(by).unwrap()));
    }
    session.started = session
        .started
        .map(|started| started.checked_sub(by).unwrap());
}

/// The NotReady CurrentShowing gave; any other answer fails the test.
fn expect_not_ready(response: pb::CurrentShowingResponse) -> pb::NotReady {
    match response.value {
        Some(Value::NotReady(not_ready)) => not_ready,
        other => panic!("not NotReady: {other:?}"),
    }
}

fn readiness_of(col: &mut Collection, deck_id: DeckId) -> pb::Readiness {
    status(col, deck_id).unwrap().readiness()
}

/// The RWKV retrievability a showing's card was issued with.
fn rwkv_r(store: &Store, number: u64) -> Option<f64> {
    lock(&store.conn)
        .query_row(
            "SELECT rwkv_r FROM showing WHERE number = ?1",
            [number as i64],
            |row| row.get(0),
        )
        .unwrap()
}

/// Test 16: classify, on every branch.
#[test]
fn classify_every_branch() {
    use Readiness::*;
    // Instant off: whatever the runtime.
    assert_eq!(classify(false, true, true, true, "", (0, 0)), NotInstant);
    assert_eq!(
        classify(false, false, false, false, "x", (1, 2)),
        NotInstant
    );
    // The runtime is in: its scoring decides, also past an old build error.
    assert_eq!(classify(true, true, true, true, "", (0, 0)), Scored);
    assert_eq!(classify(true, true, true, false, "x", (0, 0)), Scored);
    assert_eq!(classify(true, false, true, true, "", (0, 0)), ScoringFailed);
    // No runtime.
    assert_eq!(classify(true, true, false, true, "x", (0, 0)), BuildFailed);
    assert_eq!(classify(true, true, false, false, "", (0, 0)), NoModel);
    assert_eq!(
        classify(true, true, false, true, "", (5, 10)),
        Replaying { done: 5, total: 10 }
    );
    // Dropped for a changed history: it is being built again.
    assert_eq!(
        classify(true, false, false, true, "", (0, 0)),
        Replaying { done: 0, total: 0 }
    );
}

/// Test 16: on an Instant deck whose RWKV numbers are not ready (the model
/// replays the history), CurrentShowing gives NotReady with the replay's
/// progress, issues nothing and builds no queue, and ShowingStatus says so.
/// Once the deck is scored, its card is issued. Readiness is checked only at
/// issue: the open showing and the pending survey are served while the
/// numbers are not ready.
#[test]
fn not_ready_issues_nothing() -> Result<()> {
    let (mut col, _dir) = open_with_store("not-ready");
    instant_on(&mut col);
    let new = new_cards(&mut col, 2);
    let store = col.showing_store().unwrap();
    force_readiness(&mut col, Some(Readiness::Replaying { done: 5, total: 10 }));
    col.clear_study_queues();
    for _ in 0..2 {
        let not_ready = expect_not_ready(current(&mut col)?);
        assert_eq!(
            (
                not_ready.reason(),
                not_ready.replay_done,
                not_ready.replay_total
            ),
            (Reason::Replaying, 5, 10)
        );
        assert!(not_ready.waited_secs < 5, "{not_ready:?}");
        assert!(col.state.card_queues.is_none());
    }
    assert_eq!(count(&lock(&store.conn), "showing"), 0);
    let status_now = status(&mut col, DeckId(1))?;
    assert_eq!(status_now.readiness(), pb::Readiness::NotReady);
    assert_eq!(status_now.not_ready.unwrap().reason(), Reason::Replaying);
    assert_eq!(readiness_of(&mut col, DeckId(0)), pb::Readiness::NotReady);
    assert!(col.state.card_queues.is_none());

    force_readiness(&mut col, Some(Readiness::Scored));
    let showing = expect_showing(current(&mut col)?);
    assert_eq!(
        (served(&showing), showing.fallback_reason.as_str()),
        (new[0], "")
    );
    let row = store.row(showing.number)?.unwrap();
    assert_eq!(
        (
            row.readiness.as_str(),
            row.unscored,
            rwkv_r(&store, showing.number)
        ),
        ("scored", false, None)
    );
    assert_eq!(readiness_of(&mut col, DeckId(1)), pb::Readiness::Scored);

    // Not ready again: the open showing is drawn again all the same.
    force_readiness(&mut col, Some(Readiness::Replaying { done: 0, total: 10 }));
    col.clear_study_queues();
    let again = expect_showing(current(&mut col)?);
    assert_eq!((again.number, served(&again)), (showing.number, new[0]));
    assert_eq!(readiness_of(&mut col, DeckId(1)), pb::Readiness::NotReady);
    // ...and so is its pending survey; the next issue waits.
    grade_shown(&mut col, &again, Rating::Good)?;
    assert_eq!(expect_waiting(current(&mut col)?).number, showing.number);
    finish_survey(&mut col, showing.number, vec![]);
    assert_eq!(
        expect_not_ready(current(&mut col)?).waited_secs,
        0,
        "a new episode"
    );
    assert_eq!(count(&lock(&store.conn), "showing"), 1);
    assert!(journal(&store).is_empty(), "{:?}", journal(&store));
    Ok(())
}

/// Test 16: with no model registered, an issue waits 30 s from the first
/// NotReady. Then the showing is Kuma's next card, 'fallback:no_model',
/// journaled once for the deck and the day, and until the episode ends the
/// next issues fall back at once.
#[test]
fn no_model_falls_back_after_its_wait() -> Result<()> {
    let (mut col, _dir) = open_with_store("no-model");
    instant_on(&mut col);
    let new = new_cards(&mut col, 2);
    let store = col.showing_store().unwrap();
    force_readiness(&mut col, Some(Readiness::NoModel));
    let not_ready = expect_not_ready(current(&mut col)?);
    assert_eq!(
        (not_ready.reason(), not_ready.replay_total),
        (Reason::NoModel, 0)
    );
    wait_longer(&store, NO_MODEL_WAIT - Duration::from_secs(2));
    let not_ready = expect_not_ready(current(&mut col)?);
    assert!((28..30).contains(&not_ready.waited_secs), "{not_ready:?}");
    assert!(col.state.card_queues.is_none());
    assert_eq!(count(&lock(&store.conn), "showing"), 0);

    wait_longer(&store, Duration::from_secs(2));
    let showing = expect_showing(current(&mut col)?);
    assert_eq!(
        (served(&showing), showing.fallback_reason.as_str()),
        (new[0], "no_model")
    );
    assert_eq!(
        store.row(showing.number)?.unwrap().readiness,
        "fallback:no_model"
    );
    let lines = journal(&store);
    assert_eq!(lines.len(), 1);
    assert_eq!(
        (
            lines[0].0.as_str(),
            lines[0].1.as_str(),
            lines[0].2,
            lines[0].3
        ),
        ("fallback", "no_model", None, None)
    );
    assert!(lines[0].4.starts_with("deck 1, waited "), "{}", lines[0].4);
    assert_eq!(readiness_of(&mut col, DeckId(1)), pb::Readiness::GaveUp);

    assert_eq!(
        end(&mut col, showing.number, pb::EndReason::Left, "")?,
        pb::ShowingState::Ended
    );
    let next = expect_showing(current(&mut col)?);
    assert_eq!(
        (next.number, next.fallback_reason.as_str()),
        (showing.number + 1, "no_model")
    );
    assert_eq!(journal(&store).len(), 1);
    Ok(())
}

/// Test 16: a failed build, or a failed scoring, falls back at once.
#[test]
fn a_failed_build_or_scoring_falls_back_at_once() -> Result<()> {
    for (outcome, why) in [
        (Readiness::BuildFailed, "build_failed"),
        (Readiness::ScoringFailed, "scoring_failed"),
    ] {
        let (mut col, _dir) = open_with_store("failed");
        instant_on(&mut col);
        let new = new_cards(&mut col, 1);
        let store = col.showing_store().unwrap();
        force_readiness(&mut col, Some(outcome));
        let showing = expect_showing(current(&mut col)?);
        assert_eq!(
            (served(&showing), showing.fallback_reason.as_str()),
            (new[0], why)
        );
        assert_eq!(codes(&store), vec![format!("fallback/{why}")]);
        assert_eq!(readiness_of(&mut col, DeckId(1)), pb::Readiness::GaveUp);
    }
    Ok(())
}

/// Test 16: the waits count per not-ready episode. Scored ends one: a replay
/// that starts again after it waits again, even after a first wait past its
/// limit. A new day starts another episode too.
#[test]
fn a_new_not_ready_episode_waits_again() -> Result<()> {
    let (mut col, _dir) = open_with_store("episodes");
    instant_on(&mut col);
    new_cards(&mut col, 3);
    let store = col.showing_store().unwrap();
    force_readiness(&mut col, Some(Readiness::Replaying { done: 1, total: 4 }));
    assert_eq!(expect_not_ready(current(&mut col)?).replay_done, 1);
    wait_longer(&store, REPLAY_WAIT + Duration::from_secs(60));
    // The replay ends, and the deck is scored.
    force_readiness(&mut col, Some(Readiness::Scored));
    let showing = expect_showing(current(&mut col)?);
    assert_eq!(store.row(showing.number)?.unwrap().readiness, "scored");
    grade_shown(&mut col, &showing, Rating::Good)?;
    finish_survey(&mut col, showing.number, vec![]);

    // The history changes (an Undo, a sync): the next queue build finds the
    // model replaying again.
    force_readiness(&mut col, Some(Readiness::Replaying { done: 0, total: 5 }));
    col.clear_study_queues();
    assert_eq!(study_counts(&mut col)?.new_count, 2);
    assert_eq!(readiness_of(&mut col, DeckId(1)), pb::Readiness::NotReady);
    let not_ready = expect_not_ready(current(&mut col)?);
    assert_eq!(
        (not_ready.replay_total, not_ready.waited_secs),
        (5, 0),
        "{not_ready:?}"
    );

    wait_longer(&store, REPLAY_WAIT + Duration::from_secs(60));
    let crt = col.storage.creation_stamp()?;
    col.set_creation_stamp(TimestampSecs(crt.0 - 86_400))?;
    let not_ready = expect_not_ready(current(&mut col)?);
    assert_eq!(not_ready.waited_secs, 0, "{not_ready:?}");
    assert!(
        codes(&store)
            .iter()
            .all(|code| !code.starts_with("fallback/")),
        "{:?}",
        codes(&store)
    );
    Ok(())
}

/// Test 16: what keeps RWKV's numbers back (no runtime yet) holds for every
/// deck, so the wait counts across decks: an issue on a deck without
/// Instant, and the way back, neither end the episode nor start another.
/// RWKV's runtime found in by a preparation of any deck ends it.
#[test]
fn the_wait_counts_across_decks() -> Result<()> {
    let (mut col, _dir) = open_with_store("wait-decks");
    instant_on(&mut col);
    new_cards(&mut col, 2);
    let plain = DeckAdder::new("plain").with_config(|_| {}).add(&mut col);
    let theirs = CardAdder::new().deck(plain.id).add(&mut col)[0].id;
    let store = col.showing_store().unwrap();
    force_readiness(&mut col, Some(Readiness::Replaying { done: 1, total: 4 }));
    assert_eq!(expect_not_ready(current(&mut col)?).waited_secs, 0);
    wait_longer(&store, Duration::from_secs(300));

    col.set_current_deck(plain.id)?;
    let elsewhere = expect_showing(current(&mut col)?);
    assert_eq!(
        (served(&elsewhere), elsewhere.fallback_reason.as_str()),
        (theirs, "")
    );
    col.set_current_deck(DeckId(1))?;
    let not_ready = expect_not_ready(current(&mut col)?);
    assert!((300..360).contains(&not_ready.waited_secs), "{not_ready:?}");
    assert_eq!(ending(&store, elsewhere.number), "ended/deck_changed/");

    let day = col.timing_today()?.days_elapsed;
    store.note_prepared(plain.id, day, Readiness::NotInstant, true);
    assert_eq!(expect_not_ready(current(&mut col)?).waited_secs, 0);
    assert!(journal(&store).is_empty(), "{:?}", journal(&store));
    Ok(())
}

/// Test 16: with no model registered, the wait counts from the session's
/// start, as the app registers its model soon after the collection opens: an
/// issue more than 30 s after it falls back at once.
#[test]
fn no_model_waits_only_at_the_session_start() -> Result<()> {
    let (mut col, _dir) = open_with_store("no-model-late");
    instant_on(&mut col);
    let new = new_cards(&mut col, 2);
    let store = col.showing_store().unwrap();
    force_readiness(&mut col, Some(Readiness::NoModel));
    wait_longer(&store, NO_MODEL_WAIT);
    let showing = expect_showing(current(&mut col)?);
    assert_eq!(
        (served(&showing), showing.fallback_reason.as_str()),
        (new[0], "no_model")
    );
    assert_eq!(codes(&store), vec!["fallback/no_model"]);
    assert_eq!(readiness_of(&mut col, DeckId(1)), pb::Readiness::GaveUp);
    Ok(())
}

/// At the first issue of a new day on an Instant deck, Kuma's day check runs
/// before RWKV's preparation of the deck, whose new scores would drop
/// yesterday's queue unseen, and with it Kuma's rollover: Undo is discarded,
/// the sibling yesterday's answer buried is unburied, and the card served is
/// the one Kuma's own fetch gives (twin collections, RWKV's model in).
#[test]
fn a_new_day_on_an_instant_deck_runs_kumas_rollover() -> Result<()> {
    let (mut col, dir) = open_fs_test_collection("rollover");
    instant_on(&mut col);
    // No repeat spacing, so that RWKV serves every card below its target.
    col.update_default_deck_config(|config| {
        config.rwkv_review_min_intervening_reviews = 0;
        config.rwkv_review_min_elapsed_secs = 0;
    });
    // Review cards answered a year ago, which RWKV scores, and serves: two
    // siblings and two other cards.
    let pair: Vec<CardId> = CardAdder::new()
        .siblings(2)
        .add(&mut col)
        .iter()
        .map(|card| card.id)
        .collect();
    let others = new_cards(&mut col, 2);
    let year_ago = TimestampMillis::now().0 - 365 * 86_400_000;
    for (offset, &card_id) in pair.iter().chain(&others).enumerate() {
        let states = col.get_scheduling_states(card_id)?;
        let _ = SchedulerService::answer_card(
            &mut col,
            CardAnswer {
                card_id: card_id.0,
                current_state: Some(states.current.into()),
                new_state: Some(states.easy.into()),
                rating: Rating::Easy as i32,
                answered_at_millis: year_ago + offset as i64,
                milliseconds_taken: 4_000,
                ..Default::default()
            },
        )?;
    }
    col.update_default_deck_config(|config| config.bury_reviews = true);
    let (mut a, mut b) = twin(col, &dir);
    a.showing_load_test_model()?;
    b.showing_load_test_model()?;

    // The first card of the pair is answered, the same on both: its sibling
    // is buried.
    let (answered, sibling) = (pair[0], pair[1]);
    pick_next(&mut a, answered, false);
    let showing = expect_showing(current(&mut a)?);
    assert_eq!(served(&showing), answered);
    let at = TimestampMillis::now();
    let answer = answer_from(showing.queued.as_ref().unwrap(), Rating::Good, at);
    assert_eq!(grade(&mut a, showing.number, answer.clone())?.id, at.0);
    b.get_queues()?;
    let _ = SchedulerService::answer_card(&mut b, answer)?;
    finish_survey(&mut a, showing.number, vec![]);
    for col in [&mut a, &mut b] {
        assert_eq!(
            col.storage.get_card(sibling)?.unwrap().queue,
            CardQueue::SchedBuried
        );
        // Yesterday's queue stays built, as the study screen leaves it
        // overnight.
        col.get_queued_cards(0, false, true)?;
        assert!(col.state.card_queues.is_some());
        assert!(col.undo_status().undo.is_some());
        let crt = col.storage.creation_stamp()?;
        col.set_creation_stamp(TimestampSecs(crt.0 - 86_400))?;
    }

    let showing = expect_showing(current(&mut a)?);
    let kuma: anki_proto::scheduler::QueuedCards = b.get_queued_cards(1, false, false)?.into();
    assert_eq!(listed(&kuma), vec![served(&showing)]);
    for col in [&a, &b] {
        assert!(col.undo_status().undo.is_none());
        assert_ne!(
            col.storage.get_card(sibling)?.unwrap().queue,
            CardQueue::SchedBuried
        );
    }
    let day = a.timing_today()?.days_elapsed;
    assert!(a
        .rwkv_review_queue_scores(DeckId(1), day)
        .is_some_and(|scores| !scores.is_empty()));
    Ok(())
}

/// A deck scored earlier today whose preparation, when the pick builds its
/// queue, no longer scores: the showing is Kuma's next card,
/// 'fallback:scoring', journaled.
#[test]
fn a_deck_that_stops_scoring_at_the_pick_falls_back() -> Result<()> {
    let (mut col, _dir) = open_with_store("scoring-lost");
    instant_on(&mut col);
    let new = new_cards(&mut col, 1);
    let store = col.showing_store().unwrap();
    let day = col.timing_today()?.days_elapsed;
    store.note_prepared(DeckId(1), day, Readiness::Scored, false);
    force_readiness(&mut col, Some(Readiness::ScoringFailed));
    col.clear_study_queues();
    let showing = expect_showing(current(&mut col)?);
    assert_eq!(
        (served(&showing), showing.fallback_reason.as_str()),
        (new[0], "scoring")
    );
    assert_eq!(codes(&store), vec!["fallback/scoring"]);
    Ok(())
}

/// Plan item 6: once the deck is scored, a review card without an RWKV
/// number follows its due date, as plain Instant does: it is issued
/// unscored, and journaled. A card with a number is issued with it.
#[test]
fn an_unscored_review_card_follows_its_due_date() -> Result<()> {
    let (mut col, _dir) = open_with_store("unscored");
    instant_on(&mut col);
    // Due next week: only its number makes it ready today.
    let scored = CardAdder::new().due_dates(["7"]).add(&mut col)[0].id;
    let unscored = CardAdder::new().due_dates(["0"]).add(&mut col)[0].id;
    let store = col.showing_store().unwrap();
    force_readiness(&mut col, Some(Readiness::Scored));
    col.set_rwkv_review_queue_score_entries(
        DeckId(1),
        [(
            scored,
            RwkvReviewQueueScoreEntry {
                retrievability: 0.5,
                intervening_reviews: None,
                target_retention: Some(0.85),
            },
        )]
        .into_iter()
        .collect(),
    )?;
    let mut rows = Vec::new();
    for _ in 0..2 {
        let showing = expect_showing(current(&mut col)?);
        assert!(!showing.outside_pool);
        assert_eq!(showing.unscored, served(&showing) == unscored);
        rows.push(store.row(showing.number)?.unwrap());
        grade_shown(&mut col, &showing, Rating::Good)?;
        finish_survey(&mut col, showing.number, vec![]);
    }
    rows.sort_by_key(|row| row.card_id != scored);
    assert_eq!(
        (
            rows[0].card_id,
            rows[0].unscored,
            rwkv_r(&store, rows[0].number)
        ),
        (scored, false, Some(0.5))
    );
    assert_eq!(
        (
            rows[1].card_id,
            rows[1].unscored,
            rwkv_r(&store, rows[1].number)
        ),
        (unscored, true, None)
    );
    assert_eq!(rows[1].readiness, "scored");
    assert_eq!(
        journal(&store),
        vec![(
            "fallback".to_string(),
            "unscored".to_string(),
            Some(rows[1].number as i64),
            Some(unscored.0),
            "scored".to_string()
        )]
    );
    Ok(())
}

/// Test 17: an Instant deck with one unseen card. With RWKV's model in, the
/// scoring pass succeeds with nothing to score and installs no scores, and
/// that is ready: the card is issued, 'scored'.
#[test]
fn one_unseen_card_is_ready() -> Result<()> {
    let (mut col, _dir) = open_with_store("one-unseen");
    instant_on(&mut col);
    let card = new_cards(&mut col, 1)[0];
    col.showing_load_test_model()?;
    let showing = expect_showing(current(&mut col)?);
    assert_eq!(served(&showing), card);
    assert!(!showing.unscored && showing.fallback_reason.is_empty());
    let store = col.showing_store().unwrap();
    assert_eq!(store.row(showing.number)?.unwrap().readiness, "scored");
    let day = col.timing_today()?.days_elapsed;
    assert!(col.rwkv_review_queue_scores(DeckId(1), day).is_none());
    assert_eq!(readiness_of(&mut col, DeckId(1)), pb::Readiness::Scored);
    assert!(journal(&store).is_empty(), "{:?}", journal(&store));
    Ok(())
}

/// Test 6: with RWKV-Instant on and its model in, two Goods on one day to a
/// review card are logged Review, then Filtered (RWKV's same-day kind),
/// through showings as through Kuma's own answers, on twin collections. The
/// card is picked by id both times; Kuma's side answers with the same
/// states, which it gives too.
#[test]
fn same_day_kinds_equal_kuma() -> Result<()> {
    let (mut col, dir) = open_fs_test_collection("same-day");
    instant_on(&mut col);
    let card_id = CardAdder::new().due_dates(["0"]).add(&mut col)[0].id;
    let (mut a, mut b) = twin(col, &dir);
    a.showing_load_test_model()?;
    b.showing_load_test_model()?;
    let mut last_at = 0;
    for step in 0..2 {
        pick_next(&mut a, card_id, false);
        same_second();
        let showing = expect_showing(current(&mut a)?);
        assert_eq!(served(&showing), card_id, "step {step}");
        let delivered = showing.queued.as_ref().unwrap();
        // With its queue built, as the delivery builds it: the queue's load
        // balancer takes part in the states.
        b.get_queues()?;
        assert_eq!(
            delivered.cards[0].states.clone().unwrap(),
            b.get_scheduling_states(card_id)?.into(),
            "step {step}"
        );
        last_at = TimestampMillis::now().0.max(last_at + 1);
        let answer = answer_from(delivered, Rating::Good, TimestampMillis(last_at));
        assert_eq!(grade(&mut a, showing.number, answer.clone())?.id, last_at);
        let _ = SchedulerService::answer_card(&mut b, answer)?;
        finish_survey(&mut a, showing.number, vec![]);
    }
    let kinds = |col: &Collection| {
        col.storage
            .get_revlog_entries_for_card(card_id)
            .unwrap()
            .into_iter()
            .filter(|review| review.button_chosen > 0)
            .map(|review| review.review_kind)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        kinds(&a),
        vec![RevlogReviewKind::Review, RevlogReviewKind::Filtered]
    );
    assert_eq!(kinds(&b), kinds(&a));
    assert_same_answer(&a, &b, card_id);
    Ok(())
}

/// Test 18, another deck, with RWKV's model in: the preview prepares that
/// deck (deck_queue), which installs its scores and so drops the live
/// queue. The showing, its row and the shown card are kept, and the next
/// CurrentShowing draws the same card again.
#[test]
fn previewing_another_scored_deck_keeps_the_showing() -> Result<()> {
    let (mut col, _dir) = open_with_store("preview-scored");
    col.set_config_bool(BoolKey::Fsrs, true, false)?;
    new_cards(&mut col, 3);
    let other = DeckAdder::new("other")
        .with_config(|config| config.inner.rwkv_review_instant_order_enabled = true)
        .add(&mut col);
    // Answered a week ago and due today: RWKV scores them.
    let week_ago = TimestampMillis::now().0 - 7 * 86_400_000;
    let mut theirs = Vec::new();
    for offset in 0..4 {
        let card_id = CardAdder::new().deck(other.id).add(&mut col)[0].id;
        let states = col.get_scheduling_states(card_id)?;
        let _ = SchedulerService::answer_card(
            &mut col,
            CardAnswer {
                card_id: card_id.0,
                current_state: Some(states.current.into()),
                new_state: Some(states.good.into()),
                rating: Rating::Good as i32,
                answered_at_millis: week_ago + offset,
                milliseconds_taken: 4_000,
                ..Default::default()
            },
        )?;
        theirs.push(card_id);
    }
    col.set_due_date(&theirs, "0", None)?;
    col.showing_load_test_model()?;
    let showing = expect_showing(current(&mut col)?);
    let card = served(&showing);
    let store = col.showing_store().unwrap();
    let row = store.row(showing.number)?.unwrap();
    assert_eq!(row.readiness, "n/a");
    let shown = col.state.shown_card;
    assert!(col.state.card_queues.is_some());

    let previewed = preview(&mut col, other.id, 3)?;
    assert!(previewed.cards.len() <= 3);
    assert!(listed(&previewed)
        .iter()
        .all(|card_id| theirs.contains(card_id)));
    let day = col.timing_today()?.days_elapsed;
    assert!(col
        .rwkv_review_queue_scores(other.id, day)
        .is_some_and(|scores| !scores.is_empty()));
    assert!(col.state.card_queues.is_none());
    assert_eq!(col.get_current_deck_id(), DeckId(1));
    assert_eq!(col.state.shown_card, shown);
    assert_eq!(store.row(showing.number)?.unwrap(), row);
    assert_eq!(readiness_of(&mut col, other.id), pb::Readiness::Scored);

    let again = expect_showing(current(&mut col)?);
    assert_eq!((again.number, served(&again)), (showing.number, card));
    assert_eq!(pins(&col), (Some(card), Some(card)));
    Ok(())
}

// The survey's events: AppendSurveyEvents, UnsealedSurveyEvents and
// MarkSurveyEventsSealed; and the store's seed.

fn append(
    col: &mut Collection,
    number: u64,
    events: Vec<pb::SurveyEvent>,
) -> Result<pb::AppendSurveyEventsResponse> {
    ShowingService::append_survey_events(col, pb::AppendSurveyEventsRequest { number, events })
}

/// AppendSurveyEvents, which must find the showing and store the events
/// with no clash.
fn append_events(col: &mut Collection, number: u64, events: Vec<pb::SurveyEvent>) {
    let response = append(col, number, events).unwrap();
    assert_ne!(response.state(), pb::ShowingState::NotFound);
    assert!(response.clashes.is_empty(), "{:?}", response.clashes);
}

fn unsealed(col: &mut Collection, limit: u32) -> Result<pb::SurveyEventPage> {
    ShowingService::unsealed_survey_events(col, pb::UnsealedSurveyEventsRequest { limit })
}

fn mark_sealed(col: &mut Collection, through_seq: i64) -> Result<()> {
    ShowingService::mark_survey_events_sealed(
        col,
        pb::MarkSurveyEventsSealedRequest { through_seq },
    )
}

/// An event from the page, sent at `at`.
fn page_event(id: &str, kind: &str, at: i64, body: &str) -> pb::SurveyEvent {
    pb::SurveyEvent {
        id: id.to_string(),
        producer: "page".to_string(),
        kind: kind.to_string(),
        at_millis: at,
        body_json: body.to_string(),
    }
}

/// The events stored, in seq order, as "seq/id/showing/at/body"; a loose
/// event's showing is empty.
fn stored_events(store: &Store) -> Vec<String> {
    let conn = lock(&store.conn);
    let mut stmt = conn
        .prepare(
            "SELECT seq || '/' || id || '/' || coalesce(showing, '') || '/' || at_ms || '/'
               || body
             FROM event ORDER BY seq",
        )
        .unwrap();
    stmt.query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

/// A page's events as seq, showing and id.
fn page_events(page: &pb::SurveyEventPage) -> Vec<(i64, u64, String)> {
    page.events
        .iter()
        .map(|stored| {
            let id = stored.event.as_ref().unwrap().id.clone();
            (stored.seq, stored.showing, id)
        })
        .collect()
}

/// AppendSurveyEvents stores the events on their showing whatever its
/// state, which stays as it is, and gives that state: a late event is kept
/// too. The same events sent again change nothing.
#[test]
fn appended_events_are_stored_on_any_showing_and_leave_its_state() -> Result<()> {
    let (mut col, _dir) = open_with_store("append-states");
    let store = col.showing_store().unwrap();
    let states = [
        ("open", pb::ShowingState::Open),
        ("waiting", pb::ShowingState::Waiting),
        ("finished", pb::ShowingState::Finished),
        ("ended", pb::ShowingState::Ended),
        ("voided", pb::ShowingState::Voided),
        ("lost", pb::ShowingState::Lost),
    ];
    let mut expected = Vec::new();
    for (card_id, (state, given)) in (1..).zip(states) {
        let number = insert_showing(&store, card_id, state) as u64;
        let row = store.row(number)?.unwrap();
        let events = vec![
            page_event(&format!("{state}-q"), "q", 10, r#"{"t":"q"}"#),
            page_event(&format!("{state}-size"), "size", 11, r#"{"t":"size"}"#),
        ];
        let response = append(&mut col, number, events.clone())?;
        assert_eq!(
            (response.state(), response.clashes.len()),
            (given, 0),
            "{state}"
        );
        assert_eq!(append(&mut col, number, events)?, response, "{state}");
        assert_eq!(store.row(number)?.unwrap(), row, "{state}");
        expected.push(format!(
            "{}/{state}-q/{number}/10/{{\"t\":\"q\"}}",
            2 * card_id - 1
        ));
        expected.push(format!(
            "{}/{state}-size/{number}/11/{{\"t\":\"size\"}}",
            2 * card_id
        ));
    }
    assert_eq!(stored_events(&store), expected);
    assert!(journal(&store).is_empty(), "{:?}", journal(&store));
    Ok(())
}

/// AppendSurveyEvents with number 0, a number the store does not hold, or
/// no store: NOT_FOUND, and nothing is stored.
#[test]
fn appended_events_without_their_showing_are_not_stored() -> Result<()> {
    let (mut col, _dir) = open_with_store("append-not-found");
    let store = col.showing_store().unwrap();
    insert_showing(&store, 1, "finished");
    for number in [0, 2, 99] {
        let response = append(&mut col, number, vec![page_event("e1", "q", 10, "{}")])?;
        assert_eq!(
            (response.state(), response.clashes.len()),
            (pb::ShowingState::NotFound, 0),
            "{number}"
        );
    }
    assert_eq!(count(&lock(&store.conn), "event"), 0);
    assert!(journal(&store).is_empty(), "{:?}", journal(&store));

    let mut in_memory = Collection::new();
    let response = append(&mut in_memory, 1, vec![page_event("e1", "q", 10, "{}")])?;
    assert_eq!(response.state(), pb::ShowingState::NotFound);
    Ok(())
}

/// An appended id stored already with another content keeps the first: it
/// is given back as a clash, and journaled, as by FinishSurvey. The same
/// content on another showing is a clash too.
#[test]
fn an_appended_clash_is_returned_and_journaled() -> Result<()> {
    let (mut col, _dir) = open_with_store("append-clash");
    let store = col.showing_store().unwrap();
    let first = insert_showing(&store, 1, "finished") as u64;
    let second = insert_showing(&store, 2, "waiting") as u64;
    append_events(
        &mut col,
        first,
        vec![page_event("e1", "q", 10, r#"{"a":1}"#)],
    );

    let events = vec![
        page_event("e1", "q", 10, r#"{"a":2}"#),
        page_event("e2", "a", 20, "{}"),
    ];
    let response = append(&mut col, first, events)?;
    assert_eq!(response.state(), pb::ShowingState::Finished);
    assert_eq!(response.clashes, vec!["e1".to_string()]);
    let response = append(
        &mut col,
        second,
        vec![page_event("e1", "q", 10, r#"{"a":1}"#)],
    )?;
    assert_eq!(response.state(), pb::ShowingState::Waiting);
    assert_eq!(response.clashes, vec!["e1".to_string()]);
    assert_eq!(
        stored_events(&store),
        [
            format!(r#"1/e1/{first}/10/{{"a":1}}"#),
            format!("2/e2/{first}/20/{{}}")
        ]
    );
    let clash = |number: u64| {
        (
            "error".to_string(),
            "event_clash".to_string(),
            Some(number as i64),
            None,
            "e1".to_string(),
        )
    };
    assert_eq!(journal(&store), vec![clash(first), clash(second)]);
    Ok(())
}

/// A sheet's draft is stored under the sheet's one id. A newer draft, or one
/// sent at the same time, takes the stored one's place: its body, its time,
/// and the next seq, so that the sheet's last state is sealed again. An
/// older one changes nothing. Neither is a clash. The id as a draft of
/// another showing, or as another kind, is one.
#[test]
fn a_newer_draft_replaces_the_stored_one_at_the_next_seq() -> Result<()> {
    let (mut col, _dir) = open_with_store("append-draft");
    let store = col.showing_store().unwrap();
    let number = insert_showing(&store, 1, "waiting") as u64;
    let other = insert_showing(&store, 2, "finished") as u64;
    let draft = |at: i64, body: &str| page_event("s1-k0-draft", "draft", at, body);
    let events = vec![draft(100, "v1"), page_event("q", "q", 90, "{}")];
    append_events(&mut col, number, events);

    let response = append(&mut col, number, vec![draft(200, "v2")])?;
    assert_eq!(
        (response.state(), response.clashes.len()),
        (pb::ShowingState::Waiting, 0)
    );
    let stored = [
        format!("2/q/{number}/90/{{}}"),
        format!("3/s1-k0-draft/{number}/200/v2"),
    ];
    assert_eq!(stored_events(&store), stored);
    assert!(append(&mut col, number, vec![draft(150, "v0")])?
        .clashes
        .is_empty());
    assert_eq!(stored_events(&store), stored);
    append_events(&mut col, number, vec![draft(200, "v3")]);
    let stored = [
        format!("2/q/{number}/90/{{}}"),
        format!("4/s1-k0-draft/{number}/200/v3"),
    ];
    assert_eq!(stored_events(&store), stored);
    assert!(journal(&store).is_empty(), "{:?}", journal(&store));

    let response = append(&mut col, other, vec![draft(300, "v4")])?;
    assert_eq!(response.clashes, vec!["s1-k0-draft".to_string()]);
    let response = append(&mut col, number, vec![page_event("q", "draft", 300, "v4")])?;
    assert_eq!(response.clashes, vec!["q".to_string()]);
    assert_eq!(stored_events(&store), stored);
    assert_eq!(codes(&store), ["error/event_clash", "error/event_clash"]);

    // Sealed, then drawn again: the newer draft is given again.
    mark_sealed(&mut col, 4)?;
    assert!(unsealed(&mut col, 0)?.events.is_empty());
    append_events(&mut col, number, vec![draft(400, "v5")]);
    assert_eq!(
        page_events(&unsealed(&mut col, 0)?),
        vec![(5, number, "s1-k0-draft".to_string())]
    );
    Ok(())
}

/// UnsealedSurveyEvents gives the events in the order they were stored,
/// each with its showing, and the showings they name, in number order: a
/// graded one with its review, button and times; a helped pass with no
/// review, abandoned; one that ended with no answer, with zeros. Its
/// last_seq is its last event's.
#[test]
fn unsealed_events_come_in_seq_order_with_their_showings() -> Result<()> {
    let (mut col, _dir) = open_with_store("unsealed");
    let new = new_cards(&mut col, 3);
    let store = col.showing_store().unwrap();

    let graded = expect_showing(current(&mut col)?);
    let answer = answer_to(&graded, Rating::Hard);
    let review = grade(&mut col, graded.number, answer.clone())?.id;
    append_events(
        &mut col,
        graded.number,
        vec![page_event("g-a", "a", 10, "{}")],
    );
    finish_survey(&mut col, graded.number, vec![event("g-prompt", "{}")]);

    pick_next(&mut col, new[1], true);
    let helped = expect_showing(current(&mut col)?);
    pass_good(&mut col, helped.number);
    append_events(
        &mut col,
        helped.number,
        vec![page_event("h-a", "a", 20, "{}")],
    );
    let abandoned = ShowingService::finish_survey(
        &mut col,
        pb::FinishSurveyRequest {
            number: helped.number,
            events: vec![],
            abandoned: true,
        },
    )?;
    assert_eq!(abandoned.state(), pb::ShowingState::Finished);
    let helped_at = store.row(helped.number)?.unwrap().answered_at.unwrap().0;

    let ended = expect_showing(current(&mut col)?);
    assert_eq!(
        end(&mut col, ended.number, pb::EndReason::Left, "")?,
        pb::ShowingState::Ended
    );
    let late = page_event("e-overlay", "overlay", 30, r#"{"ended":"card"}"#);
    append_events(&mut col, ended.number, vec![late.clone()]);
    // As a grade started with no room for its receipt, and never saved,
    // leaves a showing that then ends: a button, and no answer.
    lock(&store.conn).execute(
        "UPDATE showing SET grade_started = ?1, button = 2, receipt = 0 WHERE number = ?2",
        params![TimestampMillis::now(), ended.number as i64],
    )?;

    let page = unsealed(&mut col, 0)?;
    assert_eq!(
        page_events(&page),
        vec![
            (1, graded.number, "g-a".to_string()),
            (2, graded.number, "g-prompt".to_string()),
            (3, helped.number, "h-a".to_string()),
            (4, ended.number, "e-overlay".to_string()),
        ]
    );
    assert_eq!(page.events[1].event, Some(event("g-prompt", "{}")));
    assert_eq!(page.events[3].event, Some(late));
    assert_eq!(page.last_seq, 4);
    let note_of = |card_id: CardId| col.storage.get_card(card_id).unwrap().unwrap().note_id.0;
    assert_eq!(
        page.showings,
        vec![
            pb::SealedShowing {
                number: graded.number,
                state: pb::ShowingState::Finished as i32,
                card_id: served(&graded).0,
                note_id: note_of(served(&graded)),
                review_id: review,
                button: Rating::Hard as i32,
                milliseconds_taken: 4_000,
                answered_at_millis: answer.answered_at_millis,
                helped: false,
                abandoned: false,
            },
            pb::SealedShowing {
                number: helped.number,
                state: pb::ShowingState::Finished as i32,
                card_id: new[1].0,
                note_id: note_of(new[1]),
                review_id: 0,
                button: Rating::Good as i32,
                milliseconds_taken: 3_000,
                answered_at_millis: helped_at,
                helped: true,
                abandoned: true,
            },
            pb::SealedShowing {
                number: ended.number,
                state: pb::ShowingState::Ended as i32,
                card_id: served(&ended).0,
                note_id: note_of(served(&ended)),
                ..Default::default()
            },
        ]
    );
    Ok(())
}

/// A page holds at most 900 events, the oldest first, also when the limit
/// asked for is 0 or more than 900; a smaller limit is kept.
#[test]
fn an_unsealed_page_holds_at_most_900_events() -> Result<()> {
    let (mut col, _dir) = open_with_store("unsealed-limit");
    let store = col.showing_store().unwrap();
    let number = insert_showing(&store, 1, "finished") as u64;
    let events = (1..=905)
        .map(|seq| page_event(&format!("e{seq}"), "q", seq, "{}"))
        .collect();
    append_events(&mut col, number, events);
    for limit in [0, 900, 1000, u32::MAX] {
        let page = unsealed(&mut col, limit)?;
        let seqs: Vec<i64> = page.events.iter().map(|stored| stored.seq).collect();
        assert_eq!(seqs, (1..=900).collect::<Vec<_>>(), "{limit}");
        assert_eq!(
            (page.last_seq, page.showings.len(), page.showings[0].number),
            (900, 1, number),
            "{limit}"
        );
    }
    let page = unsealed(&mut col, 5)?;
    let first: Vec<_> = (1..=5)
        .map(|seq| (seq, number, format!("e{seq}")))
        .collect();
    assert_eq!((page_events(&page), page.last_seq), (first, 5));
    Ok(())
}

/// MarkSurveyEventsSealed: the next pages give only the later events. A
/// lower mark changes nothing. A mark past the last event stops at it, so
/// that a later event is still given; before any event it stops at 0. The
/// mark survives a restart.
#[test]
fn the_sealed_mark_never_goes_back_and_survives_a_restart() -> Result<()> {
    let (mut col, dir) = open_with_store("sealed-mark");
    let store = col.showing_store().unwrap();
    let number = insert_showing(&store, 1, "finished") as u64;
    let seqs = |col: &mut Collection| -> Vec<i64> {
        let page = unsealed(col, 0).unwrap();
        page.events.iter().map(|stored| stored.seq).collect()
    };
    mark_sealed(&mut col, 10)?;
    assert_eq!(count(&lock(&store.conn), "meta"), 3);
    let events = (1..=5)
        .map(|seq| page_event(&format!("e{seq}"), "q", seq, "{}"))
        .collect();
    append_events(&mut col, number, events);
    assert_eq!(seqs(&mut col), [1, 2, 3, 4, 5]);

    mark_sealed(&mut col, 2)?;
    assert_eq!(seqs(&mut col), [3, 4, 5]);
    for lower in [1, 0, -5] {
        mark_sealed(&mut col, lower)?;
        assert_eq!(seqs(&mut col), [3, 4, 5], "{lower}");
    }
    assert_eq!(meta(&lock(&store.conn), "sealed_through"), "2");

    mark_sealed(&mut col, 100)?;
    assert_eq!(meta(&lock(&store.conn), "sealed_through"), "5");
    let page = unsealed(&mut col, 0)?;
    assert_eq!(
        (page.events.len(), page.showings.len(), page.last_seq),
        (0, 0, 0)
    );
    append_events(&mut col, number, vec![page_event("e6", "q", 6, "{}")]);
    assert_eq!(seqs(&mut col), [6]);

    drop(store);
    let mut col = restart(col, &dir);
    assert_eq!(seqs(&mut col), [6]);
    mark_sealed(&mut col, 6)?;
    assert!(seqs(&mut col).is_empty());
    Ok(())
}

/// The store's seed: written when the store is made, other than 0, given
/// by ShowingStatus, the same after a restart; another store has another.
/// A store made before the seed gets one at its next open, and keeps it.
#[test]
fn the_seed_is_kept_through_restarts_and_differs_between_stores() -> Result<()> {
    let (mut col, dir) = open_with_store("seed");
    let seed = status(&mut col, DeckId(1))?.seed;
    assert_ne!(seed, 0);
    let store = col.showing_store().unwrap();
    assert_eq!(meta(&lock(&store.conn), "seed"), seed.to_string());
    drop(store);
    let mut col = restart(col, &dir);
    assert_eq!(status(&mut col, DeckId(1))?.seed, seed);

    let (mut other, _other_dir) = open_with_store("seed-other");
    assert_ne!(status(&mut other, DeckId(1))?.seed, seed);

    // A store from before the seed.
    let store = col.showing_store().unwrap();
    lock(&store.conn).execute("DELETE FROM meta WHERE key = 'seed'", [])?;
    assert_eq!(status(&mut col, DeckId(1))?.seed, 0);
    drop(store);
    let mut col = restart(col, &dir);
    let given = status(&mut col, DeckId(1))?.seed;
    assert_ne!(given, 0);
    let mut col = restart(col, &dir);
    assert_eq!(status(&mut col, DeckId(1))?.seed, given);
    Ok(())
}

/// With no store: an empty page, a mark that does nothing, and seed 0.
#[test]
fn without_a_store_the_page_is_empty_and_the_seed_0() -> Result<()> {
    let mut col = Collection::new();
    assert_eq!(unsealed(&mut col, 0)?, pb::SurveyEventPage::default());
    mark_sealed(&mut col, 5)?;
    assert_eq!(status(&mut col, DeckId(1))?.seed, 0);
    Ok(())
}

/// AppendSurveyEvents, UnsealedSurveyEvents, MarkSurveyEventsSealed and the
/// seed's read leave the open showing, Kuma's pins, the collection and Undo
/// as they were; the next CurrentShowing draws the same showing.
#[test]
fn the_event_calls_move_no_showing() -> Result<()> {
    let (mut col, _dir) = open_with_store("events-move-nothing");
    new_cards(&mut col, 3);
    let store = col.showing_store().unwrap();
    let finished = insert_showing(&store, 99, "finished") as u64;
    // An open showing whose card is not Kuma's next.
    let outside = CardAdder::new().due_dates(["7"]).add(&mut col)[0].id;
    pick_next(&mut col, outside, false);
    let showing = expect_showing(current(&mut col)?);
    let row = store.row(showing.number)?.unwrap();
    assert_eq!(pins(&col), (Some(outside), Some(outside)));
    let changed = col.storage.get_collection_timestamps()?.collection_change;
    let undo = (col.undo_status().last_step, col.can_undo().cloned());

    let response = append(
        &mut col,
        showing.number,
        vec![page_event("q", "q", 10, "{}")],
    )?;
    assert_eq!(response.state(), pb::ShowingState::Open);
    append_events(
        &mut col,
        finished,
        vec![page_event("late", "overlay", 20, "{}")],
    );
    let page = unsealed(&mut col, 0)?;
    assert_eq!(page.events.len(), 2);
    mark_sealed(&mut col, page.last_seq)?;
    assert_ne!(status(&mut col, DeckId(1))?.seed, 0);

    assert_eq!(pins(&col), (Some(outside), Some(outside)));
    assert_eq!(store.row(showing.number)?.unwrap(), row);
    assert_eq!(current_rows(&store), 1);
    assert_eq!(
        col.storage.get_collection_timestamps()?.collection_change,
        changed
    );
    assert_eq!((col.undo_status().last_step, col.can_undo().cloned()), undo);
    let again = expect_showing(current(&mut col)?);
    assert_eq!((again.number, served(&again)), (showing.number, outside));
    Ok(())
}

// The app's own events and the survey's history: RecordSurveyEvents and
// ReadSurveyEvents.

fn record(
    col: &mut Collection,
    events: Vec<pb::SurveyEvent>,
) -> Result<pb::RecordSurveyEventsResponse> {
    ShowingService::record_survey_events(col, pb::RecordSurveyEventsRequest { events })
}

/// RecordSurveyEvents, which must store the events with no clash.
fn record_events(col: &mut Collection, events: Vec<pb::SurveyEvent>) {
    let response = record(col, events).unwrap();
    assert!(response.stored);
    assert!(response.clashes.is_empty(), "{:?}", response.clashes);
}

fn read(col: &mut Collection, query: pb::ReadSurveyEventsRequest) -> Result<pb::SurveyEventPage> {
    ShowingService::read_survey_events(col, query)
}

/// The seqs of a page read with `query`, in the page's order.
fn read_seqs(col: &mut Collection, query: pb::ReadSurveyEventsRequest) -> Vec<i64> {
    let page = read(col, query).unwrap();
    page.events.iter().map(|stored| stored.seq).collect()
}

/// An event the app makes about no showing, at `at`.
fn app_event(id: &str, kind: &str, at: i64, body: &str) -> pb::SurveyEvent {
    pb::SurveyEvent {
        producer: "app".to_string(),
        ..page_event(id, kind, at, body)
    }
}

/// Seq, showing and id, as `page_events` gives them.
fn event_list(events: &[(i64, u64, &str)]) -> Vec<(i64, u64, String)> {
    events
        .iter()
        .map(|&(seq, showing, id)| (seq, showing, id.to_string()))
        .collect()
}

/// RecordSurveyEvents stores the events loose, with no showing. The same
/// events again change nothing. An id stored already with another content
/// keeps the first, and is a clash, journaled with no showing; so is an id
/// stored on a showing.
#[test]
fn recorded_events_are_loose_and_a_clash_keeps_the_first() -> Result<()> {
    let (mut col, _dir) = open_with_store("record");
    let store = col.showing_store().unwrap();
    let number = insert_showing(&store, 1, "finished") as u64;
    append_events(&mut col, number, vec![page_event("q1", "q", 5, "{}")]);
    let events = vec![
        app_event("sitting-100", "session", 10, r#"{"r":1}"#),
        app_event("day-200", "day", 20, r#"{"r":2}"#),
    ];
    let response = record(&mut col, events.clone())?;
    assert_eq!((response.stored, response.clashes.len()), (true, 0));
    assert_eq!(record(&mut col, events)?, response);
    let mut stored = vec![
        format!("1/q1/{number}/5/{{}}"),
        r#"2/sitting-100//10/{"r":1}"#.to_string(),
        r#"3/day-200//20/{"r":2}"#.to_string(),
    ];
    assert_eq!(stored_events(&store), stored);
    assert!(journal(&store).is_empty(), "{:?}", journal(&store));

    let events = vec![
        app_event("day-200", "day", 20, r#"{"r":3}"#),
        page_event("q1", "q", 5, "{}"),
        app_event("rev-day-200-a", "revision", 30, "{}"),
    ];
    let response = record(&mut col, events)?;
    assert!(response.stored);
    assert_eq!(response.clashes, ["day-200", "q1"]);
    stored.push("4/rev-day-200-a//30/{}".to_string());
    assert_eq!(stored_events(&store), stored);
    let clash = |id: &str| {
        (
            "error".to_string(),
            "event_clash".to_string(),
            None,
            None,
            id.to_string(),
        )
    };
    assert_eq!(journal(&store), vec![clash("day-200"), clash("q1")]);
    Ok(())
}

/// With no store: RecordSurveyEvents stores nothing and says so, and
/// ReadSurveyEvents gives an empty page.
#[test]
fn without_a_store_nothing_is_recorded_or_read() -> Result<()> {
    let mut col = Collection::new();
    let response = record(&mut col, vec![app_event("day-1", "day", 10, "{}")])?;
    assert_eq!(response, pb::RecordSurveyEventsResponse::default());
    let page = read(&mut col, pb::ReadSurveyEventsRequest::default())?;
    assert_eq!(page, pb::SurveyEventPage::default());
    Ok(())
}

/// Recorded events are sealed as the page's are: UnsealedSurveyEvents gives
/// them in the order they were stored, with showing 0, and names no showing
/// for them.
#[test]
fn recorded_events_are_unsealed_with_showing_0() -> Result<()> {
    let (mut col, _dir) = open_with_store("record-unsealed");
    let store = col.showing_store().unwrap();
    let number = insert_showing(&store, 1, "finished") as u64;
    record_events(&mut col, vec![app_event("sitting-1", "session", 10, "{}")]);
    append_events(&mut col, number, vec![page_event("q", "q", 20, "{}")]);
    record_events(&mut col, vec![app_event("day-1", "day", 30, "{}")]);

    let page = unsealed(&mut col, 0)?;
    assert_eq!(
        page_events(&page),
        event_list(&[(1, 0, "sitting-1"), (2, number, "q"), (3, 0, "day-1")])
    );
    let numbers: Vec<u64> = page.showings.iter().map(|row| row.number).collect();
    assert_eq!((numbers, page.last_seq), (vec![number], 3));
    mark_sealed(&mut col, 3)?;
    assert!(unsealed(&mut col, 0)?.events.is_empty());
    Ok(())
}

/// ReadSurveyEvents: each filter, and all of them joined; the time's upper
/// bound is exclusive; the largest seqs first; a limit; the showings named,
/// once each, in number order. With no filter, the page is the unsealed one.
#[test]
fn read_events_match_every_filter() -> Result<()> {
    let (mut col, _dir) = open_with_store("read-filters");
    let store = col.showing_store().unwrap();
    let first = insert_showing(&store, 1, "finished") as u64;
    let second = insert_showing(&store, 2, "waiting") as u64;
    append_events(
        &mut col,
        first,
        vec![
            page_event("1q", "q", 100, "{}"),
            page_event("1a", "a", 200, "{}"),
        ],
    );
    record_events(&mut col, vec![app_event("sitting", "session", 200, "{}")]);
    append_events(
        &mut col,
        second,
        vec![
            page_event("2q", "q", 300, "{}"),
            page_event("2a", "a", 400, "{}"),
        ],
    );
    record_events(&mut col, vec![app_event("day", "day", 500, "{}")]);
    let all = pb::ReadSurveyEventsRequest::default;

    let page = read(&mut col, all())?;
    assert_eq!(page, unsealed(&mut col, 0)?);
    assert_eq!(page.last_seq, 6);
    let numbers: Vec<u64> = page.showings.iter().map(|row| row.number).collect();
    assert_eq!(numbers, [first, second]);

    let cases: Vec<(pb::ReadSurveyEventsRequest, Vec<i64>)> = vec![
        (all(), vec![1, 2, 3, 4, 5, 6]),
        (
            pb::ReadSurveyEventsRequest {
                after_seq: 4,
                ..all()
            },
            vec![5, 6],
        ),
        (
            pb::ReadSurveyEventsRequest {
                from_millis: 200,
                ..all()
            },
            vec![2, 3, 4, 5, 6],
        ),
        (
            pb::ReadSurveyEventsRequest {
                to_millis: 400,
                ..all()
            },
            vec![1, 2, 3, 4],
        ),
        (
            pb::ReadSurveyEventsRequest {
                from_millis: 200,
                to_millis: 400,
                ..all()
            },
            vec![2, 3, 4],
        ),
        (
            pb::ReadSurveyEventsRequest {
                kinds: vec!["a".to_string()],
                ..all()
            },
            vec![2, 5],
        ),
        (
            pb::ReadSurveyEventsRequest {
                kinds: vec!["session".to_string(), "day".to_string()],
                ..all()
            },
            vec![3, 6],
        ),
        (
            pb::ReadSurveyEventsRequest {
                showing: first,
                ..all()
            },
            vec![1, 2],
        ),
        (
            pb::ReadSurveyEventsRequest {
                showing: 99,
                ..all()
            },
            vec![],
        ),
        (
            pb::ReadSurveyEventsRequest {
                after_seq: 1,
                from_millis: 200,
                to_millis: 400,
                kinds: vec!["a".to_string(), "q".to_string()],
                showing: second,
                ..all()
            },
            vec![4],
        ),
        (
            pb::ReadSurveyEventsRequest {
                newest_first: true,
                ..all()
            },
            vec![6, 5, 4, 3, 2, 1],
        ),
        (
            pb::ReadSurveyEventsRequest {
                after_seq: 4,
                newest_first: true,
                ..all()
            },
            vec![6, 5],
        ),
        (
            pb::ReadSurveyEventsRequest { limit: 2, ..all() },
            vec![1, 2],
        ),
        (
            pb::ReadSurveyEventsRequest {
                limit: 2,
                newest_first: true,
                ..all()
            },
            vec![6, 5],
        ),
    ];
    for (query, seqs) in cases {
        assert_eq!(read_seqs(&mut col, query.clone()), seqs, "{query:?}");
    }

    // The largest seq first: last_seq is still the page's largest, and the
    // showings stay in number order.
    let page = read(
        &mut col,
        pb::ReadSurveyEventsRequest {
            newest_first: true,
            limit: 3,
            ..all()
        },
    )?;
    assert_eq!(
        page_events(&page),
        event_list(&[(6, 0, "day"), (5, second, "2a"), (4, second, "2q")])
    );
    let numbers: Vec<u64> = page.showings.iter().map(|row| row.number).collect();
    assert_eq!((numbers, page.last_seq), (vec![second], 6));
    let loose = read(
        &mut col,
        pb::ReadSurveyEventsRequest {
            kinds: vec!["day".to_string()],
            ..all()
        },
    )?;
    assert_eq!((loose.showings.len(), loose.last_seq), (0, 6));
    Ok(())
}

/// A page read holds at most 900 events, also when the limit asked for is 0
/// or more than 900; the rest come after its last_seq.
#[test]
fn a_read_page_holds_at_most_900_events() -> Result<()> {
    let (mut col, _dir) = open_with_store("read-limit");
    let events = (1..=905)
        .map(|seq| app_event(&format!("e{seq}"), "day", seq, "{}"))
        .collect();
    assert!(record(&mut col, events)?.clashes.is_empty());
    for limit in [0, 900, 1000, u32::MAX] {
        let page = read(
            &mut col,
            pb::ReadSurveyEventsRequest {
                limit,
                ..Default::default()
            },
        )?;
        let seqs: Vec<i64> = page.events.iter().map(|stored| stored.seq).collect();
        assert_eq!(
            (seqs, page.last_seq),
            ((1..=900).collect::<Vec<_>>(), 900),
            "{limit}"
        );
    }
    let rest = pb::ReadSurveyEventsRequest {
        after_seq: 900,
        ..Default::default()
    };
    assert_eq!(read_seqs(&mut col, rest), [901, 902, 903, 904, 905]);
    Ok(())
}

/// ReadSurveyEvents gives sealed events as well, and a sheet's draft once,
/// at its newest seq. Reading and recording move neither the sealed mark,
/// the open showing, Kuma's pins, the collection nor Undo; the next
/// CurrentShowing draws the same showing.
#[test]
fn reading_and_recording_move_nothing() -> Result<()> {
    let (mut col, _dir) = open_with_store("read-moves-nothing");
    new_cards(&mut col, 3);
    let store = col.showing_store().unwrap();
    let finished = insert_showing(&store, 99, "finished") as u64;
    append_events(
        &mut col,
        finished,
        vec![
            page_event("late", "overlay", 20, "{}"),
            page_event("s1-draft", "draft", 21, "v1"),
        ],
    );
    mark_sealed(&mut col, 2)?;
    // An open showing whose card is not Kuma's next.
    let outside = CardAdder::new().due_dates(["7"]).add(&mut col)[0].id;
    pick_next(&mut col, outside, false);
    let showing = expect_showing(current(&mut col)?);
    let row = store.row(showing.number)?.unwrap();
    let changed = col.storage.get_collection_timestamps()?.collection_change;
    let undo = (col.undo_status().last_step, col.can_undo().cloned());

    assert!(record(&mut col, vec![app_event("day-1", "day", 30, "{}")])?.stored);
    append_events(
        &mut col,
        finished,
        vec![page_event("s1-draft", "draft", 40, "v2")],
    );
    let page = read(&mut col, pb::ReadSurveyEventsRequest::default())?;
    assert_eq!(
        page_events(&page),
        event_list(&[
            (1, finished, "late"),
            (3, 0, "day-1"),
            (4, finished, "s1-draft")
        ])
    );
    assert_eq!(page.events[2].event.as_ref().unwrap().body_json, "v2");
    assert_eq!(meta(&lock(&store.conn), "sealed_through"), "2");
    assert_eq!(
        page_events(&unsealed(&mut col, 0)?),
        event_list(&[(3, 0, "day-1"), (4, finished, "s1-draft")])
    );

    assert_eq!(pins(&col), (Some(outside), Some(outside)));
    assert_eq!(store.row(showing.number)?.unwrap(), row);
    assert_eq!(current_rows(&store), 1);
    assert_eq!(
        col.storage.get_collection_timestamps()?.collection_change,
        changed
    );
    assert_eq!((col.undo_status().last_step, col.can_undo().cloned()), undo);
    let again = expect_showing(current(&mut col)?);
    assert_eq!((again.number, served(&again)), (showing.number, outside));
    Ok(())
}

/// The events' time index is made at open, outside the schema steps:
/// user_version stays 1, and a store that lacks it gets it at its next open.
#[test]
fn the_event_time_index_is_made_at_open() -> Result<()> {
    let (mut col, dir) = open_with_store("event-index");
    let indexed = |store: &Store| -> i64 {
        lock(&store.conn)
            .query_row(
                "SELECT count(*) FROM sqlite_master
                 WHERE type = 'index' AND name = 'event_at' AND tbl_name = 'event'",
                [],
                |row| row.get(0),
            )
            .unwrap()
    };
    let store = col.showing_store().unwrap();
    assert_eq!((indexed(&store), user_version(&lock(&store.conn))), (1, 1));
    lock(&store.conn).execute_batch("DROP INDEX event_at")?;
    assert_eq!(indexed(&store), 0);
    drop(store);

    let mut col = restart(col, &dir);
    let store = col.showing_store().unwrap();
    assert_eq!((indexed(&store), user_version(&lock(&store.conn))), (1, 1));
    Ok(())
}
