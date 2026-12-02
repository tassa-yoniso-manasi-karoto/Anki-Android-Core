// Copyright: Anki Software, LLC and contributors
// License: GNU AGPL, version 3 or later; http://www.gnu.org/licenses/agpl.html

//! The store: one SQLite file at a path the app gives (showings.sqlite beside
//! the collection, never in the media folder), on a connection of its own. It
//! is never attached to the collection: a failed attach deletes the file
//! (storage/sqlite.rs), and an attached file shares the collection's
//! savepoints.
//!
//! A process registry keyed by the collection's path holds the open store, so
//! it survives every rebuild of the collection: a full sync builds it again
//! from the same paths (backend/sync.rs). A process restart empties the
//! registry, and the app opens the store again.
//!
//! Lock order: the collection, then the registry (only to clone the Arc),
//! then the session, then the connection. Never hold the session or the
//! connection across a call into Kuma's code.

use std::collections::BTreeSet;
use std::io::Read;
use std::path::Path;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::PoisonError;
use std::time::Duration;

use anki_io::atomic_rename;
use anki_io::new_tempfile_in_parent_of;
use anki_io::FileIoError;
use anki_io::FileOp;
use anki_proto::scheduler::queued_cards::Queue;
use anki_proto::showing::ReadSurveyEventsRequest;
use anki_proto::showing::SurveyEvent;
use rusqlite::params;
use rusqlite::params_from_iter;
use rusqlite::types::Value;
use rusqlite::Connection;
use rusqlite::ErrorCode;
use rusqlite::OptionalExtension;
use rusqlite::TransactionBehavior;

use super::Ending;
use super::Session;
use crate::error::DbErrorKind;
use crate::prelude::*;
use crate::revlog::RevlogEntry;
use crate::scheduler::queue::QueueEntryKind;

/// The schema, one step per version. `PRAGMA user_version` counts the steps
/// applied, and each step runs in one transaction with its bump. Steps are
/// only ever added. The round's own tables (trial_*) are versioned apart,
/// under meta 'trial_schema'. Code ignores the tables it does not know.
pub(crate) const MIGRATIONS: &[&str] = &[SCHEMA_1];

/// Times are unix milliseconds unless marked.
const SCHEMA_1: &str = "
CREATE TABLE meta (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
) WITHOUT ROWID;
CREATE TABLE showing (
  number INTEGER PRIMARY KEY AUTOINCREMENT,
  state TEXT NOT NULL CHECK (
    state IN ('open', 'waiting', 'finished', 'ended', 'voided', 'lost')
  ),
  card_id INTEGER NOT NULL,
  note_id INTEGER NOT NULL,
  root_deck_id INTEGER NOT NULL,
  -- 'pool' or 'outside'
  origin TEXT NOT NULL,
  -- 'next' or 'forced'
  reason TEXT NOT NULL,
  -- the QueuedCards.Queue served
  kind INTEGER NOT NULL,
  card_type INTEGER NOT NULL,
  -- seconds
  card_mtime INTEGER NOT NULL,
  -- 'n/a', 'scored' or 'fallback:<why>'
  readiness TEXT NOT NULL,
  unscored INTEGER NOT NULL DEFAULT 0,
  rwkv_r REAL,
  helped INTEGER NOT NULL DEFAULT 0,
  -- the voided showing this one replaces
  replaces INTEGER,
  issued_at INTEGER NOT NULL,
  -- written only when the receipt had no room
  grade_started INTEGER,
  -- 1: the card's custom data holds the number; 0: it had no room
  receipt INTEGER,
  -- NULL for a helped pass (UNIQUE admits many NULLs)
  review_id INTEGER UNIQUE,
  -- the CardAnswer.Rating
  button INTEGER,
  answer_ms INTEGER,
  answered_at INTEGER,
  survey_plan TEXT,
  finished_at INTEGER,
  abandoned INTEGER,
  ended_at INTEGER,
  end_reason TEXT,
  end_note TEXT
);
CREATE INDEX showing_card ON showing (card_id);
CREATE INDEX showing_current ON showing (state)
WHERE state IN ('open', 'waiting');
CREATE TABLE event (
  -- the cursor of EventsSince
  seq INTEGER PRIMARY KEY,
  id TEXT NOT NULL UNIQUE,
  producer TEXT NOT NULL,
  showing INTEGER,
  kind TEXT NOT NULL,
  at_ms INTEGER NOT NULL,
  body TEXT NOT NULL
);
CREATE TABLE journal (
  id INTEGER PRIMARY KEY,
  at_ms INTEGER NOT NULL,
  kind TEXT NOT NULL,
  code TEXT NOT NULL,
  showing INTEGER,
  card_id INTEGER,
  detail TEXT NOT NULL
);
";

/// How long a write waits for another connection to the store.
const BUSY_TIMEOUT: Duration = Duration::from_millis(2000);

/// The open stores, by collection path (`Collection::col_path`), as BUILDING
/// in rwkv/offline.rs keeps the runtime being built.
static STORES: Mutex<Vec<(PathBuf, Arc<Store>)>> = Mutex::new(Vec::new());

pub(crate) struct Store {
    /// The store's own file.
    pub(crate) path: PathBuf,
    pub(crate) conn: Mutex<Connection>,
    pub(crate) session: Mutex<Session>,
}

/// What a journal line is about: its `kind` column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JournalKind {
    /// A call refused with `InvalidInput("showing: <code>")`.
    Refusal,
    /// Kuma's own behaviour was used instead.
    Fallback,
    /// A showing found again after a restart.
    Recovery,
    /// A showing marked lost.
    Lost,
    /// A limit was reached, such as no room for the receipt.
    Limit,
    /// An internal error in showing code.
    Error,
    /// An Undo that touched a showing.
    Undo,
    /// The store itself, such as a corrupt file set aside.
    Store,
}

impl JournalKind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            JournalKind::Refusal => "refusal",
            JournalKind::Fallback => "fallback",
            JournalKind::Recovery => "recovery",
            JournalKind::Lost => "lost",
            JournalKind::Limit => "limit",
            JournalKind::Error => "error",
            JournalKind::Undo => "undo",
            JournalKind::Store => "store",
        }
    }
}

/// A showing's `state`. The last four are final.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RowState {
    /// Issued, not answered yet: served again at every CurrentShowing.
    Open,
    /// Graded or helped-passed; its survey is pending.
    Waiting,
    Finished,
    /// Ended with no answer.
    Ended,
    /// Its answer was undone.
    Voided,
    Lost,
}

impl RowState {
    fn parse(text: &str) -> Option<RowState> {
        Some(match text {
            "open" => RowState::Open,
            "waiting" => RowState::Waiting,
            "finished" => RowState::Finished,
            "ended" => RowState::Ended,
            "voided" => RowState::Voided,
            "lost" => RowState::Lost,
            _ => return None,
        })
    }
}

/// Where an issued card came from: Kuma's queue of the root (pool), or
/// elsewhere (outside).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Origin {
    Pool,
    Outside,
}

impl Origin {
    fn as_str(self) -> &'static str {
        match self {
            Origin::Pool => "pool",
            Origin::Outside => "outside",
        }
    }
}

/// Why a card was picked: it is the next one, or it must come now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PickReason {
    Next,
    Forced,
}

impl PickReason {
    fn as_str(self) -> &'static str {
        match self {
            PickReason::Next => "next",
            PickReason::Forced => "forced",
        }
    }
}

/// What an issue stores.
pub(crate) struct NewShowing<'a> {
    pub(crate) card: &'a Card,
    /// The session's deck when it was issued.
    pub(crate) root: DeckId,
    pub(crate) origin: Origin,
    pub(crate) reason: PickReason,
    pub(crate) kind: QueueEntryKind,
    /// 'n/a', 'scored' or 'fallback:<why>'.
    pub(crate) readiness: &'a str,
    /// A review card with no RWKV number on an Instant root.
    pub(crate) unscored: bool,
    /// The card's RWKV retrievability, when the root's scores hold one.
    pub(crate) rwkv_r: Option<f32>,
    pub(crate) helped: bool,
}

/// What a grade or a helped pass stores, as the showing starts waiting for
/// its survey.
pub(crate) struct Answered<'a> {
    /// The CardAnswer.Rating.
    pub(crate) button: i32,
    pub(crate) answer_ms: u32,
    pub(crate) answered_at: TimestampMillis,
    pub(crate) survey_plan: &'a str,
}

/// What FinishSurvey found and did.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Finish {
    /// The showing's state afterwards; None when there is no such showing.
    pub(crate) state: Option<RowState>,
    pub(crate) finished_at: Option<TimestampMillis>,
    /// The ids of events already stored with another content.
    pub(crate) clashes: Vec<String>,
}

/// An event as the store holds it, with its place in the order of storing.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct StoredEvent {
    pub(crate) seq: i64,
    /// The showing it is stored on.
    pub(crate) showing: Option<u64>,
    pub(crate) event: SurveyEvent,
}

/// A stored showing, with the columns the calls read.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ShowingRow {
    pub(crate) number: u64,
    pub(crate) state: RowState,
    pub(crate) card_id: CardId,
    pub(crate) note_id: NoteId,
    pub(crate) root_deck_id: DeckId,
    pub(crate) origin: Origin,
    /// The queue the card was served as.
    pub(crate) kind: QueueEntryKind,
    pub(crate) card_mtime: TimestampSecs,
    pub(crate) readiness: String,
    pub(crate) unscored: bool,
    pub(crate) helped: bool,
    pub(crate) replaces: Option<u64>,
    pub(crate) issued_at: TimestampMillis,
    /// None for a helped pass.
    pub(crate) review_id: Option<RevlogId>,
    /// The CardAnswer.Rating.
    pub(crate) button: Option<i32>,
    pub(crate) answer_ms: Option<u32>,
    pub(crate) answered_at: Option<TimestampMillis>,
    pub(crate) survey_plan: Option<String>,
    /// When a grade whose receipt had no room was about to be saved.
    pub(crate) grade_started: Option<TimestampMillis>,
    /// Whether the card's custom data holds the showing's number.
    pub(crate) receipt: Option<bool>,
    pub(crate) finished_at: Option<TimestampMillis>,
    pub(crate) abandoned: Option<bool>,
}

const ROW_COLUMNS: &str = "number, state, card_id, note_id, root_deck_id, origin, kind,
  card_mtime, readiness, unscored, helped, replaces, issued_at, review_id, button,
  answer_ms, answered_at, survey_plan, grade_started, receipt, finished_at, abandoned";

fn row_to_showing(row: &rusqlite::Row) -> rusqlite::Result<ShowingRow> {
    let state: String = row.get(1)?;
    let origin: String = row.get(5)?;
    let kind: i32 = row.get(6)?;
    Ok(ShowingRow {
        number: row.get::<_, i64>(0)? as u64,
        state: RowState::parse(&state).ok_or_else(|| bad_value(1, "state", &state))?,
        card_id: row.get(2)?,
        note_id: row.get(3)?,
        root_deck_id: row.get(4)?,
        origin: match origin.as_str() {
            "pool" => Origin::Pool,
            "outside" => Origin::Outside,
            other => return Err(bad_value(5, "origin", other)),
        },
        kind: queue_kind(kind).ok_or_else(|| bad_value(6, "kind", &kind.to_string()))?,
        card_mtime: row.get(7)?,
        readiness: row.get(8)?,
        unscored: row.get(9)?,
        helped: row.get(10)?,
        replaces: row.get::<_, Option<i64>>(11)?.map(|number| number as u64),
        issued_at: row.get(12)?,
        review_id: row.get(13)?,
        button: row.get(14)?,
        answer_ms: row.get(15)?,
        answered_at: row.get(16)?,
        survey_plan: row.get(17)?,
        grade_started: row.get(18)?,
        receipt: row.get(19)?,
        finished_at: row.get(20)?,
        abandoned: row.get(21)?,
    })
}

fn bad_value(column: usize, what: &str, value: &str) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(
        column,
        rusqlite::types::Type::Text,
        format!("bad showing {what} {value:?}").into(),
    )
}

/// The `kind` column: the QueuedCards.Queue served.
fn queue_number(kind: QueueEntryKind) -> i32 {
    Queue::from(kind) as i32
}

fn queue_kind(number: i32) -> Option<QueueEntryKind> {
    Some(match Queue::try_from(number).ok()? {
        Queue::New => QueueEntryKind::New,
        Queue::Learning => QueueEntryKind::Learning,
        Queue::Review => QueueEntryKind::Review,
    })
}

/// Locks, also after a panic elsewhere: a poisoned lock must not stop the
/// study screen.
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The store registered for this collection path.
pub(crate) fn registered(col_path: &Path) -> Option<Arc<Store>> {
    lock(&STORES)
        .iter()
        .find(|(path, _)| path == col_path)
        .map(|(_, store)| store.clone())
}

/// Registers the store of this collection path, in place of any other.
pub(crate) fn register(col_path: &Path, store: Arc<Store>) {
    let mut stores = lock(&STORES);
    let replaced = stores
        .iter()
        .position(|(path, _)| path == col_path)
        .map(|index| stores.swap_remove(index));
    stores.push((col_path.to_owned(), store));
    drop(stores);
    // A replaced store closes here, outside the registry's lock.
    drop(replaced);
}

/// What a process exit does to the registry, for this collection path only.
#[cfg(test)]
pub(crate) fn forget(col_path: &Path) {
    let forgotten = {
        let mut stores = lock(&STORES);
        stores
            .iter()
            .position(|(path, _)| path == col_path)
            .map(|index| stores.swap_remove(index))
    };
    drop(forgotten);
}

/// Why a store could not be opened.
#[derive(Debug)]
pub(super) enum Opening {
    Sqlite(rusqlite::Error),
    /// The store's version is newer than the steps this code knows.
    TooNew(i64),
}

impl From<rusqlite::Error> for Opening {
    fn from(err: rusqlite::Error) -> Self {
        Opening::Sqlite(err)
    }
}

impl From<Opening> for AnkiError {
    fn from(err: Opening) -> Self {
        match err {
            Opening::Sqlite(err) => err.into(),
            Opening::TooNew(version) => AnkiError::db_error(
                format!(
                    "showing store version {version}, newer than {}",
                    MIGRATIONS.len()
                ),
                DbErrorKind::FileTooNew,
            ),
        }
    }
}

impl Store {
    /// Opens the store at `path`, creating it if needed, migrates it and
    /// writes its meta. A file without SQLite's header, or one SQLite finds
    /// corrupt or not a database, is renamed `<name>.corrupt-<ms>`, with its
    /// -wal and -shm, and a fresh store takes its place; the journal says so.
    /// Any other error is returned, as is a store newer than this code, which
    /// is left untouched. Nothing is ever deleted.
    pub(crate) fn open(path: &Path, col_crt: TimestampSecs) -> Result<Store> {
        let failure = if lacks_sqlite_header(path) {
            "file is not a database (no SQLite header)".to_string()
        } else {
            match open_connection(path, col_crt) {
                Ok(conn) => return Ok(Store::new(path, conn)),
                Err(Opening::Sqlite(err)) if is_corrupt(&err) => err.to_string(),
                Err(err) => return Err(err.into()),
            }
        };
        let aside = set_aside(path)?;
        let conn = open_connection(path, col_crt)?;
        insert_journal(
            &conn,
            JournalKind::Store,
            "reset",
            None,
            None,
            &format!("{failure}; the file was renamed {}", aside.display()),
        )?;
        Ok(Store::new(path, conn))
    }

    fn new(path: &Path, conn: Connection) -> Store {
        Store {
            path: path.to_owned(),
            conn: Mutex::new(conn),
            session: Mutex::new(Session::default()),
        }
    }

    /// Makes this Collection instance the session's owner. True when the
    /// session was reset for it.
    pub(crate) fn claim(&self, instance: &Arc<()>) -> bool {
        lock(&self.session).adopt(instance)
    }

    /// The card the tests ask the next issue to pick by id, taken. Always
    /// None outside tests.
    pub(crate) fn take_next_pick(&self) -> Option<(CardId, bool)> {
        #[cfg(test)]
        {
            lock(&self.session).next_pick.take()
        }
        #[cfg(not(test))]
        {
            None
        }
    }

    /// Whether the tests set this failpoint, which is then taken.
    #[cfg(test)]
    pub(crate) fn failpoint(&self, at: super::Failpoint) -> bool {
        let mut session = lock(&self.session);
        let reached = session.failpoint == Some(at);
        if reached {
            session.failpoint = None;
        }
        reached
    }

    /// Writes a journal line. Never fails: an error goes to tracing.
    pub(crate) fn journal(
        &self,
        kind: JournalKind,
        code: &str,
        showing: Option<u64>,
        card_id: Option<CardId>,
        detail: &str,
    ) {
        let written = insert_journal(&lock(&self.conn), kind, code, showing, card_id, detail);
        if let Err(err) = written {
            tracing::warn!(
                ?err,
                kind = kind.as_str(),
                code,
                ?showing,
                ?card_id,
                detail,
                "showing journal line not written"
            );
        }
    }

    /// Whether `path` is the store's own file.
    pub(crate) fn is_own_file(&self, path: &Path) -> bool {
        path == self.path || same_file::is_same_file(path, &self.path).unwrap_or(false)
    }

    /// Copies the store to `dest`: VACUUM INTO a new empty file beside
    /// `dest`, then an atomic rename over it. VACUUM INTO reads through this
    /// connection, so rows still in the WAL are copied too; a plain copy of
    /// the file can miss them. It needs no rusqlite feature (`backup` is off).
    /// Never onto the store itself: BackupStore refuses that first, and
    /// journals it.
    pub(crate) fn backup(&self, dest: &Path) -> Result<()> {
        if self.is_own_file(dest) {
            invalid_input!("showing: backup_onto_store");
        }
        let conn = lock(&self.conn);
        let tmp = new_tempfile_in_parent_of(dest)?;
        let tmp_path = tmp
            .path()
            .to_str()
            .or_invalid("showing: backup path is not UTF-8")?;
        conn.execute("VACUUM INTO ?1", [tmp_path])?;
        atomic_rename(tmp, dest, true)?;
        Ok(())
    }

    /// The current showing: the open or the waiting one. There is at most
    /// one.
    pub(crate) fn current(&self) -> Result<Option<ShowingRow>> {
        let conn = lock(&self.conn);
        let row = conn
            .prepare_cached(&format!(
                "SELECT {ROW_COLUMNS} FROM showing WHERE state IN ('open', 'waiting')
                 ORDER BY number DESC LIMIT 1"
            ))?
            .query_row([], row_to_showing)
            .optional()?;
        Ok(row)
    }

    pub(crate) fn row(&self, number: u64) -> Result<Option<ShowingRow>> {
        let conn = lock(&self.conn);
        let row = conn
            .prepare_cached(&format!(
                "SELECT {ROW_COLUMNS} FROM showing WHERE number = ?1"
            ))?
            .query_row([number as i64], row_to_showing)
            .optional()?;
        Ok(row)
    }

    /// Issues a showing: one transaction, begun IMMEDIATE, inserts the open
    /// row and takes the next number. An error while another showing is
    /// current.
    pub(crate) fn issue(&self, new: &NewShowing) -> Result<ShowingRow> {
        let mut conn = lock(&self.conn);
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let current: i64 = tx.query_row(
            "SELECT count(*) FROM showing WHERE state IN ('open', 'waiting')",
            [],
            |row| row.get(0),
        )?;
        if current > 0 {
            invalid_input!("bug: a showing is already current");
        }
        tx.execute(
            "INSERT INTO showing (state, card_id, note_id, root_deck_id, origin, reason,
               kind, card_type, card_mtime, readiness, unscored, rwkv_r, helped, issued_at)
             VALUES ('open', ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
            params![
                new.card.id,
                new.card.note_id,
                new.root,
                new.origin.as_str(),
                new.reason.as_str(),
                queue_number(new.kind),
                new.card.ctype as i32,
                new.card.mtime,
                new.readiness,
                new.unscored,
                new.rwkv_r.map(f64::from),
                new.helped,
                TimestampMillis::now(),
            ],
        )?;
        let row = tx.query_row(
            &format!("SELECT {ROW_COLUMNS} FROM showing WHERE number = ?1"),
            [tx.last_insert_rowid()],
            row_to_showing,
        )?;
        tx.commit()?;
        Ok(row)
    }

    /// Ends an open showing, with a note if one is given. False when it was
    /// not open.
    pub(crate) fn end_open(&self, number: u64, ending: Ending, note: Option<&str>) -> Result<bool> {
        let changed = lock(&self.conn)
            .prepare_cached(
                "UPDATE showing SET state = 'ended', ended_at = ?2, end_reason = ?3,
                   end_note = ?4
                 WHERE number = ?1 AND state = 'open'",
            )?
            .execute(params![
                number as i64,
                TimestampMillis::now(),
                ending.as_str(),
                note
            ])?;
        Ok(changed > 0)
    }

    /// Gives a final showing that has no note this one.
    pub(crate) fn add_end_note(&self, number: u64, note: &str) -> Result<()> {
        lock(&self.conn)
            .prepare_cached(
                "UPDATE showing SET end_note = ?2
                 WHERE number = ?1 AND end_note IS NULL
                   AND state IN ('finished', 'ended', 'voided', 'lost')",
            )?
            .execute(params![number as i64, note])?;
        Ok(())
    }

    /// Marks a waiting showing lost, and journals it, in one transaction.
    pub(crate) fn mark_lost(&self, number: u64, card_id: CardId, code: &str) -> Result<()> {
        let mut conn = lock(&self.conn);
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let changed = tx.execute(
            "UPDATE showing SET state = 'lost' WHERE number = ?1 AND state = 'waiting'",
            [number as i64],
        )?;
        if changed > 0 {
            insert_journal(
                &tx,
                JournalKind::Lost,
                code,
                Some(number),
                Some(card_id),
                "",
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// A grade whose receipt has no room is about to be saved: its start
    /// (the answer's time) and its button, by which the review log can find
    /// it if its reply is lost, and the journal line, in one transaction.
    pub(crate) fn grade_started(
        &self,
        number: u64,
        card_id: CardId,
        at: TimestampMillis,
        button: i32,
        detail: &str,
    ) -> Result<()> {
        let mut conn = lock(&self.conn);
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "UPDATE showing SET grade_started = ?2, button = ?3, receipt = 0
             WHERE number = ?1 AND state = 'open'",
            params![number as i64, at, button],
        )?;
        insert_journal(
            &tx,
            JournalKind::Limit,
            "no_room",
            Some(number),
            Some(card_id),
            detail,
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Kuma refused the grade: what `grade_started` wrote goes, so that no
    /// later answer by another path can be credited to this showing, and the
    /// journal line, in one transaction. The showing stays open.
    pub(crate) fn grade_failed(&self, number: u64, card_id: CardId, detail: &str) -> Result<()> {
        let mut conn = lock(&self.conn);
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        clear_grade_start(&tx, number)?;
        insert_journal(
            &tx,
            JournalKind::Error,
            "answer_failed",
            Some(number),
            Some(card_id),
            detail,
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Resolve found that a grade whose start was stored never reached
    /// Kuma's answer: no review of it is in the log, and the card is as it
    /// was issued (a process killed in between). As when Kuma refuses a
    /// grade, what `grade_started` wrote goes, and the journal says so
    /// (recovery/not_saved), in one transaction. The showing stays open.
    pub(crate) fn grade_not_saved(&self, number: u64, card_id: CardId) -> Result<()> {
        let mut conn = lock(&self.conn);
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if clear_grade_start(&tx, number)? > 0 {
            insert_journal(
                &tx,
                JournalKind::Recovery,
                "not_saved",
                Some(number),
                Some(card_id),
                "",
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// FinishSurvey of showing `number` could not be saved in the store.
    pub(crate) fn note_finish_failed(&self, number: u64) {
        lock(&self.session).finish_failed = Some(number);
    }

    /// The showing whose FinishSurvey could not be saved in this session.
    pub(crate) fn finish_failed(&self) -> Option<u64> {
        lock(&self.session).finish_failed
    }

    /// A graded showing waits for its survey, with its review and whether its
    /// receipt is in the card. False when it was not open.
    pub(crate) fn graded(
        &self,
        number: u64,
        review_id: RevlogId,
        receipt: bool,
        answered: &Answered,
    ) -> Result<bool> {
        let changed = lock(&self.conn)
            .prepare_cached(
                "UPDATE showing SET state = 'waiting', review_id = ?2, receipt = ?3,
                   button = ?4, answer_ms = ?5, answered_at = ?6, survey_plan = ?7
                 WHERE number = ?1 AND state = 'open'",
            )?
            .execute(params![
                number as i64,
                review_id,
                receipt,
                answered.button,
                answered.answer_ms,
                answered.answered_at,
                answered.survey_plan,
            ])?;
        Ok(changed > 0)
    }

    /// A helped showing was passed: it waits for its survey, with no review.
    /// False when it was not open and helped.
    pub(crate) fn helped_passed(&self, number: u64, answered: &Answered) -> Result<bool> {
        let changed = lock(&self.conn)
            .prepare_cached(
                "UPDATE showing SET state = 'waiting', button = ?2, answer_ms = ?3,
                   answered_at = ?4, survey_plan = ?5
                 WHERE number = ?1 AND state = 'open' AND helped = 1",
            )?
            .execute(params![
                number as i64,
                answered.button,
                answered.answer_ms,
                answered.answered_at,
                answered.survey_plan,
            ])?;
        Ok(changed > 0)
    }

    /// FinishSurvey, in one transaction. A waiting showing is finished, with
    /// its events. A finished one is left as it is, and nothing is written,
    /// so that a second call gives the first one's result. A voided, lost or
    /// ended one keeps its state, and its events are stored. An open one is
    /// left as it is, for the caller to refuse.
    pub(crate) fn finish(
        &self,
        number: u64,
        events: &[SurveyEvent],
        abandoned: bool,
    ) -> Result<Finish> {
        let mut conn = lock(&self.conn);
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let found: Option<(String, Option<TimestampMillis>)> = tx
            .query_row(
                "SELECT state, finished_at FROM showing WHERE number = ?1",
                [number as i64],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let Some((state, finished_at)) = found else {
            return Ok(Finish {
                state: None,
                finished_at: None,
                clashes: Vec::new(),
            });
        };
        let state = RowState::parse(&state).ok_or_else(|| bad_value(0, "state", &state))?;
        let mut finish = Finish {
            state: Some(state),
            finished_at,
            clashes: Vec::new(),
        };
        match state {
            RowState::Open => return Ok(finish),
            RowState::Finished => {
                finish.clashes = store_events(&tx, Some(number), events, false)?;
                return Ok(finish);
            }
            RowState::Waiting => {
                finish.clashes = store_events(&tx, Some(number), events, true)?;
                let now = TimestampMillis::now();
                tx.execute(
                    "UPDATE showing SET state = 'finished', finished_at = ?2, abandoned = ?3
                     WHERE number = ?1",
                    params![number as i64, now, abandoned],
                )?;
                finish.state = Some(RowState::Finished);
                finish.finished_at = Some(now);
            }
            RowState::Ended | RowState::Voided | RowState::Lost => {
                finish.clashes = store_events(&tx, Some(number), events, true)?;
            }
        }
        tx.commit()?;
        Ok(finish)
    }

    /// AppendSurveyEvents, in one transaction: the events are stored on
    /// showing `number` by `store_events`' rules, whatever its state, which
    /// stays as it is. A draft whose id is stored already as a draft of this
    /// showing is never a clash (`replace_draft`). Returns the showing's
    /// state, None when there is no such showing (nothing is stored), and
    /// the clashes.
    pub(crate) fn append(
        &self,
        number: u64,
        events: &[SurveyEvent],
    ) -> Result<(Option<RowState>, Vec<String>)> {
        let mut conn = lock(&self.conn);
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let found: Option<String> = tx
            .query_row(
                "SELECT state FROM showing WHERE number = ?1",
                [number as i64],
                |row| row.get(0),
            )
            .optional()?;
        let Some(state) = found else {
            return Ok((None, Vec::new()));
        };
        let state = RowState::parse(&state).ok_or_else(|| bad_value(0, "state", &state))?;
        let mut clashes = Vec::new();
        for event in events {
            if !replace_draft(&tx, number, event)? {
                clashes.extend(store_events(
                    &tx,
                    Some(number),
                    std::slice::from_ref(event),
                    true,
                )?);
            }
        }
        tx.commit()?;
        Ok((Some(state), clashes))
    }

    /// UnsealedSurveyEvents, in one read transaction: at most `limit` events
    /// past meta 'sealed_through' (0 when absent), in seq order, and the
    /// showings they name, in number order.
    pub(crate) fn unsealed(&self, limit: u32) -> Result<(Vec<StoredEvent>, Vec<ShowingRow>)> {
        let mut conn = lock(&self.conn);
        // Deferred: a read transaction from its first statement, so that the
        // events and their showings are read from one state of the store.
        let tx = conn.transaction()?;
        let events = unsealed_events(&tx, limit)?;
        let rows = named_showings(&tx, &events)?;
        tx.commit()?;
        Ok((events, rows))
    }

    /// RecordSurveyEvents, in one transaction: the events are stored loose,
    /// with no showing, by `store_events`' rules. Returns the clashes.
    pub(crate) fn record(&self, events: &[SurveyEvent]) -> Result<Vec<String>> {
        let mut conn = lock(&self.conn);
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let clashes = store_events(&tx, None, events, true)?;
        tx.commit()?;
        Ok(clashes)
    }

    /// ReadSurveyEvents, in one read transaction: at most `query.limit`
    /// events, sealed or not, that match all its filters, in seq order
    /// (largest first when `newest_first`), and the showings they name, in
    /// number order. Writes nothing.
    pub(crate) fn read(
        &self,
        query: &ReadSurveyEventsRequest,
    ) -> Result<(Vec<StoredEvent>, Vec<ShowingRow>)> {
        let mut conn = lock(&self.conn);
        let tx = conn.transaction()?;
        let events = read_events(&tx, query)?;
        let rows = named_showings(&tx, &events)?;
        tx.commit()?;
        Ok((events, rows))
    }

    /// MarkSurveyEventsSealed, in one transaction: meta 'sealed_through'
    /// becomes `through`, but never goes back, and never past the last event
    /// stored, so that a later event is never taken as sealed. Returns the
    /// mark.
    pub(crate) fn mark_sealed(&self, through: i64) -> Result<i64> {
        let mut conn = lock(&self.conn);
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let current = meta_number::<i64>(&tx, "sealed_through")?.unwrap_or(0);
        let last: i64 = tx.query_row("SELECT coalesce(max(seq), 0) FROM event", [], |row| {
            row.get(0)
        })?;
        let sealed = current.max(through.min(last));
        if sealed > current {
            tx.execute(
                "INSERT OR REPLACE INTO meta (key, value) VALUES ('sealed_through', ?1)",
                [sealed.to_string()],
            )?;
        }
        tx.commit()?;
        Ok(sealed)
    }

    /// The store's seed, meta 'seed', written when it was opened first; 0
    /// when it has none.
    pub(crate) fn seed(&self) -> Result<u64> {
        Ok(meta_number::<u64>(&lock(&self.conn), "seed")?.unwrap_or(0))
    }

    /// Reconcile, first: the collection's creation stamp. When it is not the
    /// one the store saw last, the meta takes it, and the journal says so.
    /// It is not the collection's identity: it is day-rounded, and a day
    /// shift changes it.
    pub(crate) fn note_col_crt(&self, crt: TimestampSecs) -> Result<()> {
        let mut conn = lock(&self.conn);
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let seen: Option<String> = tx
            .query_row("SELECT value FROM meta WHERE key = 'col_crt'", [], |row| {
                row.get(0)
            })
            .optional()?;
        let crt = crt.0.to_string();
        if seen.as_deref() != Some(crt.as_str()) {
            tx.execute(
                "INSERT OR REPLACE INTO meta (key, value) VALUES ('col_crt', ?1)",
                [&crt],
            )?;
            insert_journal(
                &tx,
                JournalKind::Store,
                "crt_changed",
                None,
                None,
                &format!("{} -> {crt}", seen.unwrap_or_default()),
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// The newest review the store has seen, with its card: the largest
    /// review id of a waiting or finished showing. None when no showing
    /// holds a review.
    pub(crate) fn newest_review(&self) -> Result<Option<(RevlogId, CardId)>> {
        let newest = lock(&self.conn)
            .prepare_cached(
                "SELECT review_id, card_id FROM showing
                 WHERE state IN ('waiting', 'finished') AND review_id IS NOT NULL
                 ORDER BY review_id DESC LIMIT 1",
            )?
            .query_row([], |row| Ok((row.get(0)?, row.get(1)?)))
            .optional()?;
        Ok(newest)
    }

    /// The waiting and finished showings that hold a review, in number
    /// order: number, review, card. Helped passes hold none.
    pub(crate) fn answered(&self) -> Result<Vec<(u64, RevlogId, CardId)>> {
        let conn = lock(&self.conn);
        let mut stmt = conn.prepare_cached(
            "SELECT number, review_id, card_id FROM showing
             WHERE state IN ('waiting', 'finished') AND review_id IS NOT NULL
             ORDER BY number",
        )?;
        let answered = stmt
            .query_map([], |row| {
                Ok((row.get::<_, i64>(0)? as u64, row.get(1)?, row.get(2)?))
            })?
            .collect::<rusqlite::Result<_>>()?;
        Ok(answered)
    }

    /// Another collection is in place. In one transaction, the showings
    /// `lost` (waiting or finished) become lost, the open showing `open` ends
    /// as replaced, and one journal line gives the counts.
    pub(crate) fn mark_replaced(
        &self,
        lost: &[u64],
        open: Option<u64>,
        detail: &str,
    ) -> Result<()> {
        let mut conn = lock(&self.conn);
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        for &number in lost {
            tx.execute(
                "UPDATE showing SET state = 'lost'
                 WHERE number = ?1 AND state IN ('waiting', 'finished')",
                [number as i64],
            )?;
        }
        if let Some(number) = open {
            tx.execute(
                "UPDATE showing SET state = 'ended', ended_at = ?2, end_reason = ?3
                 WHERE number = ?1 AND state = 'open'",
                params![
                    number as i64,
                    TimestampMillis::now(),
                    Ending::Replaced.as_str()
                ],
            )?;
        }
        insert_journal(
            &tx,
            JournalKind::Lost,
            "other_collection",
            None,
            None,
            detail,
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Whether a showing holds `review_id` already.
    pub(crate) fn review_taken(&self, review_id: RevlogId) -> Result<bool> {
        let taken = lock(&self.conn)
            .prepare_cached("SELECT 1 FROM showing WHERE review_id = ?1")?
            .exists([review_id])?;
        Ok(taken)
    }

    /// Resolve found the answer of the open showing `number` in the review
    /// log. In one transaction, the showing waits for its survey with that
    /// review, its button (the CardAnswer.Rating) and time, and the journal
    /// says how it was found (recovery/<code>). Its plan was never stored.
    pub(crate) fn resolved(
        &self,
        number: u64,
        review: &RevlogEntry,
        receipt: bool,
        answered_at: TimestampMillis,
        code: &str,
    ) -> Result<ShowingRow> {
        let mut conn = lock(&self.conn);
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let changed = tx.execute(
            "UPDATE showing SET state = 'waiting', review_id = ?2, receipt = ?3, button = ?4,
               answer_ms = ?5, answered_at = ?6
             WHERE number = ?1 AND state = 'open'",
            params![
                number as i64,
                review.id,
                receipt,
                i32::from(review.button_chosen) - 1,
                review.taken_millis,
                answered_at,
            ],
        )?;
        if changed == 0 {
            invalid_input!("bug: showing {number} is not open");
        }
        insert_journal(
            &tx,
            JournalKind::Recovery,
            code,
            Some(number),
            Some(review.cid),
            &review.id.0.to_string(),
        )?;
        let row = tx.query_row(
            &format!("SELECT {ROW_COLUMNS} FROM showing WHERE number = ?1"),
            [number as i64],
            row_to_showing,
        )?;
        tx.commit()?;
        Ok(row)
    }

    /// The waiting and finished showings whose review is one of `reviews`
    /// (review, card), in number order.
    pub(crate) fn answered_by(&self, reviews: &[(RevlogId, CardId)]) -> Result<Vec<ShowingRow>> {
        let conn = lock(&self.conn);
        let mut stmt = conn.prepare_cached(&format!(
            "SELECT {ROW_COLUMNS} FROM showing
             WHERE review_id = ?1 AND card_id = ?2 AND state IN ('waiting', 'finished')"
        ))?;
        let mut rows = Vec::new();
        for (review_id, card_id) in reviews {
            if let Some(row) = stmt
                .query_row(params![review_id, card_id], row_to_showing)
                .optional()?
            {
                rows.push(row);
            }
        }
        rows.sort_by_key(|row| row.number);
        Ok(rows)
    }

    /// Kuma's Undo took back the answers of `voided` (waiting or finished
    /// showings, in number order), and is saved. In one transaction: they are
    /// voided; a later current showing, open or waiting, ends (undo); and the
    /// first one's card is issued again, open, as that showing was issued,
    /// under a new number that names it (`replaces`), with `mtime`, the
    /// restored card's. With no card (`mtime` None), nothing is issued. The
    /// journal says what was done (undo/voided). Returns the card of the
    /// showing that ended, if one did.
    pub(crate) fn void_and_reissue(
        &self,
        voided: &[ShowingRow],
        mtime: Option<TimestampSecs>,
    ) -> Result<Option<CardId>> {
        let first = voided.first().or_invalid("showing: nothing to void")?;
        let now = TimestampMillis::now();
        let mut conn = lock(&self.conn);
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        for row in voided {
            tx.execute(
                "UPDATE showing SET state = 'voided'
                 WHERE number = ?1 AND state IN ('waiting', 'finished')",
                [row.number as i64],
            )?;
        }
        let ended: Option<(i64, CardId)> = tx
            .query_row(
                "SELECT number, card_id FROM showing
                 WHERE state IN ('open', 'waiting') AND number > ?1",
                [first.number as i64],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        if let Some((number, _)) = ended {
            tx.execute(
                "UPDATE showing SET state = 'ended', ended_at = ?2, end_reason = ?3
                 WHERE number = ?1",
                params![number, now, Ending::Undo.as_str()],
            )?;
        }
        let current: i64 = tx.query_row(
            "SELECT count(*) FROM showing WHERE state IN ('open', 'waiting')",
            [],
            |row| row.get(0),
        )?;
        if current > 0 {
            invalid_input!("bug: a showing is still current");
        }
        let reissued = match mtime {
            Some(mtime) => {
                tx.execute(
                    "INSERT INTO showing (state, card_id, note_id, root_deck_id, origin, reason,
                       kind, card_type, card_mtime, readiness, unscored, rwkv_r, helped, replaces,
                       issued_at)
                     SELECT 'open', card_id, note_id, root_deck_id, origin, reason, kind,
                       card_type, ?2, readiness, unscored, rwkv_r, helped, number, ?3
                     FROM showing WHERE number = ?1",
                    params![first.number as i64, mtime, now],
                )?;
                Some(tx.last_insert_rowid() as u64)
            }
            None => None,
        };
        let mut detail = match reissued {
            Some(number) => format!("issued again as {number}"),
            None => "the card is gone".to_string(),
        };
        if let Some((number, _)) = ended {
            detail += &format!("; ended {number}");
        }
        for row in &voided[1..] {
            detail += &format!("; also voided {}", row.number);
        }
        insert_journal(
            &tx,
            JournalKind::Undo,
            "voided",
            Some(first.number),
            Some(first.card_id),
            &detail,
        )?;
        tx.commit()?;
        Ok(ended.map(|(_, card_id)| card_id))
    }

    #[cfg(test)]
    pub(crate) fn session_is(&self, instance: &Arc<()>) -> bool {
        std::sync::Weak::ptr_eq(&lock(&self.session).instance, &Arc::downgrade(instance))
    }
}

/// What `grade_started` wrote on the open showing `number` goes. The count of
/// rows changed.
fn clear_grade_start(conn: &Connection, number: u64) -> rusqlite::Result<usize> {
    conn.execute(
        "UPDATE showing SET grade_started = NULL, button = NULL, receipt = NULL
         WHERE number = ?1 AND state = 'open'",
        [number as i64],
    )
}

/// Inserts a journal line through `conn`, for writes that hold the line in
/// their own transaction.
pub(crate) fn insert_journal(
    conn: &Connection,
    kind: JournalKind,
    code: &str,
    showing: Option<u64>,
    card_id: Option<CardId>,
    detail: &str,
) -> rusqlite::Result<()> {
    conn.prepare_cached(
        "INSERT INTO journal (at_ms, kind, code, showing, card_id, detail)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
    )?
    .execute(params![
        TimestampMillis::now().0,
        kind.as_str(),
        code,
        showing.map(|number| number as i64),
        card_id.map(|id| id.0),
        detail
    ])?;
    Ok(())
}

/// Stores the events of showing `number`, by id; None stores them loose,
/// with no showing. An id already stored with the same content is skipped;
/// with another content, the first is kept, and the id is a clash, journaled.
/// With `write` false, only the clashes are found, and nothing is written.
fn store_events(
    conn: &Connection,
    number: Option<u64>,
    events: &[SurveyEvent],
    write: bool,
) -> rusqlite::Result<Vec<String>> {
    let column = number.map(|number| number as i64);
    let mut clashes = Vec::new();
    for event in events {
        let stored: Option<(String, Option<i64>, String, i64, String)> = conn
            .prepare_cached("SELECT producer, showing, kind, at_ms, body FROM event WHERE id = ?1")?
            .query_row([&event.id], |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            })
            .optional()?;
        match stored {
            None if write => {
                conn.prepare_cached(
                    "INSERT INTO event (id, producer, showing, kind, at_ms, body)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                )?
                .execute(params![
                    event.id,
                    event.producer,
                    column,
                    event.kind,
                    event.at_millis,
                    event.body_json
                ])?;
            }
            None => {}
            Some((producer, showing, kind, at_ms, body))
                if producer == event.producer
                    && showing == column
                    && kind == event.kind
                    && at_ms == event.at_millis
                    && body == event.body_json => {}
            Some(_) => {
                if write {
                    insert_journal(
                        conn,
                        JournalKind::Error,
                        "event_clash",
                        number,
                        None,
                        &event.id,
                    )?;
                }
                clashes.push(event.id.clone());
            }
        }
    }
    Ok(clashes)
}

/// A draft whose id is stored already as a draft of showing `number`: the
/// stored one takes its body and time, and moves to the next seq, so that it
/// is sealed again; unless the stored one is later, when nothing changes.
/// Either way it is no clash. False when the event is no such draft, for
/// `store_events` to store.
fn replace_draft(conn: &Connection, number: u64, event: &SurveyEvent) -> rusqlite::Result<bool> {
    if event.kind != "draft" {
        return Ok(false);
    }
    let stored: Option<(i64, i64)> = conn
        .prepare_cached(
            "SELECT seq, at_ms FROM event WHERE id = ?1 AND kind = 'draft' AND showing = ?2",
        )?
        .query_row(params![event.id, number as i64], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .optional()?;
    let Some((seq, at_ms)) = stored else {
        return Ok(false);
    };
    if at_ms <= event.at_millis {
        conn.prepare_cached(
            "UPDATE event SET body = ?2, at_ms = ?3, seq = (SELECT max(seq) FROM event) + 1
             WHERE seq = ?1",
        )?
        .execute(params![seq, event.body_json, event.at_millis])?;
    }
    Ok(true)
}

/// At most `limit` events past meta 'sealed_through' (0 when absent), in seq
/// order.
fn unsealed_events(conn: &Connection, limit: u32) -> rusqlite::Result<Vec<StoredEvent>> {
    let sealed = meta_number::<i64>(conn, "sealed_through")?.unwrap_or(0);
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT {EVENT_COLUMNS} FROM event WHERE seq > ?1 ORDER BY seq LIMIT ?2"
    ))?;
    let events = stmt
        .query_map(params![sealed, limit], row_to_event)?
        .collect::<rusqlite::Result<_>>()?;
    Ok(events)
}

/// The events that match every filter of `query`, at most its limit, in seq
/// order, or the largest seq first.
fn read_events(
    conn: &Connection,
    query: &ReadSurveyEventsRequest,
) -> rusqlite::Result<Vec<StoredEvent>> {
    let mut sql = format!("SELECT {EVENT_COLUMNS} FROM event WHERE seq > ?");
    let mut values = vec![Value::Integer(query.after_seq)];
    if query.from_millis != 0 {
        sql += " AND at_ms >= ?";
        values.push(Value::Integer(query.from_millis));
    }
    if query.to_millis != 0 {
        sql += " AND at_ms < ?";
        values.push(Value::Integer(query.to_millis));
    }
    if !query.kinds.is_empty() {
        sql += &format!(" AND kind IN ({})", vec!["?"; query.kinds.len()].join(", "));
        values.extend(query.kinds.iter().cloned().map(Value::Text));
    }
    if query.showing != 0 {
        sql += " AND showing = ?";
        values.push(Value::Integer(query.showing as i64));
    }
    sql += if query.newest_first {
        " ORDER BY seq DESC LIMIT ?"
    } else {
        " ORDER BY seq LIMIT ?"
    };
    values.push(Value::Integer(query.limit.into()));
    let mut stmt = conn.prepare(&sql)?;
    let events = stmt
        .query_map(params_from_iter(values), row_to_event)?
        .collect::<rusqlite::Result<_>>()?;
    Ok(events)
}

const EVENT_COLUMNS: &str = "seq, id, producer, showing, kind, at_ms, body";

fn row_to_event(row: &rusqlite::Row) -> rusqlite::Result<StoredEvent> {
    Ok(StoredEvent {
        seq: row.get(0)?,
        showing: row.get::<_, Option<i64>>(3)?.map(|number| number as u64),
        event: SurveyEvent {
            id: row.get(1)?,
            producer: row.get(2)?,
            kind: row.get(4)?,
            at_millis: row.get(5)?,
            body_json: row.get(6)?,
        },
    })
}

/// The showings that `events` name, once each, in number order.
fn named_showings(conn: &Connection, events: &[StoredEvent]) -> rusqlite::Result<Vec<ShowingRow>> {
    let numbers: BTreeSet<u64> = events.iter().filter_map(|stored| stored.showing).collect();
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT {ROW_COLUMNS} FROM showing WHERE number = ?1"
    ))?;
    let mut rows = Vec::with_capacity(numbers.len());
    for number in numbers {
        rows.extend(stmt.query_row([number as i64], row_to_showing).optional()?);
    }
    Ok(rows)
}

/// A number the meta holds as text; None when its key is absent.
fn meta_number<T: FromStr>(conn: &Connection, key: &str) -> rusqlite::Result<Option<T>> {
    let value: Option<String> = conn
        .prepare_cached("SELECT value FROM meta WHERE key = ?1")?
        .query_row([key], |row| row.get(0))
        .optional()?;
    value
        .map(|value| value.parse().map_err(|_| bad_value(1, key, &value)))
        .transpose()
}

/// Opens the file, migrates it, sets WAL and writes the meta: each key once,
/// so that a store made before the seed gets it at its next open.
fn open_connection(path: &Path, col_crt: TimestampSecs) -> Result<Connection, Opening> {
    let mut conn = Connection::open(path)?;
    conn.busy_timeout(BUSY_TIMEOUT)?;
    // First, so that a newer store is refused before anything is written.
    migrate(&mut conn, MIGRATIONS)?;
    // ReadSurveyEvents' time filter. Not a schema step: an index changes no
    // table, and a build that predates it still opens the store.
    conn.execute_batch("CREATE INDEX IF NOT EXISTS event_at ON event (at_ms)")?;
    conn.pragma_update(None, "journal_mode", "wal")?;
    conn.pragma_update(None, "synchronous", "normal")?;
    // Android has no /tmp folder, as in storage/sqlite.rs.
    #[cfg(target_os = "android")]
    conn.pragma_update(None, "temp_store", "memory")?;
    conn.execute(
        "INSERT OR IGNORE INTO meta (key, value)
         VALUES ('created_at', ?1), ('col_crt', ?2), ('seed', ?3)",
        params![
            TimestampMillis::now().0.to_string(),
            col_crt.0.to_string(),
            new_seed().to_string()
        ],
    )?;
    Ok(conn)
}

/// A random seed, never 0: the survey takes 0 for no seed.
fn new_seed() -> u64 {
    rand::random::<u64>().max(1)
}

/// Applies the steps the store lacks, each in one transaction with its
/// bump of `user_version`. A store newer than `steps` is refused untouched.
pub(super) fn migrate(conn: &mut Connection, steps: &[&str]) -> Result<(), Opening> {
    let version: i64 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
    let Some(applied) = usize::try_from(version)
        .ok()
        .filter(|&applied| applied <= steps.len())
    else {
        return Err(Opening::TooNew(version));
    };
    for (index, step) in steps.iter().enumerate().skip(applied) {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(step)?;
        tx.pragma_update(None, "user_version", index as i64 + 1)?;
        tx.commit()?;
    }
    Ok(())
}

/// True when the file exists, is not empty, and does not start with SQLite's
/// header. Checked before SQLite opens it: SQLite would open its -wal first
/// and remove it on close, before finding that the file is not a database.
fn lacks_sqlite_header(path: &Path) -> bool {
    const HEADER: &[u8] = b"SQLite format 3\0";
    let Ok(file) = std::fs::File::open(path) else {
        return false;
    };
    let mut start = Vec::with_capacity(HEADER.len());
    match file.take(HEADER.len() as u64).read_to_end(&mut start) {
        Ok(_) => !start.is_empty() && start != HEADER,
        Err(_) => false,
    }
}

fn is_corrupt(err: &rusqlite::Error) -> bool {
    matches!(
        err.sqlite_error_code(),
        Some(ErrorCode::DatabaseCorrupt | ErrorCode::NotADatabase)
    )
}

/// Renames the store's file, and its -wal and -shm if present, to
/// `<name>.corrupt-<ms>`. Returns the file's new name.
fn set_aside(path: &Path) -> Result<PathBuf> {
    let mut millis = TimestampMillis::now().0;
    let aside = loop {
        let candidate = with_suffix(path, &format!(".corrupt-{millis}"));
        if !candidate.exists() {
            break candidate;
        }
        millis += 1;
    };
    for suffix in ["", "-wal", "-shm"] {
        let from = with_suffix(path, suffix);
        match std::fs::rename(&from, with_suffix(&aside, suffix)) {
            Ok(()) => {}
            Err(err) if !suffix.is_empty() && err.kind() == std::io::ErrorKind::NotFound => {}
            Err(source) => {
                return Err(FileIoError {
                    path: from,
                    op: FileOp::Persist,
                    source,
                }
                .into())
            }
        }
    }
    Ok(aside)
}

/// `path` with `suffix` appended to its file name.
pub(super) fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    name.into()
}
