// Copyright: Anki Software, LLC and contributors
// License: GNU AGPL, version 3 or later; http://www.gnu.org/licenses/agpl.html

//! Showings: the core issues one numbered showing of a card at a time, and
//! records each in a store of its own beside the collection (store.rs). The
//! calls are in service.rs; CurrentShowing, PassHelped, FinishSurvey and
//! EndShowing in ticket.rs, GradeShowing in grade.rs, the pick in pick.rs,
//! the reads that mark nothing in read.rs. Recovery after a restart or
//! another collection is in recover.rs, and what Undo does to a showing in
//! undo.rs (called from two lines in undo/mod.rs). The wait for RWKV's
//! numbers at issue is in wait.rs. What they need of Kuma's queue is in
//! queue_access.rs, compiled inside scheduler::queue, and what they read of
//! RWKV's offline layer in readiness.rs, compiled inside
//! scheduler::rwkv::offline. The survey's events, and their sealing, are in
//! survey.rs.

mod grade;
mod pick;
mod read;
mod recover;
mod service;
pub(crate) mod store;
mod survey;
#[cfg(test)]
mod tests;
mod ticket;
pub(crate) mod undo;
mod wait;

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::Weak;
use std::time::Instant;

use self::store::JournalKind;
use self::store::Store;
use crate::card::CardQueue;
use crate::prelude::*;

/// What the store keeps in memory for the Collection instance that used it
/// last. Never written to disk.
#[derive(Debug, Default)]
pub(crate) struct Session {
    /// That instance's `Collection::session_id`, which is new at every build
    /// of the collection (a reopen, the rebuild after a full sync).
    instance: Weak<()>,
    /// When that instance first used the store. The wait with no RWKV model
    /// registered counts from it (wait.rs).
    started: Option<Instant>,
    /// What the last preparation of each deck's queue by RWKV's offline
    /// layer gave (hook 4), and the day it was made on (wait.rs).
    prepared: HashMap<DeckId, Prepared>,
    /// The not-ready episode under way: its day, and when its first NotReady
    /// was given. What keeps RWKV's numbers back (no runtime yet) holds for
    /// every deck, so an issue on another deck neither ends it nor starts
    /// another. RWKV's runtime found in by a preparation ends it, and so
    /// does the day's end.
    not_ready_since: Option<(u32, Instant)>,
    /// The fallbacks journaled: once per root, day and reason.
    gave_up: HashSet<(DeckId, u32, &'static str)>,
    /// The waiting showing whose FinishSurvey the store could not save:
    /// CurrentShowing gives number 0 rather than its survey again, until the
    /// session ends, so that a store that can be read but not written does
    /// not hold the study screen.
    finish_failed: Option<u64>,
    /// Test only: what hook 4 records for an Instant deck, in place of what
    /// classify gives. The offline layer's state is process-wide, and the
    /// tests run in parallel.
    #[cfg(test)]
    readiness_override: Option<Readiness>,
    /// Test only: the card the next issue picks by id, and whether its
    /// showing is helped. Taken by that issue.
    #[cfg(test)]
    pub(crate) next_pick: Option<(CardId, bool)>,
    /// Test only: where the next call that reaches it stops, as a process
    /// killed there would. Taken by that call.
    #[cfg(test)]
    pub(crate) failpoint: Option<Failpoint>,
}

/// Test only: the places a call can be made to stop.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Failpoint {
    /// GradeShowing, after the receipt and its store write, before Kuma's
    /// answer.
    BeforeAnswer,
    /// GradeShowing, once Kuma's answer is saved, before the store writes
    /// the grade.
    AfterCommit,
    /// Kuma's Undo of a showing's answer is saved; the store has not voided
    /// the showing yet.
    AfterUndoCommit,
    /// CurrentShowing, as an internal error in showing code would.
    InCurrent,
}

impl Session {
    /// Makes `instance` the session's owner. True when the session belonged to
    /// another instance, or to none, and was reset.
    fn adopt(&mut self, instance: &Arc<()>) -> bool {
        // The Weak keeps the old instance's allocation, so a new instance
        // cannot share its address.
        if Weak::ptr_eq(&self.instance, &Arc::downgrade(instance)) {
            return false;
        }
        *self = Session::default();
        self.instance = Arc::downgrade(instance);
        self.started = Some(Instant::now());
        true
    }
}

/// What the preparation of a deck's queue by RWKV's offline layer gave:
/// whether RWKV's numbers of the deck are ready (wait.rs).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Readiness {
    /// The deck's preset has Instant off, or it is a filtered deck.
    NotInstant,
    /// The runtime is in, and its scoring pass succeeded, also with no card
    /// to score.
    Scored,
    /// The runtime is in, and its scoring failed.
    ScoringFailed,
    /// No runtime: its build in the background failed, twice.
    BuildFailed,
    /// No runtime, and no model registered: the app has not asked for RWKV.
    NoModel,
    /// No runtime yet: it is being built, replaying the review history
    /// (reviews done, of total).
    Replaying { done: u64, total: u64 },
}

/// What a preparation gave, and the day it was made on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Prepared {
    day: u32,
    outcome: Readiness,
}

/// Readiness from what the offline layer holds once a deck's queue is
/// prepared (readiness.rs): the deck's Instant switch, what the preparation
/// gave (`scored`, true also with no runtime), whether the runtime is in,
/// whether a model is registered, the build's error (empty: none) and the
/// replay's progress (done, total). Pure, so that the tests reach every
/// branch: that state is process-wide, and the tests run in parallel.
pub(crate) fn classify(
    instant: bool,
    scored: bool,
    runtime_present: bool,
    registered: bool,
    build_error: &str,
    replay: (u64, u64),
) -> Readiness {
    if !instant {
        Readiness::NotInstant
    } else if runtime_present && scored {
        Readiness::Scored
    } else if runtime_present {
        Readiness::ScoringFailed
    } else if !build_error.is_empty() {
        Readiness::BuildFailed
    } else if !registered {
        Readiness::NoModel
    } else {
        Readiness::Replaying {
            done: replay.0,
            total: replay.1,
        }
    }
}

/// Why a showing ended with no answer: its `end_reason`. EndShowing gives
/// one of the first six; the checks find a suspended, buried or deleted
/// card, and the next three; reconcile and Undo give the last two.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Ending {
    Left,
    Suspended,
    Buried,
    Deleted,
    Rescheduled,
    Other,
    /// The card left the tree of the showing's root deck.
    OutOfTree,
    /// The card was changed since it was issued, and no answer of this
    /// showing was found.
    CardChanged,
    /// The session's deck is no longer the showing's root.
    DeckChanged,
    /// Another collection is in place: its review log lacks the newest
    /// review the store has seen.
    Replaced,
    /// An Undo took back the answer of an earlier showing, whose card is
    /// issued again.
    Undo,
}

impl Ending {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Ending::Left => "left",
            Ending::Suspended => "suspended",
            Ending::Buried => "buried",
            Ending::Deleted => "deleted",
            Ending::Rescheduled => "rescheduled",
            Ending::Other => "other",
            Ending::OutOfTree => "out_of_tree",
            Ending::CardChanged => "card_changed",
            Ending::DeckChanged => "deck_changed",
            Ending::Replaced => "replaced",
            Ending::Undo => "undo",
        }
    }
}

impl Collection {
    /// The store registered for this collection, if any. In-memory
    /// collections never have one. The first call from a new Collection
    /// instance resets the session, and reconciles the store with the
    /// collection (recover.rs).
    pub(crate) fn showing_store(&mut self) -> Option<Arc<Store>> {
        let store = store::registered(&self.col_path)?;
        if store.claim(&self.session_id) {
            self.showing_reconcile(&store);
        }
        Some(store)
    }

    /// Writes a line to the store's journal. Never fails: with no store, or
    /// when the write fails, the line goes to tracing.
    pub(crate) fn showing_journal(
        &self,
        kind: JournalKind,
        code: &str,
        showing: Option<u64>,
        card_id: Option<CardId>,
        detail: &str,
    ) {
        match store::registered(&self.col_path) {
            Some(store) => store.journal(kind, code, showing, card_id, detail),
            None => tracing::info!(
                kind = kind.as_str(),
                code,
                ?showing,
                ?card_id,
                detail,
                "showing journal, no store"
            ),
        }
    }

    /// Refuses a call: a journal line, then `InvalidInput("showing:
    /// <code>")`. Raise it before any write to the collection: a refusal
    /// inside a transaction would clear Undo and the queues.
    pub(crate) fn showing_refusal<T>(
        &self,
        code: &str,
        showing: Option<u64>,
        card_id: Option<CardId>,
    ) -> Result<T> {
        self.showing_journal(JournalKind::Refusal, code, showing, card_id, "");
        invalid_input!("showing: {code}")
    }

    /// The checks a card passes before it is issued, drawn again or graded
    /// in a session on `root`: its deck is in the root's tree, it is not
    /// buried, it is not suspended unless Kuma's answer accepts it, and its
    /// mtime is still `mtime` when one is given (a stored showing's). None
    /// when it passes, else why the showing ends. A missing card is the
    /// caller's (Ending::Deleted).
    pub(crate) fn showing_card_checks(
        &mut self,
        root: DeckId,
        card: &Card,
        mtime: Option<TimestampSecs>,
    ) -> Result<Option<Ending>> {
        let in_tree = match self.storage.get_deck(root)? {
            Some(root) => self
                .storage
                .deck_id_with_children(&root)?
                .contains(&card.deck_id),
            None => false,
        };
        if !in_tree {
            return Ok(Some(Ending::OutOfTree));
        }
        match card.queue {
            CardQueue::SchedBuried | CardQueue::UserBuried => return Ok(Some(Ending::Buried)),
            CardQueue::Suspended if !self.showing_suspended_in_pool(card)? => {
                return Ok(Some(Ending::Suspended))
            }
            _ => {}
        }
        if mtime.is_some_and(|mtime| mtime != card.mtime) {
            return Ok(Some(Ending::CardChanged));
        }
        Ok(None)
    }

    /// A suspended card Kuma's queue serves and its answer accepts
    /// (answering/mod.rs, card_state_updater): its deck is not filtered, and
    /// its home preset includes suspended cards in the learnable pool. Kuma's
    /// builder gathers it as a new card.
    fn showing_suspended_in_pool(&mut self, card: &Card) -> Result<bool> {
        let Some(deck) = self.storage.get_deck(card.deck_id)? else {
            return Ok(false);
        };
        if deck.is_filtered() {
            return Ok(false);
        }
        let home = if card.original_deck_id.0 == 0 {
            Some(deck)
        } else {
            self.storage.get_deck(card.original_deck_id)?
        };
        let Some(config_id) = home.and_then(|home| home.config_id()) else {
            return Ok(false);
        };
        Ok(self
            .storage
            .get_deck_config(config_id)?
            .unwrap_or_default()
            .inner
            .include_suspended_cards_in_learnable_pool)
    }
}
