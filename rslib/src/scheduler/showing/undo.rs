// Copyright: Anki Software, LLC and contributors
// License: GNU AGPL, version 3 or later; http://www.gnu.org/licenses/agpl.html

//! Undo. Kuma's Undo of an answer takes its review out of the log. When that
//! review is a showing's, the showing is voided once the Undo is saved, a
//! later current showing ends, and the card is issued again under a new
//! number that names the voided one. Redo of that answer is refused: the
//! caller clears the redo stack. Called from two lines of undo_inner
//! (undo/mod.rs), before and after Kuma's transaction.

use super::store;
use super::store::JournalKind;
use super::store::Store;
use crate::prelude::*;
use crate::revlog::undo::UndoableRevlogChange;
use crate::undo::UndoableChange;

/// The reviews an Undo takes out of the log, as (review, card): the
/// Revlog::Added entries of the step undone. None for a Redo.
pub(crate) fn undone_reviews(undoing: bool, changes: &[UndoableChange]) -> Vec<(RevlogId, CardId)> {
    if !undoing {
        return Vec::new();
    }
    changes
        .iter()
        .filter_map(|change| match change {
            UndoableChange::Revlog(UndoableRevlogChange::Added(entry)) => {
                Some((entry.id, entry.cid))
            }
            _ => None,
        })
        .collect()
}

impl Collection {
    /// After Kuma's Undo or Redo of a step, given the reviews it took out of
    /// the log (`undone_reviews`) and whether its transaction was saved. True
    /// when a showing was voided: the caller then clears the redo stack. A
    /// step that holds no showing's review touches nothing. Never fails: an
    /// error is journaled and traced, nothing is voided, and Kuma's Redo
    /// stays.
    pub(crate) fn showing_after_undo(
        &mut self,
        reviews: Vec<(RevlogId, CardId)>,
        committed: bool,
    ) -> bool {
        if reviews.is_empty() {
            return false;
        }
        // The registry alone: Undo is no call of the app's, and a new
        // instance reconciles at its first call.
        let Some(store) = store::registered(&self.col_path) else {
            return false;
        };
        match self.showing_void(&store, &reviews, committed) {
            Ok(voided) => voided,
            Err(err) => {
                tracing::warn!(?err, "showing: an undone answer was not voided");
                store.journal(JournalKind::Error, "undo", None, None, &format!("{err:?}"));
                false
            }
        }
    }

    /// Voids the showings whose answers the Undo took back, ends a later
    /// current showing, and issues the card again (store.rs,
    /// void_and_reissue). When Kuma's transaction failed, it has cleared
    /// Undo and Redo already: nothing is voided, and the journal says so.
    fn showing_void(
        &mut self,
        store: &Store,
        reviews: &[(RevlogId, CardId)],
        committed: bool,
    ) -> Result<bool> {
        let voided = store.answered_by(reviews)?;
        let Some(first) = voided.first() else {
            return Ok(false);
        };
        if !committed {
            store.journal(
                JournalKind::Undo,
                "failed",
                Some(first.number),
                Some(first.card_id),
                "",
            );
            return Ok(false);
        }
        // A process killed here leaves the showing waiting or finished, with
        // its review gone: reconcile finds it lost (recover.rs).
        #[cfg(test)]
        if store.failpoint(super::Failpoint::AfterUndoCommit) {
            return Ok(false);
        }
        let mtime = self.storage.get_card(first.card_id)?.map(|card| card.mtime);
        let ended = store.void_and_reissue(&voided, mtime)?;
        // Kuma's Undo shows the restored card next; the ended showing's card
        // is not on screen any more.
        if let Some(card_id) = ended.filter(|&card_id| card_id != first.card_id) {
            self.showing_unpin(card_id);
        }
        Ok(true)
    }
}
