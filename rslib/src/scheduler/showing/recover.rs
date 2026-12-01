// Copyright: Anki Software, LLC and contributors
// License: GNU AGPL, version 3 or later; http://www.gnu.org/licenses/agpl.html

//! Recovery: the review log is the judge of what happened while the store
//! was not looking. Reconcile runs once per Collection instance, at its
//! first showing call (OpenShowingStore, or the first call after a full
//! sync). Resolve finds the answer of an open showing that may have been
//! answered, before it is drawn again, answered, ended or its survey
//! finished. The store never gives a grade itself.

use super::grade::receipt_in;
use super::store::JournalKind;
use super::store::RowState;
use super::store::ShowingRow;
use super::store::Store;
use super::Ending;
use crate::prelude::*;
use crate::revlog::RevlogEntry;

/// What resolve made of an open showing.
pub(super) enum Resolved {
    /// Its answer was found: it waits for its survey.
    Waiting(ShowingRow),
    /// No answer of it was found, and its card is as it was issued: it stays
    /// open. A grade whose start was stored never reached Kuma's answer:
    /// what its start wrote is cleared.
    Unchanged,
    /// No answer of it was found, and its card changed or is gone: it ended,
    /// for this reason.
    Ended(Ending),
}

impl Collection {
    /// Whether an open showing is resolved first: its card changed since it
    /// was issued, a grade of it was started (no room for the receipt), or
    /// the card was answered since it was issued, by an answer no showing
    /// holds. An answer saved in the second the card last changed leaves its
    /// mtime as it was, not the review log. A receipt alone is no change: a
    /// store that was reset, or another device's, can have left "sh" with
    /// this showing's number on its card.
    pub(super) fn showing_needs_resolve(
        &self,
        store: &Store,
        row: &ShowingRow,
        card: &Card,
    ) -> Result<bool> {
        if card.mtime != row.card_mtime || row.grade_started.is_some() {
            return Ok(true);
        }
        self.showing_answered_since_issue(store, row)
    }

    /// Whether the showing's card was answered since it was issued, by an
    /// answer no showing holds.
    fn showing_answered_since_issue(&self, store: &Store, row: &ShowingRow) -> Result<bool> {
        for review in self.showing_answers(row.card_id)? {
            if review.id.0 >= row.issued_at.0 && !store.review_taken(review.id)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// The card's answers, oldest first: a manual entry has button 0.
    fn showing_answers(&self, card_id: CardId) -> Result<Vec<RevlogEntry>> {
        let mut answers = self.storage.get_revlog_entries_for_card(card_id)?;
        answers.retain(|review| review.button_chosen > 0);
        answers.sort_by_key(|review| review.id);
        Ok(answers)
    }

    /// Reconcile, once per Collection instance. Never fails: an error is
    /// journaled, and the calls go on.
    pub(super) fn showing_reconcile(&mut self, store: &Store) {
        if let Err(err) = self.showing_reconcile_in(store) {
            store.journal(
                JournalKind::Error,
                "reconcile",
                None,
                None,
                &format!("{err:?}"),
            );
        }
    }

    /// 1. The collection's creation stamp, journaled when it changed.
    /// 2. Its identity: the newest review the store has seen is still in the
    ///    log, with its card. If it is not, another collection is in place.
    /// 3. The open showing is resolved, if it may have been answered
    ///    (`showing_needs_resolve`).
    fn showing_reconcile_in(&mut self, store: &Store) -> Result<()> {
        store.note_col_crt(self.storage.creation_stamp()?)?;
        if let Some((review_id, card_id)) = store.newest_review()? {
            if !self.showing_review_in_log(review_id, card_id)? {
                return self.showing_replaced(store);
            }
        }
        let Some(row) = store.current()?.filter(|row| row.state == RowState::Open) else {
            return Ok(());
        };
        if let Some(card) = self.storage.get_card(row.card_id)? {
            if self.showing_needs_resolve(store, &row, &card)? {
                self.showing_resolve(store, &row, Some(card))?;
            }
        }
        Ok(())
    }

    /// Whether review `review_id` of `card_id` is in the collection's log.
    fn showing_review_in_log(&self, review_id: RevlogId, card_id: CardId) -> Result<bool> {
        Ok(self
            .storage
            .get_revlog_entry(review_id)?
            .is_some_and(|review| review.cid == card_id))
    }

    /// Another collection is in place (an import, a restored backup, a full
    /// download): the waiting and finished showings whose review is gone are
    /// lost, and the open showing ends as replaced, its pins gone; one
    /// journal line gives the counts. Helped passes, which hold no review,
    /// are left as they are.
    fn showing_replaced(&mut self, store: &Store) -> Result<()> {
        let answered = store.answered()?;
        let mut lost = Vec::new();
        for &(number, review_id, card_id) in &answered {
            if !self.showing_review_in_log(review_id, card_id)? {
                lost.push(number);
            }
        }
        let open = store.current()?.filter(|row| row.state == RowState::Open);
        let detail = format!(
            "{} of {} answered showings lost; {}",
            lost.len(),
            answered.len(),
            match &open {
                Some(row) => format!("open showing {} ended", row.number),
                None => "no open showing".to_string(),
            }
        );
        store.mark_replaced(&lost, open.as_ref().map(|row| row.number), &detail)?;
        if let Some(row) = open {
            self.showing_unpin(row.card_id);
        }
        Ok(())
    }

    /// Resolve an open showing that may have been answered
    /// (`showing_needs_resolve`), or whose card is gone. Its answer is looked
    /// for in the review log (`showing_recover_answer`): found, the showing
    /// waits for its survey with that review. Otherwise, if its card is as it
    /// was issued (the same mtime, and no answer since), it stays open, and
    /// what the start of a grade that never reached Kuma's answer wrote is
    /// cleared (recovery/not_saved). Otherwise it ends, with the reason of a
    /// check its card fails, else card_changed (deleted when the card is
    /// gone), and its pins go.
    pub(super) fn showing_resolve(
        &mut self,
        store: &Store,
        row: &ShowingRow,
        card: Option<Card>,
    ) -> Result<Resolved> {
        if let Some(card) = &card {
            if let Some(waiting) = self.showing_recover_answer(store, row, card)? {
                return Ok(Resolved::Waiting(waiting));
            }
            if card.mtime == row.card_mtime && !self.showing_answered_since_issue(store, row)? {
                if row.grade_started.is_some() {
                    store.grade_not_saved(row.number, row.card_id)?;
                }
                return Ok(Resolved::Unchanged);
            }
        }
        let ending = match &card {
            None => Ending::Deleted,
            Some(card) => self
                .showing_card_checks(row.root_deck_id, card, None)?
                .unwrap_or(Ending::CardChanged),
        };
        store.end_open(row.number, ending, None)?;
        self.showing_unpin(row.card_id);
        Ok(Resolved::Ended(ending))
    }

    /// The answer of an open showing, if the review log holds it: the
    /// showing then waits for its survey with that review, and its pins go.
    /// Looked for among the card's answers that no other showing holds:
    /// - the card's receipt names the showing: the first answer since it was
    ///   issued (recovery/receipt);
    /// - else, when the receipt had no room and the grade's start was
    ///   stored: the first answer since then with the stored button
    ///   (recovery/lookup).
    pub(super) fn showing_recover_answer(
        &mut self,
        store: &Store,
        row: &ShowingRow,
        card: &Card,
    ) -> Result<Option<ShowingRow>> {
        let Some((review, code)) = self.showing_find_answer(store, row, card)? else {
            return Ok(None);
        };
        let receipt = code == "receipt";
        let answered_at = match row.grade_started {
            Some(started) if !receipt => started,
            _ => TimestampMillis(review.id.0),
        };
        let waiting = store.resolved(row.number, &review, receipt, answered_at, code)?;
        self.showing_unpin(row.card_id);
        Ok(Some(waiting))
    }

    /// The answer of an open showing, and how it was found: "receipt" or
    /// "lookup".
    fn showing_find_answer(
        &mut self,
        store: &Store,
        row: &ShowingRow,
        card: &Card,
    ) -> Result<Option<(RevlogEntry, &'static str)>> {
        let answers = self.showing_answers(card.id)?;
        if receipt_in(&card.custom_data) == Some(row.number) {
            for review in &answers {
                if review.id.0 >= row.issued_at.0 && !store.review_taken(review.id)? {
                    return Ok(Some((review.clone(), "receipt")));
                }
            }
        }
        if let (Some(false), Some(started), Some(button)) =
            (row.receipt, row.grade_started, row.button)
        {
            for review in &answers {
                if review.id.0 >= started.0
                    && i32::from(review.button_chosen) == button + 1
                    && !store.review_taken(review.id)?
                {
                    return Ok(Some((review.clone(), "lookup")));
                }
            }
        }
        Ok(None)
    }
}
