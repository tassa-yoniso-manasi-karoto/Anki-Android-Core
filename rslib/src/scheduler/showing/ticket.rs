// Copyright: Anki Software, LLC and contributors
// License: GNU AGPL, version 3 or later; http://www.gnu.org/licenses/agpl.html

//! CurrentShowing, PassHelped, FinishSurvey and EndShowing: a showing is
//! issued, drawn again as often as it is asked for, answered (GradeShowing,
//! in grade.rs) or passed with help, then waits for its survey until
//! FinishSurvey; one that gets no answer ends.

use anki_proto::showing as pb;
use anki_proto::showing::current_showing_response::Value;

use super::pick::Pick;
use super::recover::Resolved;
use super::store::Answered;
use super::store::JournalKind;
use super::store::NewShowing;
use super::store::Origin;
use super::store::PickReason;
use super::store::RowState;
use super::store::ShowingRow;
use super::store::Store;
use super::wait::Ready;
use super::Ending;
use crate::prelude::*;
use crate::scheduler::queue::QueuedCards;

impl Collection {
    /// CurrentShowing: the waiting showing, the open one drawn again, or a
    /// new one; Done when nothing is left. With no store, and after an
    /// internal error in showing code (journaled), number 0: the card Kuma's
    /// own fetch gives. An error of that fetch reaches the app, as today.
    pub(super) fn showing_current(&mut self) -> Result<pb::CurrentShowingResponse> {
        let Some(store) = self.showing_store() else {
            return self.showing_unnumbered();
        };
        match self.showing_current_in(&store) {
            Ok(response) => Ok(response),
            Err(err) => {
                self.showing_journal(
                    JournalKind::Error,
                    "current_showing",
                    None,
                    None,
                    &format!("{err:?}"),
                );
                self.showing_unnumbered()
            }
        }
    }

    fn showing_current_in(&mut self, store: &Store) -> Result<pb::CurrentShowingResponse> {
        #[cfg(test)]
        if store.failpoint(super::Failpoint::InCurrent) {
            invalid_input!("showing: failpoint in_current");
        }
        match store.current()? {
            // Waiting is global: whatever the current deck, the sheet comes
            // first. Unless the store could not save its FinishSurvey: then
            // study goes on unnumbered, as after any other store error.
            Some(row) if row.state == RowState::Waiting => {
                if store.finish_failed() == Some(row.number) {
                    return self.showing_unnumbered();
                }
                if self.showing_waiting_stands(&row)? {
                    return Ok(response(Value::Waiting(waiting(&row))));
                }
                let code = if row.review_id.is_none() && row.helped {
                    "card_gone"
                } else {
                    "review_gone"
                };
                store.mark_lost(row.number, row.card_id, code)?;
            }
            Some(row) => {
                if let Some(value) = self.showing_keep_open(store, &row)? {
                    return Ok(response(value));
                }
            }
            None => {}
        }
        self.showing_issue(store)
    }

    /// A waiting showing stands while its review is in the log, or, for a
    /// helped pass, which has no review, while its card exists. A helped
    /// showing can also be graded (a failed card is Anki's to know): then
    /// its review decides.
    fn showing_waiting_stands(&mut self, row: &ShowingRow) -> Result<bool> {
        let Some(review_id) = row.review_id else {
            return Ok(row.helped && self.storage.get_card(row.card_id)?.is_some());
        };
        Ok(self
            .storage
            .get_revlog_entry(review_id)?
            .is_some_and(|review| review.cid == row.card_id))
    }

    /// The open showing drawn again, if the session is still on its root and
    /// its card passes the checks. First, when it may have been answered
    /// (recover.rs), resolve looks for its answer in the review log: found,
    /// the showing waits for its survey, whatever the current deck.
    /// Otherwise it ends, its pins go, and None.
    fn showing_keep_open(&mut self, store: &Store, row: &ShowingRow) -> Result<Option<Value>> {
        let ending = match self.storage.get_card(row.card_id)? {
            None => Ending::Deleted,
            Some(card) => {
                if self.showing_needs_resolve(store, row, &card)? {
                    match self.showing_resolve(store, row, Some(card.clone()))? {
                        Resolved::Waiting(row) => return Ok(Some(Value::Waiting(waiting(&row)))),
                        Resolved::Ended(_) => return Ok(None),
                        Resolved::Unchanged => {}
                    }
                }
                if row.root_deck_id != self.get_current_deck()?.id {
                    Ending::DeckChanged
                } else {
                    match self.showing_card_checks(row.root_deck_id, &card, Some(row.card_mtime))? {
                        Some(ending) => ending,
                        None => {
                            return Ok(Some(Value::Showing(self.showing_redraw(row, card)?)));
                        }
                    }
                }
            }
        };
        store.end_open(row.number, ending, None)?;
        self.showing_unpin(row.card_id);
        Ok(None)
    }

    /// Redraw: the same number, the same card, delivered by id.
    fn showing_redraw(&mut self, row: &ShowingRow, card: Card) -> Result<pb::Showing> {
        let queued = self.showing_deliver(card, row.kind)?;
        Ok(showing(row, queued))
    }

    /// Issue: the next showing of a session on the current deck, or Done.
    /// On an Instant deck whose RWKV numbers are not ready, NotReady, and
    /// nothing is picked (wait.rs).
    fn showing_issue(&mut self, store: &Store) -> Result<pb::CurrentShowingResponse> {
        // Kuma's day check first, as get_queues runs it: new RWKV scores for
        // the root drop the queue, and with it the stale queue that tells
        // Kuma a day ended (unbury, Undo discarded, shown card cleared).
        self.showing_day_check()?;
        let root = self.get_current_deck()?.id;
        let readiness = match self.showing_readiness(store, root)? {
            Ready::Wait(not_ready) => return Ok(response(Value::NotReady(not_ready))),
            Ready::Issue(readiness) => readiness,
        };
        let (card, kind, origin, reason, helped, queued) = match self.showing_pick(store, root)? {
            Pick::Empty(queued) => return Ok(response(Value::Done(queued.into()))),
            Pick::Mismatch(queued) => return Ok(unnumbered(queued)),
            // Kuma's fetch has set both pins.
            Pick::Pool { queued, card, kind } => (
                card,
                kind,
                Origin::Pool,
                PickReason::Next,
                false,
                Some(queued),
            ),
            Pick::ById {
                card,
                kind,
                origin,
                reason,
                helped,
            } => (card, kind, origin, reason, helped, None),
        };
        let readiness = self.showing_still_scored(store, root, readiness)?;
        let score = self.showing_card_score(root, readiness, card.id, kind)?;
        let row = store.issue(&NewShowing {
            card: &card,
            root,
            origin,
            reason,
            kind,
            readiness: &readiness.column(),
            unscored: score.unscored,
            rwkv_r: score.rwkv_r,
            helped,
        })?;
        if row.unscored {
            // Plan item 6: it follows its due date, as plain Instant does.
            store.journal(
                JournalKind::Fallback,
                "unscored",
                Some(row.number),
                Some(row.card_id),
                &row.readiness,
            );
        }
        let queued = match queued {
            Some(queued) => queued,
            None => self.showing_deliver(card, kind)?,
        };
        Ok(response(Value::Showing(showing(&row, queued))))
    }

    /// Number 0: Kuma's own next card, unnumbered, or Done.
    fn showing_unnumbered(&mut self) -> Result<pb::CurrentShowingResponse> {
        Ok(unnumbered(self.get_queued_cards(1, false, false)?))
    }

    /// EndShowing: an open showing ends with the app's reason and note, and
    /// its pins go. A final one is left as it is, and gets the note if it has
    /// none. A waiting one is refused: its sheet ends through FinishSurvey.
    /// So is an open one whose answer the review log holds (its reply was
    /// lost): it waits for its survey. Number 0, an unknown number, or no
    /// store: NOT_FOUND.
    pub(super) fn showing_end(&mut self, input: pb::EndShowingRequest) -> Result<pb::ShowingAck> {
        let note = Some(input.note.as_str()).filter(|note| !note.is_empty());
        let row = match self.showing_store() {
            Some(store) if input.number != 0 => store.row(input.number)?.map(|row| (store, row)),
            _ => None,
        };
        let Some((store, row)) = row else {
            return Ok(ack(None));
        };
        let state = match row.state {
            RowState::Waiting => {
                return self.showing_refusal("pending_survey", Some(row.number), Some(row.card_id))
            }
            RowState::Open => {
                if let Some(card) = self.storage.get_card(row.card_id)? {
                    if self.showing_recover_answer(&store, &row, &card)?.is_some() {
                        return self.showing_refusal(
                            "pending_survey",
                            Some(row.number),
                            Some(row.card_id),
                        );
                    }
                }
                store.end_open(row.number, ending_of(input.reason()), note)?;
                self.showing_unpin(row.card_id);
                store.row(row.number)?.map(|row| row.state)
            }
            state => {
                if let Some(note) = note {
                    store.add_end_note(row.number, note)?;
                }
                Some(state)
            }
        };
        Ok(ack(state))
    }

    /// PassHelped: an open helped showing was passed. It waits for its
    /// survey, with its button and time and no review, and its pins go. The
    /// collection is not touched: neither Anki nor RWKV is told.
    pub(super) fn showing_pass_helped(
        &mut self,
        input: pb::PassHelpedRequest,
    ) -> Result<pb::ShowingAck> {
        let number = input.number;
        let Some(store) = self.showing_store() else {
            return self.showing_refusal("stale_number", Some(number), None);
        };
        let row = self.showing_open_row(&store, number, None)?;
        if !row.helped {
            return self.showing_refusal("not_helped", Some(number), Some(row.card_id));
        }
        self.showing_checked_card(&store, &row)?;
        let passed = store.helped_passed(
            number,
            &Answered {
                button: input.button() as i32,
                answer_ms: input.milliseconds_taken,
                answered_at: TimestampMillis(input.answered_at_millis),
                survey_plan: &input.survey_plan,
            },
        )?;
        self.showing_unpin(row.card_id);
        let state = if passed {
            Some(RowState::Waiting)
        } else {
            store.row(number)?.map(|row| row.state)
        };
        Ok(ack(state))
    }

    /// FinishSurvey: the survey of a waiting showing is over. Its events are
    /// stored by id, and it is finished, which lets the next showing be
    /// issued. A second call gives the first one's result, and writes
    /// nothing. A voided, lost or ended showing keeps its state, and gets
    /// its events. An open one is resolved first, as its answer may have
    /// been saved; still open, it is refused: it has no answer. Number 0, an
    /// unknown number, or no store: NOT_FOUND, and nothing is stored. When
    /// the store cannot save it, the error goes back to the app, and
    /// CurrentShowing gives number 0 rather than this survey again until the
    /// session ends.
    pub(super) fn showing_finish_survey(
        &mut self,
        input: pb::FinishSurveyRequest,
    ) -> Result<pb::FinishSurveyResponse> {
        let number = input.number;
        let store = match self.showing_store() {
            Some(store) if number != 0 => store,
            _ => return Ok(finish_response(None, None, Vec::new())),
        };
        if let Some(row) = store.row(number)?.filter(|row| row.state == RowState::Open) {
            if let Some(card) = self.storage.get_card(row.card_id)? {
                if self.showing_needs_resolve(&store, &row, &card)? {
                    self.showing_resolve(&store, &row, Some(card))?;
                }
            }
        }
        let finish = match store.finish(number, &input.events, input.abandoned) {
            Ok(finish) => finish,
            Err(err) => {
                store.note_finish_failed(number);
                self.showing_journal(
                    JournalKind::Error,
                    "finish_failed",
                    Some(number),
                    None,
                    &format!("{err:?}"),
                );
                return Err(err);
            }
        };
        if finish.state == Some(RowState::Open) {
            let card_id = store.row(number)?.map(|row| row.card_id);
            return self.showing_refusal("not_answered", Some(number), card_id);
        }
        Ok(finish_response(
            finish.state,
            finish.finished_at,
            finish.clashes,
        ))
    }

    /// The open showing `number`, which a grade or a helped pass answers.
    /// Refused when it is not the current one: already_graded when it was
    /// answered, pending_survey while another one waits for its survey,
    /// stale_number otherwise.
    pub(super) fn showing_open_row(
        &mut self,
        store: &Store,
        number: u64,
        card_id: Option<CardId>,
    ) -> Result<ShowingRow> {
        let current = store.current()?;
        if let Some(row) = &current {
            if row.number == number && row.state == RowState::Open {
                return Ok(row.clone());
            }
        }
        let code = match store.row(number)?.map(|row| row.state) {
            Some(RowState::Waiting | RowState::Finished) => "already_graded",
            _ if current
                .as_ref()
                .is_some_and(|row| row.state == RowState::Waiting) =>
            {
                "pending_survey"
            }
            _ => "stale_number",
        };
        self.showing_refusal(code, Some(number), card_id)
    }

    /// The card of an open showing about to be answered, if it passes the
    /// checks. When it may have been answered already (recover.rs), its
    /// answer is looked for first: found, the showing waits for its survey,
    /// and the call is refused (already_graded), so that no answer is given
    /// twice. Otherwise, a card that fails the checks ends the showing, its
    /// pins go, and the call is refused with the reason (deleted,
    /// out_of_tree, buried, suspended or card_changed).
    pub(super) fn showing_checked_card(&mut self, store: &Store, row: &ShowingRow) -> Result<Card> {
        let ending = match self.storage.get_card(row.card_id)? {
            None => Ending::Deleted,
            Some(card) => {
                if self.showing_needs_resolve(store, row, &card)? {
                    let refused = match self.showing_resolve(store, row, Some(card.clone()))? {
                        Resolved::Waiting(_) => Some("already_graded"),
                        Resolved::Ended(ending) => Some(ending.as_str()),
                        Resolved::Unchanged => None,
                    };
                    if let Some(code) = refused {
                        return self.showing_refusal(code, Some(row.number), Some(row.card_id));
                    }
                }
                match self.showing_card_checks(row.root_deck_id, &card, Some(row.card_mtime))? {
                    None => return Ok(card),
                    Some(ending) => ending,
                }
            }
        };
        store.end_open(row.number, ending, None)?;
        self.showing_unpin(row.card_id);
        self.showing_refusal(ending.as_str(), Some(row.number), Some(row.card_id))
    }
}

fn response(value: Value) -> pb::CurrentShowingResponse {
    pb::CurrentShowingResponse { value: Some(value) }
}

/// Number 0, the card Kuma's own fetch gave, or Done when it gave none.
fn unnumbered(queued: QueuedCards) -> pb::CurrentShowingResponse {
    response(if queued.cards.is_empty() {
        Value::Done(queued.into())
    } else {
        Value::Showing(pb::Showing {
            number: 0,
            queued: Some(queued.into()),
            ..Default::default()
        })
    })
}

fn showing(row: &ShowingRow, queued: QueuedCards) -> pb::Showing {
    pb::Showing {
        number: row.number,
        queued: Some(queued.into()),
        replaces: row.replaces.unwrap_or_default(),
        helped: row.helped,
        outside_pool: row.origin == Origin::Outside,
        unscored: row.unscored,
        issued_at_millis: row.issued_at.0,
        fallback_reason: row
            .readiness
            .strip_prefix("fallback:")
            .unwrap_or_default()
            .to_string(),
    }
}

/// A waiting showing, as CurrentShowing and ShowingStatus give it.
pub(super) fn waiting(row: &ShowingRow) -> pb::Waiting {
    pb::Waiting {
        number: row.number,
        card_id: row.card_id.0,
        note_id: row.note_id.0,
        review_id: row.review_id.map_or(0, |id| id.0),
        button: row.button.unwrap_or_default(),
        answered_at_millis: row.answered_at.map_or(0, |at| at.0),
        milliseconds_taken: row.answer_ms.unwrap_or_default(),
        helped: row.helped,
        survey_plan: row.survey_plan.clone().unwrap_or_default(),
        root_deck_id: row.root_deck_id.0,
    }
}

fn ending_of(reason: pb::EndReason) -> Ending {
    match reason {
        pb::EndReason::Left => Ending::Left,
        pb::EndReason::Suspended => Ending::Suspended,
        pb::EndReason::Buried => Ending::Buried,
        pb::EndReason::Deleted => Ending::Deleted,
        pb::EndReason::Rescheduled => Ending::Rescheduled,
        pb::EndReason::Other => Ending::Other,
    }
}

/// None: no such showing.
pub(super) fn showing_state(state: Option<RowState>) -> pb::ShowingState {
    match state {
        None => pb::ShowingState::NotFound,
        Some(RowState::Open) => pb::ShowingState::Open,
        Some(RowState::Waiting) => pb::ShowingState::Waiting,
        Some(RowState::Finished) => pb::ShowingState::Finished,
        Some(RowState::Ended) => pb::ShowingState::Ended,
        Some(RowState::Voided) => pb::ShowingState::Voided,
        Some(RowState::Lost) => pb::ShowingState::Lost,
    }
}

fn ack(state: Option<RowState>) -> pb::ShowingAck {
    pb::ShowingAck {
        state: showing_state(state) as i32,
    }
}

fn finish_response(
    state: Option<RowState>,
    finished_at: Option<TimestampMillis>,
    clashes: Vec<String>,
) -> pb::FinishSurveyResponse {
    pb::FinishSurveyResponse {
        state: showing_state(state) as i32,
        finished_at_millis: finished_at.map_or(0, |at| at.0),
        clashes,
    }
}
