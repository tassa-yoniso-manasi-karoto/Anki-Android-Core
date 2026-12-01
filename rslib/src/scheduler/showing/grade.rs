// Copyright: Anki Software, LLC and contributors
// License: GNU AGPL, version 3 or later; http://www.gnu.org/licenses/agpl.html

//! GradeShowing: Kuma's own answer, saved by Kuma's service method as it is,
//! for the open showing's card. The showing's number goes into the card's
//! custom data ("sh", the receipt), in the same save as the answer. The
//! review's id is read from the answer's undo step.

use anki_proto::collection::OpChangesWithId;
use anki_proto::scheduler::CardAnswer;
use anki_proto::showing as pb;
use serde_json::Map;
use serde_json::Value;

use super::store::Answered;
use super::store::JournalKind;
use super::store::Origin;
use crate::prelude::*;
use crate::revlog::undo::UndoableRevlogChange;
use crate::undo::UndoableChange;

/// The receipt's key in the card's custom data.
const RECEIPT_KEY: &str = "sh";

/// The custom data an answer saves, given the receipt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Receipt {
    /// The data, with "sh": the showing's number.
    Merged(String),
    /// No room for the receipt: the data without "sh". An older receipt is
    /// removed too, so that it never makes Kuma refuse the answer.
    Stripped(String),
    /// The data is not an object, or does not fit even without "sh": the
    /// answer is left as it is.
    Untouched,
}

/// `base`, the custom data an answer would save, with "sh": `number`. "" and
/// "{}" are the empty object. What it gives passes Kuma's own check of custom
/// data, which the answer runs on what it saves.
pub(super) fn with_receipt(base: &str, number: u64) -> Receipt {
    let mut object = match base {
        "" | "{}" => Map::new(),
        _ => match serde_json::from_str(base) {
            Ok(Value::Object(object)) => object,
            _ => return Receipt::Untouched,
        },
    };
    object.insert(RECEIPT_KEY.into(), number.into());
    if let Some(merged) = fitting(&object) {
        return Receipt::Merged(merged);
    }
    object.remove(RECEIPT_KEY);
    fitting(&object).map_or(Receipt::Untouched, Receipt::Stripped)
}

/// What a plain answer (GradeShowing(0)) saves in place of `data`, the
/// script's custom data, when an old receipt leaves it no room: `data`
/// without "sh". None when `data` passes Kuma's check, holds no "sh", or
/// does not pass even without it. Kuma alone never writes "sh", so an old
/// receipt the script gives back must not make Kuma refuse the answer.
fn without_old_receipt(data: &str) -> Option<String> {
    if fits(data) {
        return None;
    }
    let Ok(Value::Object(mut object)) = serde_json::from_str(data) else {
        return None;
    };
    object.remove(RECEIPT_KEY)?;
    fitting(&object)
}

/// `object` as custom data, if it passes Kuma's check.
fn fitting(object: &Map<String, Value>) -> Option<String> {
    serde_json::to_string(object).ok().filter(|data| fits(data))
}

/// The showing a card's receipt names: "sh" in its custom data, if it holds
/// a number there.
pub(super) fn receipt_in(custom_data: &str) -> Option<u64> {
    match serde_json::from_str(custom_data) {
        Ok(Value::Object(object)) => object.get(RECEIPT_KEY)?.as_u64(),
        _ => None,
    }
}

/// Kuma's check of custom data (storage/card/data.rs): an object, keys of 8
/// bytes at most, 100 bytes at most in all.
fn fits(data: &str) -> bool {
    Card {
        custom_data: data.to_string(),
        ..Default::default()
    }
    .validate_custom_data()
    .is_ok()
}

/// Puts the receipt of showing `number` into the answer: the base is the
/// script's custom data if it gave some, else the card's own. Returns the
/// receipt; with no new state, the answer is left as it is.
fn put_receipt(answer: &mut CardAnswer, card: &Card, number: u64) -> Receipt {
    let Some(new_state) = answer.new_state.as_mut() else {
        return Receipt::Untouched;
    };
    let receipt = with_receipt(
        new_state
            .custom_data
            .as_deref()
            .unwrap_or(&card.custom_data),
        number,
    );
    match &receipt {
        Receipt::Merged(data) | Receipt::Stripped(data) => {
            new_state.custom_data = Some(data.clone());
        }
        Receipt::Untouched => {}
    }
    receipt
}

impl Collection {
    /// GradeShowing. The checks and refusals come first, before any write
    /// to the collection: a refusal inside Kuma's transaction would clear
    /// Undo and the queues. Once Kuma's answer is saved, the call returns
    /// Ok, whatever happens to the store: an error would invite a second
    /// grade.
    pub(super) fn showing_grade(
        &mut self,
        input: pb::GradeShowingRequest,
    ) -> Result<OpChangesWithId> {
        let store = self.showing_store();
        let number = input.number;
        let mut answer = input.answer.unwrap_or_default();
        let card_id = CardId(answer.card_id);
        if number == 0 {
            return self.showing_plain_grade(answer);
        }
        let Some(store) = store else {
            return self.showing_refusal("stale_number", Some(number), Some(card_id));
        };
        let row = self.showing_open_row(&store, number, Some(card_id))?;
        if card_id != row.card_id {
            return self.showing_refusal("wrong_card", Some(number), Some(card_id));
        }
        if self.get_current_deck()?.id != row.root_deck_id {
            return self.showing_refusal("other_deck", Some(number), Some(card_id));
        }
        let card = self.showing_checked_card(&store, &row)?;

        let receipt = put_receipt(&mut answer, &card, number);
        let answered_at = TimestampMillis(answer.answered_at_millis);
        let button = answer.rating() as i32;
        let answer_ms = answer.milliseconds_taken;
        let receipt_written = matches!(receipt, Receipt::Merged(_));
        if !receipt_written {
            let detail = match receipt {
                Receipt::Stripped(_) => "stripped",
                _ => "untouched",
            };
            if let Err(err) = store.grade_started(number, card_id, answered_at, button, detail) {
                tracing::warn!(?err, number, "showing: the start of a grade was not stored");
            }
        }
        #[cfg(test)]
        if store.failpoint(super::Failpoint::BeforeAnswer) {
            invalid_input!("showing: failpoint before_answer");
        }

        let last_step = self.undo_status().last_step;
        let changes = match crate::services::SchedulerService::answer_card(self, answer) {
            Ok(changes) => changes,
            Err(err) => {
                if let Err(store_err) = store.grade_failed(number, card_id, &format!("{err:?}")) {
                    tracing::warn!(
                        ?store_err,
                        number,
                        "showing: a refused grade was not stored"
                    );
                }
                return Err(err);
            }
        };
        // A process killed here leaves the answer saved and the showing open:
        // the review log finds the answer later (recover.rs).
        #[cfg(test)]
        if store.failpoint(super::Failpoint::AfterCommit) {
            invalid_input!("showing: failpoint after_commit");
        }
        let review_id = self.showing_review_of_answer(card_id, last_step, Some(number));
        if row.origin == Origin::Outside {
            // A card from outside the pool can sit on top of Kuma's queue (a
            // rebuild gathers the pinned card), so Kuma may have kept the
            // queue, with a sibling this answer buried in it.
            self.clear_study_queues();
        }
        let answered = Answered {
            button,
            answer_ms,
            answered_at,
            survey_plan: &input.survey_plan,
        };
        // Without its review id the showing stays open, for the next read to
        // find its answer through the card (recover.rs).
        if let Some(review_id) = review_id {
            match store.graded(number, review_id, receipt_written, &answered) {
                Ok(true) => {}
                Ok(false) => tracing::warn!(number, "showing: graded, but no longer open"),
                Err(err) => tracing::warn!(?err, number, "showing: a saved grade was not stored"),
            }
        }
        Ok(OpChangesWithId {
            changes: Some(changes),
            id: review_id.map_or(0, |id| id.0),
        })
    }

    /// GradeShowing(0): the answer Kuma alone would save, with its review
    /// id. Nothing is stored but a journal line, and another when an old
    /// receipt that left the script's custom data no room was taken out
    /// (limit/stripped).
    fn showing_plain_grade(&mut self, mut answer: CardAnswer) -> Result<OpChangesWithId> {
        let card_id = CardId(answer.card_id);
        if let Some(new_state) = answer.new_state.as_mut() {
            if let Some(stripped) = new_state
                .custom_data
                .as_deref()
                .and_then(without_old_receipt)
            {
                new_state.custom_data = Some(stripped);
                self.showing_journal(
                    JournalKind::Limit,
                    "stripped",
                    None,
                    Some(card_id),
                    "plain_grade",
                );
            }
        }
        let last_step = self.undo_status().last_step;
        let changes = crate::services::SchedulerService::answer_card(self, answer)?;
        let review_id = self.showing_review_of_answer(card_id, last_step, None);
        let id = review_id.map_or(0, |id| id.0);
        self.showing_journal(
            JournalKind::Fallback,
            "plain_grade",
            None,
            Some(card_id),
            &id.to_string(),
        );
        Ok(OpChangesWithId {
            changes: Some(changes),
            id,
        })
    }

    /// The review Kuma's answer just saved for `card_id`: the Revlog::Added
    /// entry of the answer's undo step, newer than `last_step`. It holds the
    /// id the review was saved under, max + 1 after a collision. Without
    /// one, the card's newest review, journaled.
    fn showing_review_of_answer(
        &mut self,
        card_id: CardId,
        last_step: usize,
        number: Option<u64>,
    ) -> Option<RevlogId> {
        let from_undo = self
            .previous_undo_op()
            .filter(|step| step.counter > last_step && step.kind == Op::AnswerCard)
            .and_then(|step| {
                step.changes.iter().rev().find_map(|change| match change {
                    UndoableChange::Revlog(UndoableRevlogChange::Added(entry))
                        if entry.cid == card_id =>
                    {
                        Some(entry.id)
                    }
                    _ => None,
                })
            });
        if from_undo.is_some() {
            return from_undo;
        }
        let newest = self
            .storage
            .get_revlog_entries_for_card(card_id)
            .map(|entries| entries.iter().map(|entry| entry.id).max());
        let detail = match &newest {
            Ok(Some(id)) => format!("the card's newest review, {id}"),
            Ok(None) => "the card has no review".to_string(),
            Err(err) => format!("{err:?}"),
        };
        self.showing_journal(
            JournalKind::Error,
            "no_undo_entry",
            number,
            Some(card_id),
            &detail,
        );
        newest.ok().flatten()
    }
}
