// Copyright: Anki Software, LLC and contributors
// License: GNU AGPL, version 3 or later; http://www.gnu.org/licenses/agpl.html

//! The reads that mark nothing: StudyCounts, PreviewCards and ShowingStatus,
//! for the other screens and outside apps. None of them marks a card as
//! shown, moves a pin away from the open showing, or changes a showing. A
//! read that builds the current deck's queue first pins the open showing's
//! card again, so that the queue keeps it first.

use anki_proto::showing as pb;

use super::store::JournalKind;
use super::store::RowState;
use super::ticket::waiting;
use crate::prelude::*;
use crate::scheduler::queue::QueueEntryKind;
use crate::scheduler::queue::QueuedCard;
use crate::scheduler::queue::QueuedCards;

impl Collection {
    /// StudyCounts: Kuma's counts, from a fetch of no card. It moves the
    /// learning cutoff as `counts()` does; only a fetch of one card marks a
    /// card as shown.
    pub(super) fn showing_study_counts(&mut self) -> Result<anki_proto::scheduler::QueuedCards> {
        let pinned = self.showing_repin();
        let queued = self.get_queued_cards(0, false, true)?;
        self.showing_pin_again(pinned);
        Ok(queued.into())
    }

    /// PreviewCards: the next `limit` cards of a deck, with their answer
    /// states unless skipped. For the current deck (or deck 0), Kuma's fetch
    /// of at least two cards, which marks none, cut to `limit`. For another
    /// deck, after Kuma's day check, its queue built on the side
    /// (`deck_queue`), which leaves the current deck and Undo alone; its
    /// counts are those of the cards it lists.
    pub(super) fn showing_preview_cards(
        &mut self,
        input: pb::PreviewCardsRequest,
    ) -> Result<anki_proto::scheduler::QueuedCards> {
        let limit = input.limit as usize;
        let skip_states = input.skip_scheduling_states;
        let deck_id = DeckId(input.deck_id);
        if deck_id.0 == 0 || deck_id == self.get_current_deck()?.id {
            let pinned = self.showing_repin();
            let mut queued = self.get_queued_cards(limit.max(2), false, skip_states)?;
            queued.cards.truncate(limit);
            self.showing_pin_again(pinned);
            return Ok(queued.into());
        }
        // Kuma's day check first, as get_queues runs it: new RWKV scores for
        // that deck drop the current deck's queue, and with it the stale
        // queue that tells Kuma a day ended.
        self.showing_day_check()?;
        let entries = self.deck_queue(deck_id)?;
        let count = |kind| entries.iter().filter(|(_, of)| *of == kind).count();
        let mut queued = QueuedCards {
            cards: Vec::with_capacity(limit.min(entries.len())),
            new_count: count(QueueEntryKind::New),
            learning_count: count(QueueEntryKind::Learning),
            review_count: count(QueueEntryKind::Review),
            rwkv_review_potential: None,
        };
        for &(card_id, kind) in entries.iter().take(limit) {
            let card = self.storage.get_card(card_id)?.or_not_found(card_id)?;
            let (states, card) = if skip_states {
                (None, card)
            } else {
                let (states, card) = self.get_scheduling_states_inner(card, None)?;
                (Some(states), card)
            };
            queued.cards.push(QueuedCard {
                context: self.showing_context(&card)?,
                card,
                kind,
                states,
            });
        }
        Ok(queued.into())
    }

    /// ShowingStatus: the current showing, the store's health and its seed,
    /// and the deck's readiness (0: the current deck) as its last
    /// preparation of today left it, with the wait while it is not ready. It
    /// builds no queue and starts no preparation. Whether the deck is done
    /// stays with the deck list's own counts.
    pub(super) fn showing_read_status(
        &mut self,
        input: pb::ShowingStatusRequest,
    ) -> Result<pb::ShowingStatusResponse> {
        let mut status = pb::ShowingStatusResponse::default();
        let Some(store) = self.showing_store() else {
            return Ok(status);
        };
        match store.current() {
            Ok(current) => {
                status.store_ok = true;
                match current {
                    // As CurrentShowing: a survey the store could not finish
                    // no longer holds the study screen.
                    Some(row) if row.state == RowState::Waiting => {
                        if store.finish_failed() != Some(row.number) {
                            status.waiting = Some(waiting(&row));
                        }
                    }
                    Some(row) => {
                        status.open_number = row.number;
                        status.open_root_deck_id = row.root_deck_id.0;
                    }
                    None => {}
                }
            }
            Err(err) => self.showing_journal(
                JournalKind::Error,
                "showing_status",
                None,
                None,
                &format!("{err:?}"),
            ),
        }
        match store.seed() {
            Ok(seed) => status.seed = seed,
            Err(err) => {
                self.showing_journal(JournalKind::Error, "seed", None, None, &format!("{err:?}"))
            }
        }
        let deck_id = match input.deck_id {
            0 => self.get_current_deck()?.id,
            id => DeckId(id),
        };
        let (readiness, not_ready) = self.showing_status_readiness(&store, deck_id)?;
        status.set_readiness(readiness);
        status.not_ready = not_ready;
        Ok(status)
    }

    /// Pins the open showing's card again before a read builds the queue, if
    /// the session is on its root and the card passes its checks. Never
    /// fails: after an error (journaled) the read is Kuma's alone.
    fn showing_repin(&mut self) -> Option<(CardId, TimestampSecs)> {
        let pinned = self.showing_open_card().and_then(|card| {
            let Some(card) = card else {
                return Ok(None);
            };
            // As before a delivery: a rollover would take back a pin set
            // before it.
            self.showing_day_check()?;
            self.showing_pin(card.id, card.mtime);
            Ok(Some((card.id, card.mtime)))
        });
        pinned.unwrap_or_else(|err| {
            self.showing_journal(JournalKind::Error, "repin", None, None, &format!("{err:?}"));
            None
        })
    }

    /// The pins again after the read: a rebuild that could not keep the card
    /// first left the queue's pin empty.
    fn showing_pin_again(&mut self, pinned: Option<(CardId, TimestampSecs)>) {
        if let Some((card_id, mtime)) = pinned {
            self.showing_pin(card_id, mtime);
        }
    }

    /// The open showing's card, if the session is on its root and the card
    /// passes its checks.
    fn showing_open_card(&mut self) -> Result<Option<Card>> {
        let Some(store) = self.showing_store() else {
            return Ok(None);
        };
        let Some(row) = store.current()?.filter(|row| row.state == RowState::Open) else {
            return Ok(None);
        };
        if row.root_deck_id != self.get_current_deck()?.id {
            return Ok(None);
        }
        let Some(card) = self.storage.get_card(row.card_id)? else {
            return Ok(None);
        };
        let passes = self
            .showing_card_checks(row.root_deck_id, &card, Some(row.card_mtime))?
            .is_none();
        Ok(passes.then_some(card))
    }
}
