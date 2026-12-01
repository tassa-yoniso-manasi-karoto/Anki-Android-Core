// Copyright: Anki Software, LLC and contributors
// License: GNU AGPL, version 3 or later; http://www.gnu.org/licenses/agpl.html

//! What showings need of Kuma's queue. Compiled as
//! scheduler::queue::showing_access (one line in queue/mod.rs), so that it
//! sees the queue's private items: the pins, the day check, the queue's own
//! order and the scheduling context.
//!
//! Kuma keeps two pins: the collection's `shown_card` (the card on screen,
//! with its mtime then), and the queue's `shown_top_card`. Each rebuild keeps
//! the pinned card first while it is unchanged, but a rollover clears
//! `shown_card`, and any one-card fetch moves both pins. So a showing sets
//! them again at each call, and its card is delivered by id.

use super::new_scheduling_context;
use super::QueueEntryKind;
use super::QueuedCard;
use super::QueuedCards;
use crate::prelude::*;

impl Collection {
    /// Kuma's day check. At a rollover it clears the queues, `shown_card` and
    /// Undo, and unburies: run it before pinning, as `get_queues` would undo
    /// a pin set before it.
    pub(crate) fn showing_day_check(&mut self) -> Result<()> {
        self.clear_queues_if_day_changed()
    }

    /// Pins `card_id`, as it was at `mtime`, as the card on screen: the next
    /// rebuild keeps it first. On a rebuild, the old queue's pin wins over
    /// `shown_card`, so both are set.
    pub(crate) fn showing_pin(&mut self, card_id: CardId, mtime: TimestampSecs) {
        self.state.shown_card = Some((card_id, mtime));
        if let Some(queues) = &mut self.state.card_queues {
            queues.mark_top_card_shown(Some(card_id));
        }
    }

    /// Takes away the pins `card_id` holds, as an answer does.
    pub(crate) fn showing_unpin(&mut self, card_id: CardId) {
        if self
            .state
            .shown_card
            .is_some_and(|(shown, _)| shown == card_id)
        {
            self.state.shown_card = None;
        }
        if let Some(queues) = &mut self.state.card_queues {
            if queues.shown_top_card == Some(card_id) {
                queues.mark_top_card_shown(None);
            }
        }
    }

    /// Test only: the queue's pin. None when no queue is built.
    #[cfg(test)]
    pub(crate) fn showing_queue_pin(&self) -> Option<Option<CardId>> {
        self.state
            .card_queues
            .as_ref()
            .map(|queues| queues.shown_top_card)
    }

    /// Whether `card_id` is in Kuma's queue of the current deck, built if
    /// needed.
    pub(crate) fn showing_in_queue(&mut self, card_id: CardId) -> Result<bool> {
        Ok(self
            .get_queues()?
            .iter()
            .any(|entry| entry.card_id() == card_id))
    }

    /// Kuma's scheduling context of `card`, as a fetch gives it.
    pub(crate) fn showing_context(
        &mut self,
        card: &Card,
    ) -> Result<anki_proto::scheduler::SchedulingContext> {
        new_scheduling_context(self, card)
    }

    /// Delivers `card` by id, as `kind`, with what a one-card fetch gives:
    /// its answer states, its context and the counts. The day check, the
    /// pins, the queue (built if needed, keeping the card first), the pins
    /// again. The states come from `get_scheduling_states_inner`, which
    /// writes nothing and unsuspends only its own copy of a suspended card of
    /// the pool. Unlike a fetch, the card need not be in the queue, nor at
    /// its top: grading a card below the top makes Kuma drop the queue.
    pub(crate) fn showing_deliver(
        &mut self,
        card: Card,
        kind: QueueEntryKind,
    ) -> Result<QueuedCards> {
        self.clear_queues_if_day_changed()?;
        self.showing_pin(card.id, card.mtime);
        let queues = self.get_queues()?;
        queues.mark_top_card_shown(Some(card.id));
        let counts = queues.counts();
        let rwkv_review_potential = queues.rwkv_review_potential();
        self.state.shown_card = Some((card.id, card.mtime));
        let (states, card) = self.get_scheduling_states_inner(card, None)?;
        let context = new_scheduling_context(self, &card)?;
        Ok(QueuedCards {
            cards: vec![QueuedCard {
                card,
                kind,
                states: Some(states),
                context,
            }],
            new_count: counts.new,
            learning_count: counts.learning,
            review_count: counts.review,
            rwkv_review_potential,
        })
    }
}
