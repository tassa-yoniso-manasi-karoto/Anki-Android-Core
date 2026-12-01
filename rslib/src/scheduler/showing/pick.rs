// Copyright: Anki Software, LLC and contributors
// License: GNU AGPL, version 3 or later; http://www.gnu.org/licenses/agpl.html

//! The pick: which card the next showing shows. The sources, in order: [phase
//! 4: the show-now list], the tests' `next_pick`, [phase 5: the round's
//! policy], then Kuma's own next card. Every pick passes the card checks
//! before it is issued.

use super::store::JournalKind;
use super::store::Origin;
use super::store::PickReason;
use super::store::Store;
use super::Ending;
use crate::card::CardQueue;
use crate::card::CardType;
use crate::prelude::*;
use crate::scheduler::queue::QueueEntryKind;
use crate::scheduler::queue::QueuedCards;

pub(super) enum Pick {
    /// Kuma's next card, fetched as the study screen fetches it, which sets
    /// both pins. `card` is the stored card, `kind` the queue's own label.
    Pool {
        queued: QueuedCards,
        card: Card,
        kind: QueueEntryKind,
    },
    /// A card chosen by id, to be delivered by id.
    ById {
        card: Card,
        kind: QueueEntryKind,
        origin: Origin,
        reason: PickReason,
        helped: bool,
    },
    /// Kuma's next card failed the card checks: our rule disagrees with
    /// Kuma's, so it is served unnumbered rather than ended and picked again
    /// for ever.
    Mismatch(QueuedCards),
    /// Nothing left: the counts.
    Empty(QueuedCards),
}

impl Collection {
    /// The card of the next showing in a session on `root` (the current
    /// deck).
    pub(super) fn showing_pick(&mut self, store: &Store, root: DeckId) -> Result<Pick> {
        // [phase 4: the show-now list]
        // The tests' pick by id (never outside tests).
        if let Some((card_id, helped)) = store.take_next_pick() {
            if let Some(pick) =
                self.showing_pick_by_id(root, card_id, PickReason::Forced, helped)?
            {
                return Ok(pick);
            }
        }
        // [phase 5: the round's policy]
        self.showing_pick_from_pool(root)
    }

    /// A pick by id, if the card passes the checks; else a journal line, and
    /// None so that the next source is tried. Origin pool when the card is in
    /// Kuma's queue of the root, else outside.
    fn showing_pick_by_id(
        &mut self,
        root: DeckId,
        card_id: CardId,
        reason: PickReason,
        helped: bool,
    ) -> Result<Option<Pick>> {
        let checked = match self.storage.get_card(card_id)? {
            None => Err(Ending::Deleted),
            Some(card) => match self.showing_card_checks(root, &card, None)? {
                Some(ending) => Err(ending),
                None => Ok(card),
            },
        };
        let card = match checked {
            Ok(card) => card,
            Err(ending) => {
                self.showing_journal(
                    JournalKind::Fallback,
                    "pick_failed",
                    None,
                    Some(card_id),
                    ending.as_str(),
                );
                return Ok(None);
            }
        };
        let origin = if self.showing_in_queue(card.id)? {
            Origin::Pool
        } else {
            Origin::Outside
        };
        Ok(Some(Pick::ById {
            kind: kind_by_id(&card),
            card,
            origin,
            reason,
            helped,
        }))
    }

    /// Kuma's own next card: `get_queued_cards(1, false, false)`, suspended
    /// cards of the pool included.
    fn showing_pick_from_pool(&mut self, root: DeckId) -> Result<Pick> {
        let queued = self.get_queued_cards(1, false, false)?;
        let Some(first) = queued.cards.first() else {
            return Ok(Pick::Empty(queued));
        };
        let (card_id, kind) = (first.card.id, first.kind);
        let card = self.storage.get_card(card_id)?.or_not_found(card_id)?;
        if let Some(ending) = self.showing_card_checks(root, &card, None)? {
            self.showing_journal(
                JournalKind::Error,
                "check_mismatch",
                None,
                Some(card_id),
                ending.as_str(),
            );
            return Ok(Pick::Mismatch(queued));
        }
        Ok(Pick::Pool { queued, card, kind })
    }
}

/// The queue a card picked by id is served as. A suspended card that passed
/// the checks is one of the pool, which Kuma's builder gathers as new.
/// Otherwise the card's type, not its queue column: from the column, Kuma
/// labels an interday relearning step Review (entry.rs), where the builder
/// gathers it as Learning.
fn kind_by_id(card: &Card) -> QueueEntryKind {
    if card.queue == CardQueue::Suspended {
        return QueueEntryKind::New;
    }
    match card.ctype {
        CardType::New => QueueEntryKind::New,
        CardType::Learn | CardType::Relearn => QueueEntryKind::Learning,
        CardType::Review => QueueEntryKind::Review,
    }
}
