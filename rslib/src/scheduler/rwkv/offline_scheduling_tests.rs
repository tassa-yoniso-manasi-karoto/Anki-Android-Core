// Copyright: Ankitects Pty Ltd and contributors
// License: GNU AGPL, version 3 or later; http://www.gnu.org/licenses/agpl.html

//! What scheduling on the phone must keep doing through updates of the fork
//! and of AnkiDroid: a card RWKV doesn't score follows its FSRS due date, a
//! scored card is ready at or below its own target, the model state updated
//! answer by answer equals one rebuilt from the history, and FSRS-7 keeps a
//! memory state and ordered answer buttons.

use anki_proto::scheduler::card_answer::Rating;
use anki_proto::scheduler::CardAnswer;

use super::*;
use crate::config::BoolKey;
use crate::deckconfig::FsrsVersion;
use crate::services::SchedulerService;
use crate::tests::open_fs_test_collection;
use crate::tests::CardAdder;

/// The default deck with RWKV-Instant in `order`, and FSRS on.
fn instant_collection(order: ReviewCardOrder) -> Result<Collection> {
    let mut col = Collection::new();
    col.set_config_bool(BoolKey::Fsrs, true, false)?;
    col.update_default_deck_config(|config| {
        config.rwkv_review_instant_order_enabled = true;
        config.review_order = order as i32;
    });
    Ok(col)
}

/// A review card of the default deck whose FSRS due date is in `days`.
fn review_card(col: &mut Collection, days: &'static str) -> CardId {
    CardAdder::new().due_dates([days]).add(col)[0].id
}

/// RWKV's numbers (and each card's own target) as the offline layer installs
/// them before a queue build.
fn install_scores(col: &mut Collection, scores: &[(CardId, f32, Option<f32>)]) -> Result<()> {
    let entries = scores
        .iter()
        .map(|&(card_id, retrievability, target_retention)| {
            (
                card_id,
                RwkvReviewQueueScoreEntry {
                    retrievability,
                    intervening_reviews: None,
                    target_retention,
                },
            )
        })
        .collect();
    col.set_rwkv_review_queue_score_entries(DeckId(1), entries)
}

/// The cards the study queue shows, in order; they also make its count.
fn queued(col: &mut Collection) -> Result<Vec<CardId>> {
    let queued = col.get_queued_cards(100, false, true)?;
    let cards: Vec<_> = queued.cards.iter().map(|card| card.card.id).collect();
    assert_eq!(queued.review_count, cards.len());
    Ok(cards)
}

fn sorted(mut cards: Vec<CardId>) -> Vec<CardId> {
    cards.sort();
    cards
}

/// Answers as the app does.
fn answer(col: &mut Collection, card_id: CardId, rating: Rating) -> Result<()> {
    let states = col.get_scheduling_states(card_id)?;
    let new_state = match rating {
        Rating::Again => states.again,
        Rating::Hard => states.hard,
        Rating::Good => states.good,
        Rating::Easy => states.easy,
    };
    let _ = SchedulerService::answer_card(
        col,
        CardAnswer {
            card_id: card_id.0,
            current_state: Some(states.current.into()),
            new_state: Some(new_state.into()),
            rating: rating as i32,
            answered_at_millis: TimestampMillis::now().0,
            milliseconds_taken: 5_000,
            ..Default::default()
        },
    )?;
    Ok(())
}

/// A card RWKV gives no score is shown from its FSRS due date on, not before,
/// in the same queue as the scored cards: in the order "due date, then deck",
/// and in RWKV's own.
#[test]
fn unscored_review_follows_its_fsrs_due_date_beside_scored_cards() -> Result<()> {
    for order in [
        ReviewCardOrder::DayThenDeck,
        ReviewCardOrder::RetrievabilityAscending,
    ] {
        let mut col = instant_collection(order)?;
        let due_today = review_card(&mut col, "0");
        let due_tomorrow = review_card(&mut col, "1");
        let scored = review_card(&mut col, "7");
        install_scores(&mut col, &[(scored, 0.5, Some(0.85))])?;

        let queue = queued(&mut col)?;
        assert!(!queue.contains(&due_tomorrow), "{order:?}: shown early");
        assert_eq!(
            sorted(queue.clone()),
            sorted(vec![due_today, scored]),
            "{order:?}"
        );
        if order == ReviewCardOrder::DayThenDeck {
            assert_eq!(queue, vec![due_today, scored]);
        }
    }
    Ok(())
}

/// A scored card is ready once RWKV's number is at or below the card's own
/// target, which can differ from card to card, or at or below the preset's
/// desired retention when it has none.
#[test]
fn scored_review_is_ready_at_or_below_its_own_target() -> Result<()> {
    let mut col = instant_collection(ReviewCardOrder::DayThenDeck)?;
    col.update_default_deck_config(|config| config.desired_retention = 0.8);
    // due next week: only RWKV's number can make them ready today
    let [at_own, above_own, raised, at_preset, above_preset] =
        [(); 5].map(|_| review_card(&mut col, "7"));
    install_scores(
        &mut col,
        &[
            (at_own, 0.8, Some(0.8)),
            (above_own, 0.8, Some(0.79)),
            (raised, 0.85, Some(0.9)),
            (at_preset, 0.8, None),
            (above_preset, 0.81, None),
        ],
    )?;

    assert_eq!(
        sorted(queued(&mut col)?),
        sorted(vec![at_own, raised, at_preset])
    );
    Ok(())
}

/// The Small size's Instant model alone, as the phone runs it for presets
/// without RWKV-Curve (int8 states, the leak-free input rule).
fn small_instant_model() -> SelectedOfflineModel {
    SelectedOfflineModel {
        model: OfflineModel {
            path: Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../qt/aqt/rwkv_inference/sm98/weights.f32.bin"),
            precision: StatePrecision::Int8,
        },
        leak_free_inputs: true,
        instant_path: None,
        instant_only: true,
    }
}

/// RWKV reads every answer: the model state the phone updates answer by
/// answer (each button, a same-day repeat, a relearning step) must equal
/// the one rebuilt from the review history, as after an app update.
#[test]
fn answers_absorbed_one_by_one_equal_a_rebuild_from_the_history() -> Result<()> {
    let (mut col, _dir) = open_fs_test_collection("rwkv-absorbed");
    col.set_config_bool(BoolKey::Fsrs, true, false)?;
    col.update_default_deck_config(|config| config.rwkv_review_instant_order_enabled = true);
    let cards: Vec<_> = (0..5).map(|_| review_card(&mut col, "0")).collect();
    // history from before RWKV was loaded
    answer(&mut col, cards[0], Rating::Good)?;
    answer(&mut col, cards[1], Rating::Good)?;
    let mut runtime = RwkvOfflineRuntime::load(small_instant_model())?;
    col.rwkv_offline_sync_history(&mut runtime)?;
    col.state.rwkv_offline = Some(Box::new(runtime));

    let absorbed_reviews = |col: &Collection| {
        col.state
            .rwkv_offline
            .as_ref()
            .and_then(|runtime| runtime.identity.as_ref())
            .map(|identity| identity.review_count)
    };
    for (card, rating) in [
        (cards[2], Rating::Again),
        (cards[3], Rating::Hard),
        (cards[4], Rating::Easy),
        (cards[0], Rating::Good),
        (cards[2], Rating::Good),
    ] {
        let before = absorbed_reviews(&col).expect("the model state was dropped");
        answer(&mut col, card, rating)?;
        assert_eq!(
            absorbed_reviews(&col),
            Some(before + 1),
            "{rating:?} was not absorbed"
        );
    }

    // the same query rows (and so the same clock) for both states
    let rows = col
        .rwkv_review_input_rows_for_cards(RwkvReviewInputRowsForCardsRequest {
            card_ids: cards.iter().map(|card| card.0).collect(),
            include_new_cards: true,
            ..Default::default()
        })?
        .rows;
    assert_eq!(rows.len(), cards.len());
    let mut rebuilt = RwkvOfflineRuntime::load(small_instant_model())?;
    col.rwkv_offline_sync_history(&mut rebuilt)?;
    let updated = col.state.rwkv_offline.as_mut().unwrap();
    assert_eq!(updated.identity, rebuilt.identity);
    let absorbed = score_rows(updated, &rows)?;
    let rebuilt = score_rows(&mut rebuilt, &rows)?;
    assert_eq!(absorbed.len(), rows.len());
    for (absorbed, rebuilt) in absorbed.iter().zip(&rebuilt) {
        assert_eq!(absorbed.card_id, rebuilt.card_id);
        assert!(
            (absorbed.retrievability - rebuilt.retrievability).abs() <= 1e-4,
            "card {}: {} answer by answer, {} rebuilt",
            absorbed.card_id,
            absorbed.retrievability,
            rebuilt.retrievability
        );
    }
    Ok(())
}

/// The card as it will be once its interval has passed: due now, its last
/// answer that much further back.
fn wait_until_due(col: &mut Collection, mut card: Card) -> Result<()> {
    let timing = col.timing_today()?;
    let waited = match card.queue {
        CardQueue::Learn => {
            let secs = i64::from(card.due) - timing.now.0;
            card.due = timing.now.0 as i32;
            secs
        }
        CardQueue::Review | CardQueue::DayLearn => {
            let days = i64::from(card.due) - i64::from(timing.days_elapsed);
            card.due = timing.days_elapsed as i32;
            days * 86_400
        }
        _ => 0,
    };
    card.last_review_time = card.last_review_time.map(|time| time.adding_secs(-waited));
    col.storage.update_card(&card)?;
    col.clear_study_queues();
    Ok(())
}

/// FSRS-7 keeps a memory state through a card's learning, reviews, a lapse
/// and relearning, and its buttons stay in the order Again < Hard < Good <
/// Easy at every step.
#[test]
fn fsrs7_keeps_a_memory_state_and_ordered_buttons_after_every_answer() -> Result<()> {
    let mut col = Collection::new();
    col.set_config_bool(BoolKey::Fsrs, true, false)?;
    col.update_default_deck_config(|config| config.fsrs_version = FsrsVersion::Seven as i32);
    let card_id = CardAdder::new().add(&mut col)[0].id;
    for rating in [
        Rating::Good,
        Rating::Good,
        Rating::Good,
        Rating::Again,
        Rating::Good,
        Rating::Hard,
        Rating::Easy,
    ] {
        let states = col.get_scheduling_states(card_id)?;
        let secs = [states.again, states.hard, states.good, states.easy]
            .map(|state| state.interval_kind().as_seconds());
        assert!(
            secs.windows(2).all(|pair| pair[0] < pair[1]),
            "buttons before {rating:?}: {secs:?} s"
        );
        answer(&mut col, card_id, rating)?;
        let card = col.storage.get_card(card_id)?.unwrap();
        let memory = card
            .memory_state
            .unwrap_or_else(|| panic!("no memory state after {rating:?}"));
        // FSRS-7's state: its stability and its fast-memory stability
        assert!(
            memory.stability.is_finite() && memory.stability > 0.0,
            "after {rating:?}: {memory:?}"
        );
        assert!(
            memory.stability_fast.is_some(),
            "after {rating:?}: {memory:?}"
        );
        assert!(
            (1.0..=10.0).contains(&memory.difficulty),
            "after {rating:?}: {memory:?}"
        );
        wait_until_due(&mut col, card)?;
    }
    Ok(())
}
