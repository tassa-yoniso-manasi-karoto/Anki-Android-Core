// Copyright: Anki Software, LLC and contributors
// License: GNU AGPL, version 3 or later; http://www.gnu.org/licenses/agpl.html

//! The wait for RWKV's numbers. Readiness is checked only at issue: open and
//! waiting showings are always served. On a deck whose preset has
//! RWKV-Instant on, nothing is issued, and no queue is built, until the
//! offline layer's preparation of the deck has scored it that day. The wait
//! lasts 30 s with no model registered, counted from the session's start
//! (the app registers its model soon after the collection opens), and 10
//! minutes while the history replays, counted from the first NotReady of a
//! not-ready episode. Both hold RWKV back for every deck, so an episode is
//! not tied to a deck: going to another deck and back does not start it
//! again. RWKV's runtime found in by any preparation ends it, and so does
//! the day's end. After the wait, and at once when the build or the scoring
//! failed, the showing is the card Kuma's own queue gives next, and the
//! journal says so, once per deck, day and reason.
//!
//! Hook 4 (readiness.rs) records what each preparation gave, by deck and
//! day: every answer bumps the model's generation, so a record by generation
//! would not outlive a card.

use std::time::Duration;
use std::time::Instant;

use anki_proto::showing as pb;
use anki_proto::showing::not_ready::Reason;

use super::store::lock;
use super::store::JournalKind;
use super::store::Store;
use super::Prepared;
use super::Readiness;
use crate::prelude::*;
use crate::scheduler::queue::QueueEntryKind;

/// How long an issue waits with no model registered: the app asks for RWKV
/// up to 10 s after the collection opens (RwkvOffline.kt).
pub(super) const NO_MODEL_WAIT: Duration = Duration::from_secs(30);
/// How long an issue waits while the model replays the review history: the
/// app's own poll of the replay gives up after 1,200 polls of 500 ms
/// (RwkvOffline.kt).
pub(super) const REPLAY_WAIT: Duration = Duration::from_secs(10 * 60);

/// What an issue records of readiness: its `readiness` column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum IssueReadiness {
    /// The root's preset has Instant off, or the root is a filtered deck:
    /// 'n/a'.
    NotInstant,
    /// RWKV's numbers of the root are ready: 'scored'.
    Scored,
    /// They are not, and the wait is over: Kuma's next card,
    /// 'fallback:<why>'.
    Fallback(&'static str),
}

impl IssueReadiness {
    pub(super) fn column(self) -> String {
        match self {
            IssueReadiness::NotInstant => "n/a".to_string(),
            IssueReadiness::Scored => "scored".to_string(),
            IssueReadiness::Fallback(why) => format!("fallback:{why}"),
        }
    }
}

/// What readiness lets an issue do.
pub(super) enum Ready {
    Issue(IssueReadiness),
    /// Issue nothing: RWKV's numbers are not ready.
    Wait(pb::NotReady),
}

/// A card's RWKV number, as an issue records it.
pub(super) struct CardScore {
    /// A review card with no number on an Instant root: it follows its due
    /// date, as plain Instant does.
    pub(super) unscored: bool,
    /// Its retrievability, when the root's scores hold one.
    pub(super) rwkv_r: Option<f32>,
}

/// The wait of a not-ready outcome: its limit, its reason, and the name of
/// the fallback once the wait is over.
fn wait_of(outcome: Readiness) -> Option<(Duration, Reason, &'static str)> {
    match outcome {
        Readiness::NoModel => Some((NO_MODEL_WAIT, Reason::NoModel, "no_model")),
        Readiness::Replaying { .. } => Some((REPLAY_WAIT, Reason::Replaying, "replaying")),
        _ => None,
    }
}

fn not_ready(outcome: Readiness, reason: Reason, waited: Duration) -> pb::NotReady {
    let (replay_done, replay_total) = match outcome {
        Readiness::Replaying { done, total } => (done, total),
        _ => (0, 0),
    };
    pb::NotReady {
        reason: reason as i32,
        replay_done,
        replay_total,
        waited_secs: u32::try_from(waited.as_secs()).unwrap_or(u32::MAX),
    }
}

impl Store {
    /// Hook 4's record: what the preparation of `deck_id`'s queue gave on
    /// `day`, and whether RWKV's runtime was in after it. A runtime in ends
    /// the not-ready episode, whatever the deck: what kept the numbers back
    /// is over. In tests, an Instant deck records the override instead, when
    /// one is set, and the override says whether the runtime is in.
    pub(crate) fn note_prepared(
        &self,
        deck_id: DeckId,
        day: u32,
        outcome: Readiness,
        runtime_present: bool,
    ) {
        let mut session = lock(&self.session);
        #[cfg(test)]
        let outcome = match session.readiness_override {
            Some(forced) if outcome != Readiness::NotInstant => forced,
            _ => outcome,
        };
        let runtime_in = match outcome {
            Readiness::NotInstant => runtime_present,
            Readiness::Scored | Readiness::ScoringFailed => true,
            _ => false,
        };
        if runtime_in {
            session.not_ready_since = None;
        }
        session.prepared.insert(deck_id, Prepared { day, outcome });
    }

    /// What the last preparation of `deck_id`'s queue gave, if it was made on
    /// `day`.
    pub(super) fn prepared(&self, deck_id: DeckId, day: u32) -> Option<Readiness> {
        lock(&self.session)
            .prepared
            .get(&deck_id)
            .filter(|prepared| prepared.day == day)
            .map(|prepared| prepared.outcome)
    }

    /// How long an issue has waited for RWKV's numbers, which `outcome`
    /// keeps back: with no model registered, since the session's start;
    /// while the history replays, since the first NotReady of the episode of
    /// `day`. When no episode runs for `day`, with `start`, one starts now.
    fn not_ready_for(&self, day: u32, outcome: Readiness, start: bool) -> Duration {
        let mut session = lock(&self.session);
        let episode = match session.not_ready_since {
            Some((since_day, since)) if since_day == day => since.elapsed(),
            _ => {
                if start {
                    session.not_ready_since = Some((day, Instant::now()));
                }
                Duration::ZERO
            }
        };
        match (outcome, session.started) {
            (Readiness::NoModel, Some(started)) => started.elapsed(),
            _ => episode,
        }
    }

    /// The wait is over, or never began: the showing is Kuma's next card.
    /// The journal says so once per root, day and reason.
    fn give_up(
        &self,
        root: DeckId,
        day: u32,
        why: &'static str,
        waited: Option<Duration>,
    ) -> IssueReadiness {
        let first = lock(&self.session).gave_up.insert((root, day, why));
        if first {
            let mut detail = format!("deck {}", root.0);
            if let Some(waited) = waited {
                detail += &format!(", waited {} s", waited.as_secs());
            }
            self.journal(JournalKind::Fallback, why, None, None, &detail);
        }
        IssueReadiness::Fallback(why)
    }
}

impl Collection {
    /// Readiness at issue, for a session on `root`:
    /// 1. its preset has Instant off, or it is a filtered deck: ready, 'n/a';
    /// 2. its record of today says Scored: ready;
    /// 3. otherwise the offline layer prepares it, as before a queue build:
    ///    it installs a finished build, restarts a lost one, and scores when
    ///    the runtime is in. Hook 4 records what it gave. Scored is ready.
    ///    NoModel and Replaying wait, each up to its limit. A failed build or
    ///    scoring, or a wait past its limit, falls back.
    pub(super) fn showing_readiness(&mut self, store: &Store, root: DeckId) -> Result<Ready> {
        if !self.showing_deck_uses_instant(root)? {
            return Ok(Ready::Issue(IssueReadiness::NotInstant));
        }
        if store.prepared(root, self.timing_today()?.days_elapsed) != Some(Readiness::Scored) {
            self.rwkv_offline_before_queue_build(root);
        }
        // Read again: a day may have ended during the preparation.
        let day = self.timing_today()?.days_elapsed;
        let Some(outcome) = store.prepared(root, day) else {
            invalid_input!("bug: deck {} was prepared, and no outcome recorded", root.0);
        };
        let Some((limit, reason, why)) = wait_of(outcome) else {
            return Ok(Ready::Issue(match outcome {
                Readiness::ScoringFailed => store.give_up(root, day, "scoring_failed", None),
                Readiness::BuildFailed => store.give_up(root, day, "build_failed", None),
                Readiness::Scored => IssueReadiness::Scored,
                _ => IssueReadiness::NotInstant,
            }));
        };
        let waited = store.not_ready_for(day, outcome, true);
        if waited >= limit {
            return Ok(Ready::Issue(store.give_up(root, day, why, Some(waited))));
        }
        Ok(Ready::Wait(not_ready(outcome, reason, waited)))
    }

    /// After the pick, whose queue build may have prepared the root again: a
    /// root that was scored and is no longer gives 'fallback:scoring'.
    pub(super) fn showing_still_scored(
        &mut self,
        store: &Store,
        root: DeckId,
        readiness: IssueReadiness,
    ) -> Result<IssueReadiness> {
        if readiness != IssueReadiness::Scored {
            return Ok(readiness);
        }
        let day = self.timing_today()?.days_elapsed;
        if store.prepared(root, day) == Some(Readiness::Scored) {
            return Ok(readiness);
        }
        Ok(store.give_up(root, day, "scoring", None))
    }

    /// The card's RWKV number among the root's scores of today, on an
    /// Instant root (plan item 6). A review card without one is unscored: it
    /// follows its due date, as plain Instant does.
    pub(super) fn showing_card_score(
        &mut self,
        root: DeckId,
        readiness: IssueReadiness,
        card_id: CardId,
        kind: QueueEntryKind,
    ) -> Result<CardScore> {
        if readiness == IssueReadiness::NotInstant {
            return Ok(CardScore {
                unscored: false,
                rwkv_r: None,
            });
        }
        let day = self.timing_today()?.days_elapsed;
        let entry = self
            .rwkv_review_queue_scores(root, day)
            .and_then(|scores| scores.get(&card_id).copied());
        Ok(CardScore {
            unscored: kind == QueueEntryKind::Review && entry.is_none(),
            rwkv_r: entry.map(|entry| entry.retrievability),
        })
    }

    /// ShowingStatus: the readiness of `deck_id` as its last preparation of
    /// today left it, with the wait while it is not ready; Unknown when it
    /// was not prepared today. It builds no queue and prepares nothing.
    pub(super) fn showing_status_readiness(
        &mut self,
        store: &Store,
        deck_id: DeckId,
    ) -> Result<(pb::Readiness, Option<pb::NotReady>)> {
        let day = self.timing_today()?.days_elapsed;
        let Some(outcome) = store.prepared(deck_id, day) else {
            return Ok((pb::Readiness::Unknown, None));
        };
        let Some((limit, reason, _)) = wait_of(outcome) else {
            let readiness = match outcome {
                Readiness::NotInstant => pb::Readiness::NotInstant,
                Readiness::Scored => pb::Readiness::Scored,
                _ => pb::Readiness::GaveUp,
            };
            return Ok((readiness, None));
        };
        let waited = store.not_ready_for(day, outcome, false);
        if waited >= limit {
            return Ok((pb::Readiness::GaveUp, None));
        }
        Ok((
            pb::Readiness::NotReady,
            Some(not_ready(outcome, reason, waited)),
        ))
    }
}
