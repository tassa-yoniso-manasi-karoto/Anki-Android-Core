// Copyright: Anki Software, LLC and contributors
// License: GNU AGPL, version 3 or later; http://www.gnu.org/licenses/agpl.html

//! What showings read of RWKV's offline layer. Compiled as
//! scheduler::rwkv::offline::showing_readiness (two lines in
//! rwkv/offline.rs), so that it sees the layer's private state: the
//! registered model, the build's error, the replay's progress and a deck's
//! Instant switch. It holds only inherent Collection methods, which showing
//! code can call: rwkv.rs keeps `offline` private.

use std::sync::atomic::Ordering;

use super::build_error;
use super::registered_model;
use super::REPLAY_DONE;
use super::REPLAY_TOTAL;
use crate::prelude::*;
use crate::scheduler::showing::classify;
use crate::scheduler::showing::store;

impl Collection {
    /// Hook 4, at the end of `rwkv_offline_before_queue_build`: what the
    /// preparation of `deck_id`'s queue gave, recorded for the day in the
    /// session of this collection's store (wait.rs). `scored` is what
    /// `with_rwkv_offline_runtime` gave, which is true also when there is no
    /// runtime: whether the runtime is in is read now, after the preparation,
    /// which installs a finished build and drops a runtime whose history
    /// changed. Returns at once when there is no store. Never fails.
    pub(crate) fn showing_note_prepare(&mut self, deck_id: DeckId, scored: bool) {
        let Some(store) = store::registered(&self.col_path) else {
            return;
        };
        let day = match self.timing_today() {
            Ok(timing) => timing.days_elapsed,
            Err(err) => return tracing::warn!(?err, "showing: readiness not recorded"),
        };
        let instant = matches!(self.rwkv_offline_deck_uses_instant(deck_id), Ok(true));
        let runtime_present = self.state.rwkv_offline.is_some();
        let outcome = classify(
            instant,
            scored,
            runtime_present,
            registered_model().is_some(),
            &build_error(),
            (
                REPLAY_DONE.load(Ordering::Relaxed),
                REPLAY_TOTAL.load(Ordering::Relaxed),
            ),
        );
        store.note_prepared(deck_id, day, outcome, runtime_present);
    }

    /// Whether `deck_id`'s preset has RWKV-Instant on. A filtered deck has no
    /// preset: false.
    pub(crate) fn showing_deck_uses_instant(&mut self, deck_id: DeckId) -> Result<bool> {
        self.rwkv_offline_deck_uses_instant(deck_id)
    }

    /// Test only: RWKV's runtime with the sm113 Instant model, as the phone
    /// runs it (int8 states, the leak-free input rule), in line with the
    /// review log. The model is not registered: the registry is process-wide,
    /// and the tests run in parallel.
    #[cfg(test)]
    pub(crate) fn showing_load_test_model(&mut self) -> Result<()> {
        let model = super::SelectedOfflineModel {
            model: super::OfflineModel {
                path: std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("../qt/aqt/rwkv_inference/sm113/weights.f32.bin"),
                precision: crate::rwkv::StatePrecision::Int8,
            },
            leak_free_inputs: true,
            instant_path: None,
            instant_only: true,
        };
        let mut runtime = super::RwkvOfflineRuntime::load(model)?;
        self.rwkv_offline_sync_history(&mut runtime)?;
        self.state.rwkv_offline = Some(Box::new(runtime));
        Ok(())
    }
}
