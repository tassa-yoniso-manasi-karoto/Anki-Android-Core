// Copyright: Anki Software, LLC and contributors
// License: GNU AGPL, version 3 or later; http://www.gnu.org/licenses/agpl.html

use std::path::Path;
use std::sync::Arc;

use anki_proto::collection::OpChangesWithId;
use anki_proto::generic;
use anki_proto::scheduler::QueuedCards;
use anki_proto::showing as pb;

use super::store;
use super::store::Store;
use crate::prelude::*;

impl crate::services::ShowingService for Collection {
    fn open_showing_store(&mut self, input: generic::String) -> Result<()> {
        self.showing_open_store(Path::new(&input.val))
    }

    fn current_showing(&mut self) -> Result<pb::CurrentShowingResponse> {
        self.showing_current()
    }

    fn grade_showing(&mut self, input: pb::GradeShowingRequest) -> Result<OpChangesWithId> {
        self.showing_grade(input)
    }

    fn pass_helped(&mut self, input: pb::PassHelpedRequest) -> Result<pb::ShowingAck> {
        self.showing_pass_helped(input)
    }

    fn finish_survey(
        &mut self,
        input: pb::FinishSurveyRequest,
    ) -> Result<pb::FinishSurveyResponse> {
        self.showing_finish_survey(input)
    }

    fn end_showing(&mut self, input: pb::EndShowingRequest) -> Result<pb::ShowingAck> {
        self.showing_end(input)
    }

    fn study_counts(&mut self) -> Result<QueuedCards> {
        self.showing_study_counts()
    }

    fn preview_cards(&mut self, input: pb::PreviewCardsRequest) -> Result<QueuedCards> {
        self.showing_preview_cards(input)
    }

    fn showing_status(
        &mut self,
        input: pb::ShowingStatusRequest,
    ) -> Result<pb::ShowingStatusResponse> {
        self.showing_read_status(input)
    }

    fn backup_store(&mut self, input: generic::String) -> Result<()> {
        let Some(store) = self.showing_store() else {
            return self.showing_refusal("no_store", None, None);
        };
        let dest = Path::new(&input.val);
        if store.is_own_file(dest) {
            return self.showing_refusal("backup_onto_store", None, None);
        }
        store.backup(dest)
    }

    fn append_survey_events(
        &mut self,
        input: pb::AppendSurveyEventsRequest,
    ) -> Result<pb::AppendSurveyEventsResponse> {
        self.showing_append_survey_events(input)
    }

    fn unsealed_survey_events(
        &mut self,
        input: pb::UnsealedSurveyEventsRequest,
    ) -> Result<pb::SurveyEventPage> {
        self.showing_unsealed_survey_events(input)
    }

    fn mark_survey_events_sealed(
        &mut self,
        input: pb::MarkSurveyEventsSealedRequest,
    ) -> Result<()> {
        self.showing_mark_survey_events_sealed(input)
    }

    fn record_survey_events(
        &mut self,
        input: pb::RecordSurveyEventsRequest,
    ) -> Result<pb::RecordSurveyEventsResponse> {
        self.showing_record_survey_events(input)
    }

    fn read_survey_events(
        &mut self,
        input: pb::ReadSurveyEventsRequest,
    ) -> Result<pb::SurveyEventPage> {
        self.showing_read_survey_events(input)
    }
}

impl Collection {
    /// OpenShowingStore: the same path already registered changes nothing;
    /// otherwise the store is opened, migrated and given its meta, and takes
    /// the place of any other store of this collection. On error, the
    /// registry is left as it was. Refused: an empty path (no_path), an
    /// in-memory collection (in_memory), and a path the store must never
    /// take (bad_path).
    fn showing_open_store(&mut self, path: &Path) -> Result<()> {
        if path.as_os_str().is_empty() {
            return self.showing_refusal("no_path", None, None);
        }
        if self.col_path == Path::new(":memory:") {
            return self.showing_refusal("in_memory", None, None);
        }
        if self.showing_bad_store_path(path) {
            return self.showing_refusal("bad_path", None, None);
        }
        let registered = store::registered(&self.col_path).is_some_and(|store| store.path == path);
        if !registered {
            let store = Store::open(path, self.storage.creation_stamp()?)?;
            store::register(&self.col_path, Arc::new(store));
        }
        self.showing_store();
        Ok(())
    }

    /// A path the store must never take: the collection's own file or one of
    /// its SQLite companions, into which the store's schema would be written
    /// (the collection sets no user_version), or a file in the media folder,
    /// which media sync would upload while it is open.
    fn showing_bad_store_path(&self, path: &Path) -> bool {
        let collection = ["", "-wal", "-shm", "-journal"].iter().any(|suffix| {
            let file = store::with_suffix(&self.col_path, suffix);
            path == file || same_file::is_same_file(path, &file).unwrap_or(false)
        });
        collection || in_folder(path, &self.media_folder)
    }
}

/// Whether `path` lies in `folder`, as written, or once both are resolved
/// (links, "..").
fn in_folder(path: &Path, folder: &Path) -> bool {
    if folder.as_os_str().is_empty() {
        return false;
    }
    if path.starts_with(folder) {
        return true;
    }
    let (Some(parent), Ok(folder)) = (path.parent(), std::fs::canonicalize(folder)) else {
        return false;
    };
    std::fs::canonicalize(parent).is_ok_and(|parent| parent.starts_with(folder))
}
