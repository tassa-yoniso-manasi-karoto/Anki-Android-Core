// Copyright: Anki Software, LLC and contributors
// License: GNU AGPL, version 3 or later; http://www.gnu.org/licenses/agpl.html

//! The survey's events. AppendSurveyEvents stores a page's events on their
//! showing as they come. UnsealedSurveyEvents gives the events the app has
//! not sealed into a file yet, a page at a time, with the showings they
//! name, and MarkSurveyEventsSealed moves the store's cursor past the ones
//! it sealed: meta 'sealed_through', which never goes back. RecordSurveyEvents
//! stores the app's own events, about no showing, loose; ReadSurveyEvents
//! reads any stored events back, sealed or not, for the survey's screens and
//! for Deckhand. No event is ever deleted.

use anki_proto::showing as pb;

use super::store::ShowingRow;
use super::store::StoredEvent;
use super::ticket::showing_state;
use crate::prelude::*;

/// The most events a page holds.
const PAGE_MAX: u32 = 900;

impl Collection {
    /// AppendSurveyEvents: the events are stored on showing `number`, by id,
    /// whatever its state, which stays as it is: an event that comes late is
    /// kept too. An id stored already with another content keeps the first,
    /// and is a clash, journaled; a newer draft of the same sheet takes the
    /// stored one's place instead (store.rs). Number 0, an unknown number, or
    /// no store: NOT_FOUND, and nothing is stored. A store error goes back to
    /// the app.
    pub(super) fn showing_append_survey_events(
        &mut self,
        input: pb::AppendSurveyEventsRequest,
    ) -> Result<pb::AppendSurveyEventsResponse> {
        let (state, clashes) = match self.showing_store() {
            Some(store) if input.number != 0 => store.append(input.number, &input.events)?,
            _ => (None, Vec::new()),
        };
        Ok(pb::AppendSurveyEventsResponse {
            state: showing_state(state) as i32,
            clashes,
        })
    }

    /// UnsealedSurveyEvents: the events past the sealed ones, in the order
    /// they were stored, at most `limit` (0 or more than 900: 900), and the
    /// showings they name. No store: an empty page.
    pub(super) fn showing_unsealed_survey_events(
        &mut self,
        input: pb::UnsealedSurveyEventsRequest,
    ) -> Result<pb::SurveyEventPage> {
        let Some(store) = self.showing_store() else {
            return Ok(pb::SurveyEventPage::default());
        };
        let (events, rows) = store.unsealed(page_limit(input.limit))?;
        Ok(event_page(events, &rows))
    }

    /// RecordSurveyEvents: the events are stored loose, with no showing, by
    /// id, as AppendSurveyEvents stores them (no draft takes another's
    /// place). They are then unsealed, with showing 0. No store: stored is
    /// false, and nothing is stored. A store error goes back to the app.
    pub(super) fn showing_record_survey_events(
        &mut self,
        input: pb::RecordSurveyEventsRequest,
    ) -> Result<pb::RecordSurveyEventsResponse> {
        let Some(store) = self.showing_store() else {
            return Ok(pb::RecordSurveyEventsResponse::default());
        };
        Ok(pb::RecordSurveyEventsResponse {
            stored: true,
            clashes: store.record(&input.events)?,
        })
    }

    /// ReadSurveyEvents: the stored events, sealed or not, that match every
    /// filter given, at most `limit` (0 or more than 900: 900), in seq order
    /// or the largest first, and the showings they name. Moves no mark and
    /// no showing. No store: an empty page.
    pub(super) fn showing_read_survey_events(
        &mut self,
        input: pb::ReadSurveyEventsRequest,
    ) -> Result<pb::SurveyEventPage> {
        let Some(store) = self.showing_store() else {
            return Ok(pb::SurveyEventPage::default());
        };
        let query = pb::ReadSurveyEventsRequest {
            limit: page_limit(input.limit),
            ..input
        };
        let (events, rows) = store.read(&query)?;
        Ok(event_page(events, &rows))
    }

    /// MarkSurveyEventsSealed: the events up to `through_seq` are sealed,
    /// and not given again. The mark never goes back, and never passes the
    /// last event stored. No store: nothing.
    pub(super) fn showing_mark_survey_events_sealed(
        &mut self,
        input: pb::MarkSurveyEventsSealedRequest,
    ) -> Result<()> {
        if let Some(store) = self.showing_store() {
            store.mark_sealed(input.through_seq)?;
        }
        Ok(())
    }
}

/// A page's size: `limit`, but 900 when it is 0 or more than 900.
fn page_limit(limit: u32) -> u32 {
    match limit {
        0 => PAGE_MAX,
        limit => limit.min(PAGE_MAX),
    }
}

/// A page of these events and the showings they name. Its last_seq is the
/// largest seq in it.
fn event_page(events: Vec<StoredEvent>, rows: &[ShowingRow]) -> pb::SurveyEventPage {
    pb::SurveyEventPage {
        last_seq: events.iter().map(|stored| stored.seq).max().unwrap_or(0),
        events: events.into_iter().map(stored_event).collect(),
        showings: rows.iter().map(sealed_showing).collect(),
    }
}

fn stored_event(stored: StoredEvent) -> pb::StoredSurveyEvent {
    pb::StoredSurveyEvent {
        seq: stored.seq,
        showing: stored.showing.unwrap_or_default(),
        event: Some(stored.event),
    }
}

/// A showing, as its events are sealed with it. The button and the time
/// taken are 0 when it was not answered, as its answer's time is: an open
/// showing whose grade was started holds a button.
fn sealed_showing(row: &ShowingRow) -> pb::SealedShowing {
    pb::SealedShowing {
        number: row.number,
        state: showing_state(Some(row.state)) as i32,
        card_id: row.card_id.0,
        note_id: row.note_id.0,
        review_id: row.review_id.map_or(0, |id| id.0),
        button: row.answered_at.and(row.button).unwrap_or_default(),
        milliseconds_taken: row.answered_at.and(row.answer_ms).unwrap_or_default(),
        answered_at_millis: row.answered_at.map_or(0, |at| at.0),
        helped: row.helped,
        abandoned: row.abandoned.unwrap_or_default(),
    }
}
