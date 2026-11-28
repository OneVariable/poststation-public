use std::{num::NonZeroU64, sync::Arc};

use postcard_schema::Schema;
use serde::{Deserialize, Serialize};
use tracing::{Metadata, Subscriber};
use tracing_serde_structured::{self as tss, AsSerde};
use tracing_subscriber::{registry::LookupSpan, Layer};
use tss::SerializeId;
use uuid::Uuid;

use crate::state::Devices;

pub struct DbLayer {
    devices: Arc<Devices>,
    level: tracing::Level,
}

impl DbLayer {
    pub fn new(devices: Arc<Devices>, level: tracing::Level) -> Self {
        // Record the start of trace so we can get program start time
        let now = Uuid::now_v7();
        devices.record_trace(now, &TracingEventBorrowed::StartOfRun);
        Self { devices, level }
    }
}

#[derive(Debug, Serialize, Deserialize, Schema)]
pub enum TracingEventBorrowed<'a> {
    NewSpan {
        id: NonZeroU64,
        #[serde(borrow)]
        span: tss::SerializeAttributes<'a>,
    },
    Record {
        id: NonZeroU64,
        records: tss::SerializeRecord<'a>,
    },
    RecordFollowsFrom {
        span: NonZeroU64,
        follows: NonZeroU64,
    },
    Event {
        event: tss::SerializeEvent<'a>,
    },
    Enter {
        id: NonZeroU64,
    },
    Exit {
        id: NonZeroU64,
    },
    StartOfRun,
    Close {
        id: NonZeroU64,
    },
    IdChange {
        before: NonZeroU64,
        after: NonZeroU64,
    },
}

impl<'a> TracingEventBorrowed<'a> {
    pub fn to_bytes(&self) -> Vec<u8> {
        postcard::to_stdvec(self).unwrap()
    }
}

impl<S> Layer<S> for DbLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn enabled(
        &self,
        metadata: &Metadata<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) -> bool {
        metadata.level() <= &self.level
    }

    fn on_new_span(
        &self,
        attrs: &tracing_core::span::Attributes<'_>,
        id: &tracing_core::span::Id,
        ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        // println!("ONS: {:?} -> {:?}", id, ctx.span_scope(id).map(|mut m| {
        //     format!("{:?}", m.next().map(|m| (m.id(), m.parent().map(|m| m.id()))))
        // }));
        let now = Uuid::now_v7();
        let mut span = attrs.as_serde();
        if span.parent.is_none() && !span.is_root {
            span.parent = ctx.span(id).and_then(|m| {
                m.parent().map(|m| SerializeId {
                    id: m.id().into_non_zero_u64(),
                })
            });
        }
        let event = TracingEventBorrowed::NewSpan {
            id: id.into_non_zero_u64(),
            span,
        };
        self.devices.record_trace(now, &event);
    }

    fn on_record(
        &self,
        id: &tracing_core::span::Id,
        records: &tracing_core::span::Record<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let now = Uuid::now_v7();
        let records = records.as_serde();
        let event = TracingEventBorrowed::Record {
            id: id.into_non_zero_u64(),
            records,
        };
        self.devices.record_trace(now, &event);
    }

    fn on_follows_from(
        &self,
        span: &tracing_core::span::Id,
        follows: &tracing_core::span::Id,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let now = Uuid::now_v7();
        let event = TracingEventBorrowed::RecordFollowsFrom {
            span: span.into_non_zero_u64(),
            follows: follows.into_non_zero_u64(),
        };
        self.devices.record_trace(now, &event);
    }

    fn event_enabled(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) -> bool {
        event.metadata().level() <= &self.level
    }

    fn on_event(&self, event: &tracing::Event<'_>, ctx: tracing_subscriber::layer::Context<'_, S>) {
        let mut event = event.as_serde();
        // TODO FIXUP: "None" means "Current or root span"
        if event.parent.is_none() {
            event.parent = ctx.current_span().id().map(|id| SerializeId {
                id: id.into_non_zero_u64(),
            });
        }
        let now = Uuid::now_v7();
        let event = TracingEventBorrowed::Event { event };
        self.devices.record_trace(now, &event);
    }

    fn on_enter(
        &self,
        span: &tracing_core::span::Id,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let now = Uuid::now_v7();

        let event = TracingEventBorrowed::Enter {
            id: span.into_non_zero_u64(),
        };
        self.devices.record_trace(now, &event);
    }

    fn on_exit(
        &self,
        span: &tracing_core::span::Id,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let now = Uuid::now_v7();
        let event = TracingEventBorrowed::Exit {
            id: span.into_non_zero_u64(),
        };
        self.devices.record_trace(now, &event);
    }

    fn on_close(
        &self,
        id: tracing_core::span::Id,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let now = Uuid::now_v7();
        let event = TracingEventBorrowed::Close {
            id: id.into_non_zero_u64(),
        };
        self.devices.record_trace(now, &event);
    }

    fn on_id_change(
        &self,
        old: &tracing_core::span::Id,
        new: &tracing_core::span::Id,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let now = Uuid::now_v7();
        let event = TracingEventBorrowed::IdChange {
            before: old.into_non_zero_u64(),
            after: new.into_non_zero_u64(),
        };
        self.devices.record_trace(now, &event);
    }

    fn on_register_dispatch(&self, subscriber: &tracing::Dispatch) {
        let _ = subscriber;
    }

    fn on_layer(&mut self, subscriber: &mut S) {
        let _ = subscriber;
    }
}
