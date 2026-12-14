//! A materialized plan and a pipelined plan share the same transaction writer.
use super::Row;
use crate::error::{Result, SeedKitError};
use crate::generate::engine::{self, GeneratedData};
use crate::generate::plan::{GenerationPlan, GenerationStrategy};
use crate::schema::types::DatabaseSchema;
use indexmap::IndexMap;

#[derive(Clone, Copy)]
pub(super) enum Input<'a> {
    Data(&'a GeneratedData),
    Plan(&'a GenerationPlan),
}

pub(super) struct Shape<'a> {
    pub count: usize,
    pub columns: Vec<&'a str>,
    pub fixed: bool,
}

impl<'a> Input<'a> {
    pub fn shapes(self) -> IndexMap<&'a str, Shape<'a>> {
        match self {
            Self::Data(data) => data
                .tables
                .iter()
                .map(|(name, rows)| {
                    let columns = rows
                        .first()
                        .into_iter()
                        .flat_map(|r| r.keys().map(String::as_str))
                        .collect();
                    let fixed = rows
                        .first()
                        .is_none_or(|first| rows.iter().all(|row| row.keys().eq(first.keys())));
                    (
                        name.as_str(),
                        Shape {
                            count: rows.len(),
                            columns,
                            fixed,
                        },
                    )
                })
                .collect(),
            Self::Plan(plan) => plan
                .table_plans
                .iter()
                .map(|table| {
                    let columns = table
                        .column_plans
                        .iter()
                        .filter(|c| {
                            !matches!(
                                c.strategy,
                                GenerationStrategy::Skip | GenerationStrategy::AutoIncrement
                            )
                        })
                        .map(|c| c.column_name.as_str())
                        .collect();
                    (
                        table.table_name.as_str(),
                        Shape {
                            count: table.row_count,
                            columns,
                            fixed: true,
                        },
                    )
                })
                .collect(),
        }
    }

    pub fn reader(self, schema: &DatabaseSchema) -> Reader<'a> {
        let plan = match self {
            Self::Data(data) => return Reader::Data(data.tables.iter()),
            Self::Plan(plan) => plan,
        };
        // One buffer in flight. Recycle consumed buffers so column names and
        // maps are only allocated during warmup. A failed transaction drops
        // the receiver and stops the producer on the next send.
        let (send, rx) = tokio::sync::mpsc::channel(1);
        let (recycle, pool) = std::sync::mpsc::channel();
        let (plan, schema) = (plan.clone(), schema.clone());
        let worker = tokio::task::spawn_blocking(move || {
            engine::stream(&plan, &schema, None, |batch| {
                let rows = std::mem::replace(batch.rows, pool.try_recv().unwrap_or_default());
                send.blocking_send(OwnedBatch {
                    name: batch.table.table_name.clone(),
                    start: batch.start,
                    rows,
                })
                .map_err(|_| SeedKitError::Other("Insert cancelled".into()))
            })
        });
        Reader::Stream {
            rx,
            recycle,
            worker: Some(worker),
            active: None,
        }
    }
}

pub(super) struct OwnedBatch {
    name: String,
    start: usize,
    rows: Vec<Row>,
}

pub(super) enum Reader<'a> {
    Data(indexmap::map::Iter<'a, String, Vec<Row>>),
    Stream {
        rx: tokio::sync::mpsc::Receiver<OwnedBatch>,
        recycle: std::sync::mpsc::Sender<Vec<Row>>,
        worker: Option<tokio::task::JoinHandle<Result<()>>>,
        active: Option<OwnedBatch>,
    },
}

impl Reader<'_> {
    /// Only report EOF once the producer has succeeded. A late error or panic
    /// must roll back prior batches just like a database error.
    pub async fn next(&mut self) -> Result<Option<(&str, usize, &[Row])>> {
        match self {
            Self::Data(iter) => Ok(iter
                .next()
                .map(|(name, rows)| (name.as_str(), 0, rows.as_slice()))),
            Self::Stream {
                rx,
                recycle,
                worker,
                active,
            } => {
                if let Some(previous) = active.take() {
                    let _ = recycle.send(previous.rows);
                }
                *active = rx.recv().await;
                if let Some(batch) = active {
                    return Ok(Some((&batch.name, batch.start, &batch.rows)));
                }
                if let Some(worker) = worker.take() {
                    worker.await.map_err(|_| {
                        SeedKitError::Other("Generation worker stopped unexpectedly".into())
                    })??;
                }
                Ok(None)
            }
        }
    }
}
