//! Statements of one transaction sent at once, a flight: each is written before any answer is
//! awaited, so the flight takes one round trip, and the server runs them in the order sent.
//!
//! A flight holds statements that do not read one another's answers. Every value of a flight is
//! bound before any of its statements is sent, and those its connection does not keep prepared
//! are prepared first, in a flight of their own. The answer to each is read before the flight
//! ends, and it ends with the first error in the order sent, mapped as it would be were its
//! statement run alone: the statements after it meet the transaction it aborted.

use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::task::Poll;

use nurt_connector::sqlgen::{SqlValue, Statement};
use nurt_connector::{ConnectorError, Result};
use tokio_postgres::Row;
use tokio_postgres::error::SqlState;

use super::{ANY_ROWS, Bound, Fits, Found, Preparing, READABLE, Tx, bind, refs, refused, rows_of};
use crate::connect::failed;

/// What a server's refusal of a statement with a `SQLSTATE` makes of the error it would be.
type Answer = Box<dyn FnOnce(ConnectorError) -> ConnectorError + Send>;

/// A future of a flight, which borrows what the flight sends.
type Sending<'f, T> = Pin<Box<dyn Future<Output = T> + Send + 'f>>;

/// Statements sent at once, in the order they were asked.
#[derive(Default)]
pub(in crate::destination) struct Flight {
    sent: Vec<Sent>,
    /// How the refusal of each statement with a `SQLSTATE` is told, where it is told apart.
    told: Vec<Option<Told>>,
}

/// A refusal told apart from the others of a statement: its `SQLSTATE`, and what it makes of the
/// error.
struct Told {
    sqlstate: SqlState,
    answer: Answer,
}

/// A statement of a flight, as it is sent.
enum Sent {
    /// A read kept prepared on its connection, whose rows are asked.
    Query(Statement),
    /// A statement prepared as said, whose count of rows changed is asked.
    Run(Statement, Preparing),
    /// A statement of no values sent as a simple query, prepared nowhere, and what is being done
    /// where it fails.
    Simple(String, &'static str),
}

/// A statement of a flight that binds values, as it is prepared.
struct Binding<'s> {
    statement: &'s Statement,
    preparing: Preparing,
    fits: Fits,
}

impl Sent {
    /// The statement whose values are bound, where it has any.
    fn binding(&self) -> Option<Binding<'_>> {
        match self {
            Self::Query(statement) => Some(Binding {
                statement,
                preparing: Preparing::Kept,
                fits: READABLE,
            }),
            Self::Run(statement, preparing) => Some(Binding {
                statement,
                preparing: *preparing,
                fits: ANY_ROWS,
            }),
            Self::Simple(..) => None,
        }
    }
}

/// A statement of a flight, prepared: its connection's, or one prepared now.
struct Ready {
    statement: tokio_postgres::Statement,
    found: Found,
}

/// A statement of a flight, prepared, and its values bound.
struct Asked<'a> {
    statement: tokio_postgres::Statement,
    values: Vec<Bound<'a>>,
    found: Found,
}

/// A text a flight prepares now, and the places of the flight that ask it.
struct Preparation<'s> {
    binding: Binding<'s>,
    places: Vec<usize>,
}

/// What the statements of a flight answered, each at the place [`Flight`] gave it.
#[derive(Debug)]
pub(in crate::destination) struct Answers(Vec<Answered>);

/// What one statement of a flight answered.
#[derive(Debug)]
enum Answered {
    /// The rows of a read, until they are taken.
    Rows(Option<Vec<Vec<SqlValue>>>),
    /// The rows a statement run changed, as the server counts them.
    Changed(u64),
    /// A simple query's end, which counts nothing.
    Done,
}

impl Answers {
    /// The rows the read at `place` returned.
    ///
    /// # Panics
    ///
    /// Where `place` is not a read of the flight, or its rows were taken: a bug of the caller's.
    pub(in crate::destination) fn rows(&mut self, place: usize) -> Vec<Vec<SqlValue>> {
        match self.0.get_mut(place) {
            Some(Answered::Rows(rows)) => rows.take(),
            _ => None,
        }
        .expect("the place of a read of the flight, taken once")
    }

    /// The rows the statement run at `place` changed, as the server counts them.
    ///
    /// # Panics
    ///
    /// Where `place` is not a statement the flight ran: a bug of the caller's.
    pub(in crate::destination) fn changed(&self, place: usize) -> u64 {
        match self.0.get(place) {
            Some(Answered::Changed(changed)) => *changed,
            _ => panic!("place {place} is no statement the flight ran"),
        }
    }
}

impl Flight {
    /// Asks the rows of `statement`, a read kept prepared on its connection; returns its place.
    pub(in crate::destination) fn query(&mut self, statement: Statement) -> usize {
        self.ask(Sent::Query(statement), None)
    }

    /// Asks that `statement` be run, kept prepared on its connection; returns its place.
    pub(in crate::destination) fn run_kept(&mut self, statement: Statement) -> usize {
        self.ask(Sent::Run(statement, Preparing::Kept), None)
    }

    /// Asks that `statement` be run, prepared for its one use; returns its place.
    pub(in crate::destination) fn run(&mut self, statement: Statement) -> usize {
        self.ask(Sent::Run(statement, Preparing::ForOneUse), None)
    }

    /// Asks that `statement` be run as [`run_kept`](Self::run_kept) runs it, where the server's
    /// refusal of it with `sqlstate` is what `answer` makes of the error; returns its place.
    pub(in crate::destination) fn answered_kept(
        &mut self,
        statement: Statement,
        sqlstate: SqlState,
        answer: impl FnOnce(ConnectorError) -> ConnectorError + Send + 'static,
    ) -> usize {
        let answer: Answer = Box::new(answer);
        let sent = Sent::Run(statement, Preparing::Kept);
        self.ask(sent, Some(Told { sqlstate, answer }))
    }

    /// Asks that `sql`, a statement of no values, be sent as a simple query, prepared nowhere,
    /// `what` being done where it fails; returns its place.
    pub(in crate::destination) fn simple(&mut self, sql: String, what: &'static str) -> usize {
        self.ask(Sent::Simple(sql, what), None)
    }

    fn ask(&mut self, sent: Sent, told: Option<Told>) -> usize {
        self.sent.push(sent);
        self.told.push(told);
        self.sent.len() - 1
    }

    /// Sends the flight in `tx`: what each statement answered.
    pub(in crate::destination) async fn send(self, tx: &Tx<'_>) -> Result<Answers> {
        let ready = prepared(tx, &self.sent).await?;
        self.sending(tx, ready, None).await
    }

    /// Sends the flight in `tx` as [`send`](Self::send) does, after `first`, which ends the `COPY`
    /// in progress.
    ///
    /// A statement prepared while the `COPY` is in progress would wait behind its end, which
    /// waits for the flight: where a statement is not kept prepared, or its kept types refuse its
    /// values, which prepares it again, the `COPY` is ended first, and the flight sent once it is.
    pub(in crate::destination) async fn send_after(
        self,
        tx: &Tx<'_>,
        first: impl Future<Output = Result<u64>> + Send,
    ) -> Result<Answers> {
        let ready = kept(tx, &self.sent).filter(|ready| binds(&self.sent, ready));
        let Some(ready) = ready else {
            first.await?;
            return self.send(tx).await;
        };
        self.sending(tx, ready, Some(Box::pin(first))).await
    }

    /// Sends the flight's statements, prepared as `ready` holds them, each bound, after `first`
    /// where there is one.
    async fn sending<'f>(
        self,
        tx: &'f Tx<'_>,
        ready: Vec<Option<Ready>>,
        first: Option<Sending<'f, Result<u64>>>,
    ) -> Result<Answers> {
        let Self { sent, told } = self;
        let bound = bound(tx, &sent, ready).await?;
        let values: Vec<_> = bound
            .iter()
            .map(|bound| bound.as_ref().map(|bound| refs(&bound.values)))
            .collect();
        let after = first.is_some();
        let mut sending: Vec<Sending<'_, Ran>> = Vec::new();
        if let Some(first) = first {
            sending.push(Box::pin(async move { Ran::First(first.await) }));
        }
        let transaction = &tx.transaction;
        for ((sent, bound), values) in sent.iter().zip(&bound).zip(&values) {
            sending.push(match (sent, bound, values) {
                (Sent::Query(_), Some(bound), Some(values)) => {
                    Box::pin(
                        async move { Ran::Rows(transaction.query(&bound.statement, values).await) },
                    )
                }
                (Sent::Run(..), Some(bound), Some(values)) => Box::pin(async move {
                    Ran::Changed(transaction.execute(&bound.statement, values).await)
                }),
                (Sent::Simple(sql, _), ..) => {
                    Box::pin(async move { Ran::Done(transaction.batch_execute(sql).await) })
                }
                _ => unreachable!("a statement with values is bound, and one without is not"),
            });
        }
        let mut ran = in_order(sending).await.into_iter();
        if after && let Some(Ran::First(ended)) = ran.next() {
            ended?;
        }
        let mut answered = Vec::with_capacity(sent.len());
        let asked = sent.iter().zip(told).zip(&bound);
        for (((sent, told), bound), ran) in asked.zip(ran) {
            let found = bound.as_ref().map(|bound| bound.found);
            answered.push(answer_of(tx, sent, told, found, ran)?);
        }
        Ok(Answers(answered))
    }
}

/// What a statement of a flight came to, as the driver gave it.
enum Ran {
    /// What ended the `COPY` in progress before the flight.
    First(Result<u64>),
    Rows(Result<Vec<Row>, tokio_postgres::Error>),
    Changed(Result<u64, tokio_postgres::Error>),
    Done(Result<(), tokio_postgres::Error>),
}

/// What `sent`, found as `found` says, answered as it `ran`: its rows, where it is a read, the
/// rows it changed, where it is run, or the connector's error of its refusal, which `told` makes
/// where it tells it apart.
fn answer_of(
    tx: &Tx<'_>,
    sent: &Sent,
    told: Option<Told>,
    found: Option<Found>,
    ran: Ran,
) -> Result<Answered> {
    let refusal = match ran {
        Ran::Rows(Ok(rows)) => return rows_of(&rows).map(|rows| Answered::Rows(Some(rows))),
        Ran::Changed(Ok(changed)) => return Ok(Answered::Changed(changed)),
        Ran::Done(Ok(())) => return Ok(Answered::Done),
        Ran::First(_) => unreachable!("what ends a COPY is answered first"),
        Ran::Rows(Err(error)) | Ran::Changed(Err(error)) | Ran::Done(Err(error)) => error,
    };
    let told = told.filter(|told| refusal.code() == Some(&told.sqlstate));
    let error = match (sent, found) {
        (Sent::Query(statement), Some(found)) => refused(
            tx,
            &statement.sql,
            Preparing::Kept,
            found,
            "running a query",
            refusal,
        ),
        (Sent::Run(statement, preparing), Some(found)) => refused(
            tx,
            &statement.sql,
            *preparing,
            found,
            "running a statement",
            refusal,
        ),
        (Sent::Simple(sql, what), _) => {
            tx.note(&refusal, sql);
            failed(what)(refusal)
        }
        _ => unreachable!("a statement with values was found prepared"),
    };
    Err(match told {
        Some(told) => (told.answer)(error),
        None => error,
    })
}

/// The statement each of `sent` is sent as, where it binds values, as its connection keeps it;
/// none where one is not kept.
fn kept(tx: &Tx<'_>, sent: &[Sent]) -> Option<Vec<Option<Ready>>> {
    let mut ready = Vec::with_capacity(sent.len());
    for sent in sent {
        let Some(binding) = sent.binding() else {
            ready.push(None);
            continue;
        };
        if binding.preparing != Preparing::Kept {
            return None;
        }
        let statement = tx.kept.get(&binding.statement.sql)?;
        ready.push(Some(Ready {
            statement,
            found: Found::Kept,
        }));
    }
    Some(ready)
}

/// Whether each of `sent`, prepared as `ready` holds it, takes its values, which nothing need be
/// prepared again for.
fn binds(sent: &[Sent], ready: &[Option<Ready>]) -> bool {
    sent.iter().zip(ready).all(|(sent, ready)| {
        let (Some(binding), Some(ready)) = (sent.binding(), ready) else {
            return true;
        };
        let params = &binding.statement.params;
        (binding.fits.check)(&ready.statement)
            .and_then(|()| bind(&ready.statement, params))
            .is_ok()
    })
}

/// The statement each of `sent` is sent as, where it binds values: as its connection keeps it, or
/// prepared now, those not kept prepared at once, each text once, in the order asked, the first
/// refusal told.
async fn prepared(tx: &Tx<'_>, sent: &[Sent]) -> Result<Vec<Option<Ready>>> {
    let mut ready: Vec<Option<Ready>> = Vec::with_capacity(sent.len());
    let mut preparing: Vec<Preparation<'_>> = Vec::new();
    for (place, sent) in sent.iter().enumerate() {
        ready.push(None);
        let Some(binding) = sent.binding() else {
            continue;
        };
        let kept = (binding.preparing == Preparing::Kept)
            .then(|| tx.kept.get(&binding.statement.sql))
            .flatten();
        if let Some(statement) = kept {
            ready[place] = Some(Ready {
                statement,
                found: Found::Kept,
            });
            continue;
        }
        let asked = preparing.iter_mut().find(|asked| {
            asked.binding.statement.sql == binding.statement.sql
                && asked.binding.preparing == binding.preparing
        });
        match asked {
            Some(asked) => asked.places.push(place),
            None => preparing.push(Preparation {
                binding,
                places: vec![place],
            }),
        }
    }
    let preparations: Vec<Sending<'_, _>> = preparing
        .iter()
        .map(|preparation| -> Sending<'_, _> {
            Box::pin(tx.prepare(&preparation.binding.statement.sql))
        })
        .collect();
    let preparations = in_order(preparations).await;
    for (preparation, prepared) in preparing.into_iter().zip(preparations) {
        let Preparation { binding, places } = preparation;
        let statement = prepared.map_err(failed(binding.fits.what))?;
        if binding.preparing == Preparing::Kept {
            tx.kept.keep(&binding.statement.sql, statement.clone());
        }
        for place in places {
            ready[place] = Some(Ready {
                statement: statement.clone(),
                found: Found::Prepared,
            });
        }
    }
    Ok(ready)
}

/// Each of `sent`, prepared as `ready` holds it, checked and its values bound, before any is sent.
///
/// A statement its connection kept that is refused is prepared again first, alone, since the
/// types it holds may be those of a table that has changed since it was prepared: it is refused
/// only as one prepared now would be.
async fn bound<'a>(
    tx: &Tx<'_>,
    sent: &'a [Sent],
    ready: Vec<Option<Ready>>,
) -> Result<Vec<Option<Asked<'a>>>> {
    let mut bound = Vec::with_capacity(sent.len());
    for (sent, ready) in sent.iter().zip(ready) {
        let (Some(binding), Some(ready)) = (sent.binding(), ready) else {
            bound.push(None);
            continue;
        };
        let Binding {
            statement,
            preparing,
            fits,
        } = binding;
        let checked = |prepared: &tokio_postgres::Statement| {
            let values = (fits.check)(prepared).and_then(|()| bind(prepared, &statement.params));
            #[cfg(test)]
            if values.is_ok() && preparing == Preparing::Kept {
                tx.kept.note(&statement.sql, &statement.params);
            }
            values
        };
        let refusal = match checked(&ready.statement) {
            Ok(values) => {
                bound.push(Some(Asked {
                    statement: ready.statement,
                    values,
                    found: ready.found,
                }));
                continue;
            }
            Err(refusal) => refusal,
        };
        if preparing == Preparing::Kept {
            tx.kept.forget(&statement.sql);
        }
        if ready.found == Found::Prepared {
            return Err(refusal);
        }
        let again = tx
            .prepare(&statement.sql)
            .await
            .map_err(failed(fits.what))?;
        let values = checked(&again)?;
        tx.kept.keep(&statement.sql, again.clone());
        bound.push(Some(Asked {
            statement: again,
            values,
            found: Found::Prepared,
        }));
    }
    Ok(bound)
}

/// Runs `futures` at once, each first polled in its order, and returns their outputs in that
/// order.
///
/// The driver queues a statement's request as its future is first polled, so the server runs
/// them in this order. Neither `futures`' `join_all`, which polls thirty or more futures through
/// `FuturesOrdered`, nor `tokio::join!`, which turns where it starts, holds to it.
async fn in_order<T>(mut futures: Vec<Sending<'_, T>>) -> Vec<T> {
    let mut outputs: Vec<Option<T>> = futures.iter().map(|_| None).collect();
    poll_fn(|cx| {
        let mut pending = false;
        for (future, output) in futures.iter_mut().zip(&mut outputs) {
            if output.is_none() {
                match future.as_mut().poll(cx) {
                    Poll::Ready(ready) => *output = Some(ready),
                    Poll::Pending => pending = true,
                }
            }
        }
        if pending {
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    })
    .await;
    outputs
        .into_iter()
        .map(|output| output.expect("every future of the flight is ready"))
        .collect()
}
