use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::poll_fn;
use std::ops::ControlFlow;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use futures_util::StreamExt;
use sqlx_core::Either;
use sqlx_core::error::BoxDynError;
use sqlx_core::executor::{Execute, Executor};
use worker::send::SendWrapper;
use worker_sys::D1PreparedStatement;

use crate::arguments::D1Arguments;
use crate::batch::{IntoBatch, Results, StatementResult, missing_result};
use crate::error::D1Error;
use crate::query_result::D1QueryResult;
use crate::row::D1Row;
use crate::statement::D1Statement;
use crate::type_info::D1TypeInfo;
use crate::{D1, D1Connection, ResultFuture};

/// TODO: docs.
pub struct Pipeline {
    #[cfg_attr(not(target_arch = "wasm32"), allow(dead_code))]
    conn: D1Connection,
    queue: Queue<D1PreparedStatement>,
}

struct Queue<S> {
    state: SendWrapper<RefCell<State<S>>>,
}

struct Ticket<'a, S> {
    queue: &'a Queue<S>,
    id: u64,
}

struct State<S> {
    entries: VecDeque<Entry<S>>,
    next_ticket: u64,
}

struct Entry<S> {
    ticket: u64,
    stage: Stage<S>,
    waker: Option<Waker>,
}

enum Stage<S> {
    Queued { statement: S, is_read: bool },
    Sent,
    Done(Result<StatementResult, sqlx_core::Error>),
}

impl Pipeline {
    /// TODO: docs.
    pub fn batch<'q, B>(
        &'q self,
        batch: B,
    ) -> impl Future<Output = Result<B::Output, sqlx_core::Error>> + Send
    where
        B: IntoBatch<'q>,
        B::Output: 'q,
    {
        let parts = batch.into_batch().into_parts();

        async move {
            let (statements, decode) = parts.map_err(sqlx_core::Error::Encode)?;

            let mut results = self.enqueue(statements)?.all().await?;

            decode(&mut results).await
        }
    }

    /// TODO: docs.
    pub async fn drive<F: Future>(&self, future: F) -> F::Output {
        self.queue
            .drive(future, |statements| self.run(statements))
            .await
    }

    /// TODO: docs.
    pub fn new(conn: D1Connection) -> Self {
        Self {
            conn,
            queue: Queue::new(),
        }
    }

    fn enqueue(
        &self,
        statements: Vec<(&str, Option<D1Arguments>)>,
    ) -> Result<Ticket<'_, D1PreparedStatement>, sqlx_core::Error> {
        let statements = statements
            .into_iter()
            .map(|(sql, arguments)| self.prepare(sql, arguments))
            .collect::<Result<Vec<_>, _>>()?;

        Ok(self.queue.enqueue(statements, false))
    }

    async fn fetch(
        &self,
        sql: &str,
        arguments: Result<Option<D1Arguments>, BoxDynError>,
    ) -> Result<StatementResult, sqlx_core::Error> {
        let arguments = arguments.map_err(sqlx_core::Error::Encode)?;

        self.queue
            .enqueue([self.prepare(sql, arguments)?], is_select(sql))
            .one()
            .await
    }

    fn prepare(
        &self,
        sql: &str,
        arguments: Option<D1Arguments>,
    ) -> Result<D1PreparedStatement, sqlx_core::Error> {
        #[cfg(not(target_arch = "wasm32"))]
        {
            let _ = (sql, arguments);
            panic!(
                "native `Pipeline`: Invalid use of `sqlx_d1`. Be sure to use `sqlx_d1` where the \
                 target is set to `wasm32-unknown-unknown` !"
            )
        }
        #[cfg(target_arch = "wasm32")]
        {
            crate::batch::prepare(&self.conn.inner, sql, arguments)
        }
    }

    fn run(
        &self,
        statements: Vec<D1PreparedStatement>,
    ) -> impl Future<Output = Result<Results, sqlx_core::Error>> + Send {
        #[cfg(not(target_arch = "wasm32"))]
        {
            let _ = statements;
            async {
                panic!(
                    "native `Pipeline::drive`: Invalid use of `sqlx_d1`. Be sure to use `sqlx_d1` \
                     where the target is set to `wasm32-unknown-unknown` !"
                )
            }
        }
        #[cfg(target_arch = "wasm32")]
        {
            worker::send::SendFuture::new(crate::batch::run(&self.conn.inner, statements))
        }
    }
}

impl<S> Queue<S> {
    fn deliver(&self, tickets: &[u64], results: Result<Results, sqlx_core::Error>) {
        let results = match results {
            Ok(results) => results.into_iter().map(Ok).collect::<Vec<_>>(),
            Err(error) => {
                let mut errors = (1..tickets.len())
                    .map(|_| Err(copy_of(&error)))
                    .collect::<Vec<_>>();
                errors.push(Err(error));
                errors
            }
        };

        let mut results = results.into_iter();
        let mut wakers = Vec::new();
        let mut state = self.state.0.borrow_mut();

        for ticket in tickets {
            let result = results.next().unwrap_or_else(|| Err(missing_result()));

            let entry = state
                .entries
                .iter_mut()
                .find(|entry| entry.ticket == *ticket && matches!(entry.stage, Stage::Sent));

            if let Some(entry) = entry {
                entry.stage = Stage::Done(result);
                wakers.extend(entry.waker.take());
            }
        }

        drop(state);

        wakers.into_iter().for_each(Waker::wake);
    }

    async fn drive<F, R>(&self, future: F, mut run: impl FnMut(Vec<S>) -> R) -> F::Output
    where
        F: Future,
        R: Future<Output = Result<Results, sqlx_core::Error>>,
    {
        let mut future = pin!(future);

        loop {
            let step = poll_fn(|cx| {
                if let Poll::Ready(output) = future.as_mut().poll(cx) {
                    return Poll::Ready(ControlFlow::Break(output));
                }
                match self.take_batch() {
                    Some(batch) => Poll::Ready(ControlFlow::Continue(batch)),
                    None => Poll::Pending,
                }
            })
            .await;

            let (statements, tickets) = match step {
                ControlFlow::Break(output) => return output,
                ControlFlow::Continue(batch) => batch,
            };

            let results = run(statements).await;

            self.deliver(&tickets, results);
        }
    }

    fn enqueue(&self, statements: impl IntoIterator<Item = S>, is_read: bool) -> Ticket<'_, S> {
        let mut state = self.state.0.borrow_mut();

        let id = state.next_ticket;
        state.next_ticket += 1;

        state
            .entries
            .extend(statements.into_iter().map(|statement| Entry {
                ticket: id,
                stage: Stage::Queued { statement, is_read },
                waker: None,
            }));

        Ticket { queue: self, id }
    }

    fn new() -> Self {
        Self {
            state: SendWrapper(RefCell::new(State {
                entries: VecDeque::new(),
                next_ticket: 0,
            })),
        }
    }

    fn take_batch(&self) -> Option<(Vec<S>, Vec<u64>)> {
        let mut state = self.state.0.borrow_mut();

        let (start, ticket, is_read) =
            state
                .entries
                .iter()
                .enumerate()
                .find_map(|(index, entry)| match entry.stage {
                    Stage::Queued { is_read, .. } => Some((index, entry.ticket, is_read)),
                    _ => None,
                })?;

        let mut statements = Vec::new();
        let mut tickets = Vec::new();

        for entry in state.entries.range_mut(start..) {
            match std::mem::replace(&mut entry.stage, Stage::Sent) {
                Stage::Queued {
                    statement,
                    is_read: entry_is_read,
                } if if is_read {
                    entry_is_read
                } else {
                    entry.ticket == ticket
                } =>
                {
                    statements.push(statement);
                    tickets.push(entry.ticket);
                }
                stage => {
                    entry.stage = stage;
                    break;
                }
            }
        }

        Some((statements, tickets))
    }
}

impl<S> Ticket<'_, S> {
    async fn all(self) -> Result<Results, sqlx_core::Error> {
        let mut results = Results::new();

        while let Some(result) = poll_fn(|cx| self.poll_next(cx)).await {
            results.push_back(result?);
        }

        Ok(results)
    }

    async fn one(self) -> Result<StatementResult, sqlx_core::Error> {
        poll_fn(|cx| self.poll_next(cx))
            .await
            .unwrap_or_else(|| Err(missing_result()))
    }

    fn poll_next(
        &self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<StatementResult, sqlx_core::Error>>> {
        let mut state = self.queue.state.0.borrow_mut();

        let Some(index) = state
            .entries
            .iter()
            .position(|entry| entry.ticket == self.id)
        else {
            return Poll::Ready(None);
        };

        let entry = &mut state.entries[index];

        if !matches!(entry.stage, Stage::Done(_)) {
            entry.waker = Some(cx.waker().clone());
            return Poll::Pending;
        }

        match state.entries.remove(index).map(|entry| entry.stage) {
            Some(Stage::Done(result)) => Poll::Ready(Some(result)),
            _ => Poll::Ready(None),
        }
    }
}

impl std::fmt::Debug for Pipeline {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Pipeline").finish_non_exhaustive()
    }
}

impl<S> Drop for Ticket<'_, S> {
    fn drop(&mut self) {
        self.queue
            .state
            .0
            .borrow_mut()
            .entries
            .retain(|entry| entry.ticket != self.id);
    }
}

impl<'c> Executor<'c> for &'c Pipeline {
    type Database = D1;

    fn fetch_many<'e, 'q: 'e, E>(
        self,
        mut query: E,
    ) -> futures_core::stream::BoxStream<'e, Result<Either<D1QueryResult, D1Row>, sqlx_core::Error>>
    where
        'c: 'e,
        E: 'q + Execute<'q, D1>,
    {
        let sql = query.sql();
        let arguments = query.take_arguments();

        let items = async move {
            let (rows, query_result) = match self.fetch(sql, arguments).await {
                Ok(result) => (result.rows, Ok(Either::Left(result.query_result))),
                Err(error) => (Vec::new(), Err(error)),
            };

            futures_util::stream::iter(
                rows.into_iter()
                    .map(|row| Ok(Either::Right(row)))
                    .chain(std::iter::once(query_result)),
            )
        };

        Box::pin(futures_util::stream::once(items).flatten())
    }

    fn fetch_optional<'e, 'q: 'e, E>(self, mut query: E) -> ResultFuture<'e, Option<D1Row>>
    where
        'c: 'e,
        E: 'q + Execute<'q, D1>,
    {
        let sql = query.sql();
        let arguments = query.take_arguments();

        Box::pin(async move {
            let result = self.fetch(sql, arguments).await?;
            Ok(result.rows.into_iter().next())
        })
    }

    fn prepare_with<'e, 'q: 'e>(
        self,
        sql: &'q str,
        _parameters: &'e [D1TypeInfo],
    ) -> ResultFuture<'e, D1Statement<'q>>
    where
        'c: 'e,
    {
        Box::pin(async {
            Ok(D1Statement {
                sql: std::borrow::Cow::Borrowed(sql),
            })
        })
    }

    fn describe<'e, 'q: 'e>(
        self,
        _sql: &'q str,
    ) -> ResultFuture<'e, sqlx_core::describe::Describe<D1>>
    where
        'c: 'e,
    {
        Box::pin(async {
            Err(sqlx_core::Error::Protocol(
                "a pipeline can't describe a statement".into(),
            ))
        })
    }
}

fn copy_of(error: &sqlx_core::Error) -> sqlx_core::Error {
    let message = match error {
        sqlx_core::Error::Database(error) => error.to_string(),
        error => error.to_string(),
    };

    D1Error::from(worker::Error::RustError(message)).into()
}

fn is_select(sql: &str) -> bool {
    let sql = sql.trim().trim_end_matches(';');

    sql.get(..6)
        .is_some_and(|keyword| keyword.eq_ignore_ascii_case("select"))
        && !sql.contains(';')
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::Wake;

    use futures_util::future::join;

    use super::*;
    use crate::query_result::D1QueryResult;

    const FAILING: usize = 0;

    #[derive(Default)]
    struct Db {
        batches: RefCell<Vec<Vec<usize>>>,
    }

    #[derive(Default)]
    struct Flag(AtomicBool);

    impl Db {
        async fn run(&self, statements: Vec<usize>) -> Result<Results, sqlx_core::Error> {
            self.batches.borrow_mut().push(statements.clone());

            if statements.contains(&FAILING) {
                return Err(sqlx_core::Error::Protocol("the batch failed".into()));
            }

            Ok(statements
                .into_iter()
                .map(|statement| StatementResult {
                    rows: Vec::new(),
                    query_result: D1QueryResult {
                        rows_affected: statement,
                        last_insert_row_id: 0,
                    },
                })
                .collect())
        }
    }

    impl Wake for Flag {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Relaxed);
        }
    }

    fn drive<F: Future>(queue: &Queue<usize>, db: &Db, future: F) -> F::Output {
        let mut future = pin!(queue.drive(future, |statements| db.run(statements)));
        let mut cx = Context::from_waker(Waker::noop());

        for _ in 0..100 {
            if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
                return output;
            }
        }

        panic!("the future didn't complete");
    }

    async fn group<const N: usize>(
        queue: &Queue<usize>,
        statements: [usize; N],
    ) -> Result<Vec<usize>, String> {
        let results = queue.enqueue(statements, false).all().await;

        results
            .map(|results| {
                results
                    .into_iter()
                    .map(|result| result.query_result.rows_affected)
                    .collect()
            })
            .map_err(|error| error.to_string())
    }

    async fn read(queue: &Queue<usize>, statement: usize) -> Result<usize, String> {
        single(queue, statement, true).await
    }

    async fn single(
        queue: &Queue<usize>,
        statement: usize,
        is_read: bool,
    ) -> Result<usize, String> {
        let result = queue.enqueue([statement], is_read).one().await;

        result
            .map(|result| result.query_result.rows_affected)
            .map_err(|error| error.to_string())
    }

    async fn write(queue: &Queue<usize>, statement: usize) -> Result<usize, String> {
        single(queue, statement, false).await
    }

    #[test]
    fn batches_can_be_awaited_in_send_futures() {
        #[expect(dead_code)]
        trait Rename {
            fn rename(
                &self,
                name: &str,
            ) -> impl Future<Output = Result<i64, sqlx_core::Error>> + Send;
        }

        impl Rename for Pipeline {
            async fn rename(&self, name: &str) -> Result<i64, sqlx_core::Error> {
                let (_, count) = self
                    .batch((
                        crate::batch::execute(crate::query("UPDATE users SET name = ?").bind(name)),
                        crate::batch::fetch_one(crate::query_scalar::<i64>(
                            "SELECT COUNT(*) FROM users",
                        )),
                    ))
                    .await?;

                Ok(count)
            }
        }
    }

    #[test]
    fn concurrent_reads_share_a_batch() {
        let (queue, db) = (Queue::new(), Db::default());

        let output = drive(&queue, &db, async {
            let (a, b) = join(read(&queue, 1), read(&queue, 2)).await;
            read(&queue, a.unwrap() + b.unwrap()).await
        });

        assert_eq!(output, Ok(3));
        assert_eq!(*db.batches.borrow(), [vec![1, 2], vec![3]]);
    }

    #[test]
    fn delivering_results_wakes_the_query() {
        let (queue, db) = (Queue::new(), Db::default());
        let flag = Arc::new(Flag::default());
        let waker = Waker::from(Arc::clone(&flag));

        let output = drive(&queue, &db, async {
            let mut query = pin!(read(&queue, 1));
            poll_fn(|_| query.as_mut().poll(&mut Context::from_waker(&waker))).await
        });

        assert_eq!(output, Ok(1));
        assert!(flag.0.load(Ordering::Relaxed));
    }

    #[test]
    fn failed_batch_fails_each_of_its_queries() {
        let (queue, db) = (Queue::new(), Db::default());

        let (a, b, c) = drive(&queue, &db, async {
            let (a, b) = join(read(&queue, 1), read(&queue, FAILING)).await;
            (a, b, read(&queue, 2).await)
        });

        assert!(a.unwrap_err().contains("the batch failed"));
        assert!(b.unwrap_err().contains("the batch failed"));
        assert_eq!(c, Ok(2));
        assert_eq!(*db.batches.borrow(), [vec![1, FAILING], vec![2]]);
    }

    #[test]
    fn groups_are_sent_as_a_unit() {
        let (queue, db) = (Queue::new(), Db::default());

        let (a, (b, c)) = drive(
            &queue,
            &db,
            join(
                read(&queue, 1),
                join(group(&queue, [2, 3]), read(&queue, 4)),
            ),
        );

        assert_eq!((a, b, c), (Ok(1), Ok(vec![2, 3]), Ok(4)));
        assert_eq!(*db.batches.borrow(), [vec![1], vec![2, 3], vec![4]]);
    }

    #[test]
    fn only_single_select_statements_are_selects() {
        assert!(is_select("SELECT 1"));
        assert!(is_select("\n    select name FROM users;\n"));
        assert!(!is_select("INSERT INTO users (name) VALUES ('a')"));
        assert!(!is_select("WITH a AS (SELECT 1) SELECT * FROM a"));
        assert!(!is_select("SELECT 1; DELETE FROM users"));
        assert!(!is_select("-- SELECT\nDELETE FROM users"));
    }

    #[test]
    fn queries_dropped_before_being_sent_are_not_sent() {
        let (queue, db) = (Queue::new(), Db::default());

        let output = drive(&queue, &db, async {
            let mut check = pin!(read(&queue, 1));
            let mut guarded = pin!(write(&queue, 2));

            poll_fn(|cx| {
                let check = check.as_mut().poll(cx);
                if check.is_pending() {
                    let _ = guarded.as_mut().poll(cx);
                }
                check
            })
            .await
        });

        assert_eq!(output, Ok(1));
        assert_eq!(*db.batches.borrow(), [vec![1]]);
    }

    #[test]
    fn writes_are_sent_alone_and_in_order() {
        let (queue, db) = (Queue::new(), Db::default());

        let ((a, b), (c, d)) = drive(
            &queue,
            &db,
            join(
                join(read(&queue, 1), write(&queue, 2)),
                join(read(&queue, 3), read(&queue, 4)),
            ),
        );

        assert_eq!((a, b, c, d), (Ok(1), Ok(2), Ok(3), Ok(4)));
        assert_eq!(*db.batches.borrow(), [vec![1], vec![2], vec![3, 4]]);
    }
}
