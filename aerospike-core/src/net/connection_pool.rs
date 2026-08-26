// Copyright 2015-2018 Aerospike, Inc.
//
// Portions may be licensed to Aerospike, Inc. under one or more contributor
// license agreements.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not
// use this file except in compliance with the License. You may obtain a copy of
// the License at http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations under
// the License.

use std::ops::{Deref, DerefMut, Drop};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

use crate::errors::{Error, Result};
use crate::net::{Connection, ConnectionState, Host};
use crate::policy::ClientPolicy;
use async_channel::{Receiver, Sender};

#[derive(Debug)]
struct SharedQueue {
    connections: Sender<Connection>,
    receiver: Receiver<Connection>,
    // Total number of connections associated with the queue.
    // These connections may be in flight and not in the queue.
    reserved: AtomicUsize,
    capacity: usize,
    host: Host,
    policy: ClientPolicy,
    hashed_pass: Option<String>,
}

#[derive(Debug)]
pub struct Queue(Arc<SharedQueue>);

impl Queue {
    /// Creates a connection pool with a fixed capacity.
    pub fn with_capacity(capacity: usize, host: Host, policy: ClientPolicy) -> Self {
        let hashed_pass = policy.hashed_pass();
        // `async_channel::bounded` requires a non-zero capacity. Queues with no
        // assigned slots remain disabled because `reserve_capacity` always fails.
        let (connections, receiver) = async_channel::bounded(capacity.max(1));
        let shared = SharedQueue {
            connections,
            receiver,
            reserved: AtomicUsize::new(0),
            capacity,
            host,
            policy,
            hashed_pass,
        };
        Queue(Arc::new(shared))
    }

    /// Checks if the queue has capacity for another connection.
    /// If so, it will increase the reserved value by one and return true.
    /// Otherwise, return false.
    pub fn reserve_capacity(&self) -> bool {
        // Compare-and-swap rather than add-then-undo: a transient overshoot would
        // make a concurrent caller see a full queue that is not actually full.
        self.0
            .reserved
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |reserved| {
                (reserved < self.0.capacity).then_some(reserved + 1)
            })
            .is_ok()
    }

    /// Returns the number of slots reserved by this queue.
    #[cfg(test)]
    fn reserved(&self) -> usize {
        self.0.reserved.load(Ordering::Relaxed)
    }

    /// Decreases the reserved value by one, opening up capacity for more connections.
    pub fn reduce_capacity(&self) {
        let _ = self
            .0
            .reserved
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |reserved| {
                reserved.checked_sub(1)
            });
    }

    /// Creates a new connection based on the queue's `ClientPolicy`.
    /// It does not check for the capacity of the queue.
    pub async fn make_conn(&self) -> Result<Connection> {
        let conn = aerospike_rt::timeout(
            self.0.policy.timeout(),
            Connection::new(&self.0.host, &self.0.policy, self.0.hashed_pass.as_ref()),
        )
        .await;

        if let Ok(Ok(conn)) = conn {
            return Ok(conn);
        }

        Err(Error::Connection(
            "Could not open network connection".to_string(),
        ))
    }

    /// Takes a connection out of the queue.
    pub fn get(&self) -> Result<PooledConnection> {
        let connection;
        loop {
            let Ok(conn) = self.0.receiver.try_recv() else {
                return Err(Error::NoMoreConnections);
            };
            if conn.is_idle() {
                // Let the expired connection drop and return its slot.
                drop(conn);
                self.reduce_capacity();
                continue;
            }

            // A server restart leaves the pool full of dead sockets
            // that get handed out and fail on the first read.
            if !conn.is_alive() {
                drop(conn);
                self.reduce_capacity();
                continue;
            }
            connection = conn;
            break;
        }
        Ok(PooledConnection {
            queue: self.clone(),
            conn: Some(connection),
        })
    }

    /// Puts the connection back into the queue.
    /// Putting back a connection in the queue does not reserve capacity.
    /// You should reserve capacity before putting back the connection in the queue.
    pub fn put_back(&self, conn: Connection) {
        if conn.state == ConnectionState::Ready && self.0.connections.try_send(conn).is_ok() {
            return;
        }

        // The connection was not returned to the queue, so it must not keep
        // consuming a slot. This also handles a full queue defensively.
        self.reduce_capacity();
    }

    /// Removes all the connections from the queue.
    pub fn clear(&self) {
        while let Ok(mut conn) = self.0.receiver.try_recv() {
            conn.close();
            self.reduce_capacity();
        }
    }

    /// Returns the current number of connection in the queue.
    pub fn num_conns(&self) -> usize {
        self.0.receiver.len()
    }
}

impl Clone for Queue {
    fn clone(&self) -> Self {
        Queue(self.0.clone())
    }
}

#[derive(Debug)]
pub struct ConnectionPool {
    num_queues: u8,
    queues: Vec<Queue>,
}

impl ConnectionPool {
    pub fn new(host: Host, policy: ClientPolicy) -> Self {
        let num_conns = policy.max_conns_per_node;
        let num_queues = policy.conn_pools_per_node;
        let queues = ConnectionPool::initialize_queues(num_conns, num_queues, host, policy);
        ConnectionPool { num_queues, queues }
    }

    fn initialize_queues(
        num_conns: usize,
        num_queues: u8,
        host: Host,
        policy: ClientPolicy,
    ) -> Vec<Queue> {
        let num_queues = usize::from(num_queues);
        let max = num_conns / num_queues;
        let mut rem = num_conns % num_queues;
        let mut queues = Vec::with_capacity(num_queues);
        for _ in 0..num_queues {
            let mut capacity = max;
            if rem > 0 {
                capacity += 1;
                rem -= 1;
            }
            queues.push(Queue::with_capacity(capacity, host.clone(), policy.clone()));
        }
        queues
    }

    /// Get a connection from one of the internal pools.
    pub fn get(&self, hint: u8) -> Result<PooledConnection> {
        if self.num_queues == 1 {
            self.queues[0].get()
        } else {
            let mut attempts = self.num_queues;
            let mut i = usize::from(hint % self.num_queues);
            loop {
                let connection = self.queues[i].get();
                i += 1;
                if i >= self.queues.len() {
                    i = 0;
                }
                if matches!(connection, Err(Error::NoMoreConnections)) {
                    attempts -= 1;
                    if attempts > 0 {
                        continue;
                    }
                }
                return connection;
            }
        }
    }

    /// If there is a pool with capacity to hold more connections, create a connection
    /// for that queue and return it to the user.
    pub async fn make_conn(&self, hint: usize) -> Result<PooledConnection> {
        let num_queues = usize::from(self.num_queues);
        let mut attempts = self.num_queues;
        let mut i = hint % num_queues;
        loop {
            let queue = &self.queues[i % num_queues];
            i += 1;
            if i >= self.queues.len() {
                i = 0;
            }
            if queue.reserve_capacity() {
                return Self::finish_open(queue.clone(), queue.make_conn().await);
            }
            attempts -= 1;
            if attempts == 0 {
                break;
            }
        }

        Err(Error::ClientError(
            "Could not make a connection for the connection pool".into(),
        ))
    }

    /// Closes the connection pool and clears all the internal queues from connection,
    /// closing then in the process.
    pub fn close(&mut self) {
        for queue in self.queues.drain(..) {
            queue.clear();
        }
    }

    /// Returns sum total of connections inside all the internal queues.
    pub fn num_conns(&self) -> usize {
        let mut sum = 0;
        for q in &self.queues {
            sum += q.num_conns();
        }
        sum
    }

    fn finish_open(queue: Queue, result: Result<Connection>) -> Result<PooledConnection> {
        match result {
            Ok(conn) => Ok(PooledConnection {
                queue,
                conn: Some(conn),
            }),
            Err(err) => {
                queue.reduce_capacity();
                Err(err)
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn reserved_per_queue(&self) -> Vec<usize> {
        self.queues.iter().map(Queue::reserved).collect()
    }

    /// If a connection was dropped in a state that was not [`ConnectionState::Ready`],
    /// this method will try to recover the connection by parsing the rest of the data
    /// and returning the connection to a valid state.
    async fn recover_connection(queue: Queue, mut conn: Connection) {
        let mut r = crate::net::connection::ConnectionRecovery::new(&mut conn);
        r.recover().await;
        if conn.state == ConnectionState::Ready {
            queue.put_back(conn);
            return;
        }

        queue.reduce_capacity();
    }
}

#[derive(Debug)]
pub struct PooledConnection {
    pub queue: Queue,
    pub conn: Option<Connection>,
}

impl PooledConnection {
    pub fn invalidate(&mut self) {
        if let Some(conn) = self.conn.as_mut() {
            conn.close();
        }
    }
}

impl Drop for PooledConnection {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            match conn.state {
                ConnectionState::Closed => self.queue.reduce_capacity(),
                ConnectionState::Ready => self.queue.put_back(conn),
                _ if conn.should_attempt_recovery() => {
                    // need to spawn a new green thread to avoid blocking the current one
                    aerospike_rt::spawn(ConnectionPool::recover_connection(
                        Queue(self.queue.0.clone()),
                        conn,
                    ));
                }
                _ => self.queue.reduce_capacity(),
            }
        }
    }
}

impl Deref for PooledConnection {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        self.conn.as_ref().unwrap()
    }
}

impl DerefMut for PooledConnection {
    fn deref_mut(&mut self) -> &mut Connection {
        self.conn.as_mut().unwrap()
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use futures::future::join_all;

    use crate::errors::Error;
    use crate::net::{Connection, ConnectionState};

    use super::{ClientPolicy, ConnectionPool, Host, Queue};

    macro_rules! put_back_with_reserve {
        ($queue:ident, $conn:ident) => {{
            if $queue.reserve_capacity() {
                $queue.put_back($conn);
            }
        }};
    }

    macro_rules! get_and_invalidate {
        ($queue:ident) => {{
            match $queue.get() {
                Ok(mut c) => {
                    c.invalidate();
                    Ok(c)
                }
                Err(e) => Err(e),
            }
        }};
    }

    macro_rules! pool_get_and_invalidate {
        ($pool:ident, $hint:tt) => {{
            match $pool.get($hint) {
                Ok(mut c) => {
                    c.invalidate();
                    Ok(c)
                }
                Err(e) => Err(e),
            }
        }};
    }

    macro_rules! get_or_make {
        ($pool:ident, $hint:tt) => {{
            match $pool.get($hint) {
                Ok(c) => Ok(c),
                Err(_) => $pool.make_conn($hint).await,
            }
        }};
    }

    #[aerospike_macro::test]
    async fn queue() {
        let host = Host::new("some-url", 30000);
        let policy = ClientPolicy::default();

        let q = Queue::with_capacity(3, host.clone(), policy.clone());
        assert_eq!(q.num_conns(), 0);
        assert_eq!(q.reserved(), 0);
        assert_eq!(q.get().is_err(), true);

        let c = Connection::new(&host, &policy, None)
            .await
            .expect("creating dummy connection failed");
        put_back_with_reserve!(q, c);
        assert_eq!(q.reserved(), 1);
        assert_eq!(q.num_conns(), 1);

        let c = Connection::new(&host, &policy, None)
            .await
            .expect("creating dummy connection failed");
        put_back_with_reserve!(q, c);
        assert_eq!(q.reserved(), 2);
        assert_eq!(q.num_conns(), 2);

        let c = Connection::new(&host, &policy, None)
            .await
            .expect("creating dummy connection failed");
        put_back_with_reserve!(q, c);
        assert_eq!(q.reserved(), 3);
        assert_eq!(q.num_conns(), 3);

        let c = Connection::new(&host, &policy, None)
            .await
            .expect("creating dummy connection failed");
        put_back_with_reserve!(q, c);
        assert_eq!(q.num_conns(), 3);
        assert_eq!(q.reserved(), 3);
        assert_eq!(q.reserve_capacity(), false);

        // drain the queue =====================================

        // remove and drop; the connection goes back into
        // the queue automatically, because it is in ready state.
        assert_eq!(q.get().is_err(), false);
        assert_eq!(q.reserved(), 3);
        assert_eq!(q.num_conns(), 3);

        assert_eq!(get_and_invalidate!(q).is_err(), false);
        assert_eq!(q.reserved(), 2);
        assert_eq!(q.num_conns(), 2);

        assert_eq!(get_and_invalidate!(q).is_err(), false);
        assert_eq!(q.num_conns(), 1);
        assert_eq!(q.reserved(), 1);

        assert_eq!(get_and_invalidate!(q).is_err(), false);
        assert_eq!(q.num_conns(), 0);
        assert_eq!(q.reserved(), 0);

        assert_eq!(get_and_invalidate!(q).is_err(), true);
        assert_eq!(q.num_conns(), 0);
        assert_eq!(q.reserved(), 0);
    }

    #[aerospike_macro::test]
    async fn single_queue_connection_pool() {
        let host = Host::new("some-url", 30000);
        let policy = ClientPolicy::default();

        let p = ConnectionPool::new(host.clone(), policy.clone());
        assert_eq!(p.num_conns(), 0);
        assert_eq!(p.get(0).is_err(), true);

        assert_eq!(get_or_make!(p, 0).is_err(), false);
        assert_eq!(p.num_conns(), 1);

        // connection was returned to the pool after the above.
        // so the number of connections in the pool is still 1.
        assert_eq!(get_or_make!(p, 0).is_err(), false);
        assert_eq!(p.num_conns(), 1);

        assert_eq!(p.make_conn(0).await.is_err(), false);
        assert_eq!(p.num_conns(), 2);

        assert_eq!(p.get(0).is_err(), false);
        assert_eq!(p.num_conns(), 2);

        assert_eq!(pool_get_and_invalidate!(p, 0).is_err(), false);
        assert_eq!(p.num_conns(), 1);
        assert_eq!(p.queues[0].reserved(), 1);

        assert_eq!(pool_get_and_invalidate!(p, 0).is_err(), false);
        assert_eq!(p.num_conns(), 0);
        assert_eq!(p.queues[0].reserved(), 0);
    }

    #[aerospike_macro::test]
    async fn multi_queue_connection_pool() {
        let host = Host::new("some-url", 30000);
        let policy = ClientPolicy {
            conn_pools_per_node: 2,
            max_conns_per_node: 3,
            ..ClientPolicy::default()
        };

        let p = ConnectionPool::new(host.clone(), policy.clone());
        assert_eq!(p.num_conns(), 0);
        assert_eq!(p.get(0).is_err(), true);

        assert_eq!(get_or_make!(p, 0).is_err(), false);
        assert_eq!(p.num_conns(), 1);
        assert_eq!(p.queues[0].reserved(), 1);
        assert_eq!(p.queues[0].num_conns(), 1);
        assert_eq!(p.queues[1].reserved(), 0);
        assert_eq!(p.queues[1].num_conns(), 0);

        // connection was returned to the pool after the above.
        // so the number of connections in the pool is still 1.
        assert_eq!(get_or_make!(p, 1).is_err(), false);
        assert_eq!(p.num_conns(), 1);
        assert_eq!(p.queues[0].reserved(), 1);
        assert_eq!(p.queues[0].num_conns(), 1);
        assert_eq!(p.queues[1].reserved(), 0);
        assert_eq!(p.queues[1].num_conns(), 0);

        assert_eq!(p.make_conn(1).await.is_err(), false);
        assert_eq!(p.num_conns(), 2);
        assert_eq!(p.queues[0].reserved(), 1);
        assert_eq!(p.queues[0].num_conns(), 1);
        assert_eq!(p.queues[1].reserved(), 1);
        assert_eq!(p.queues[1].num_conns(), 1);

        assert_eq!(p.get(0).is_err(), false);
        assert_eq!(p.num_conns(), 2);
        assert_eq!(p.queues[0].reserved(), 1);
        assert_eq!(p.queues[0].num_conns(), 1);
        assert_eq!(p.queues[1].reserved(), 1);
        assert_eq!(p.queues[1].num_conns(), 1);

        assert_eq!(pool_get_and_invalidate!(p, 0).is_err(), false);
        assert_eq!(p.num_conns(), 1);
        assert_eq!(p.queues[0].reserved(), 0);
        assert_eq!(p.queues[0].num_conns(), 0);
        assert_eq!(p.queues[1].reserved(), 1);
        assert_eq!(p.queues[1].num_conns(), 1);

        assert_eq!(pool_get_and_invalidate!(p, 0).is_err(), false);
        assert_eq!(p.num_conns(), 0);
        assert_eq!(p.queues[0].reserved(), 0);
        assert_eq!(p.queues[0].num_conns(), 0);
        assert_eq!(p.queues[1].reserved(), 0);
        assert_eq!(p.queues[1].num_conns(), 0);

        assert_eq!(pool_get_and_invalidate!(p, 0).is_err(), true);
        assert_eq!(p.num_conns(), 0);
        assert_eq!(p.queues[0].reserved(), 0);
        assert_eq!(p.queues[0].num_conns(), 0);
        assert_eq!(p.queues[1].reserved(), 0);
        assert_eq!(p.queues[1].num_conns(), 0);

        // test for capacity planning

        assert_eq!(p.make_conn(1).await.is_err(), false);
        assert_eq!(p.num_conns(), 1);
        assert_eq!(p.queues[0].reserved(), 0);
        assert_eq!(p.queues[0].num_conns(), 0);
        assert_eq!(p.queues[1].reserved(), 1);
        assert_eq!(p.queues[1].num_conns(), 1);

        assert_eq!(p.make_conn(1).await.is_err(), false);
        assert_eq!(p.num_conns(), 2);
        assert_eq!(p.queues[0].reserved(), 1);
        assert_eq!(p.queues[0].num_conns(), 1);
        assert_eq!(p.queues[1].reserved(), 1);
        assert_eq!(p.queues[1].num_conns(), 1);

        assert_eq!(p.make_conn(1).await.is_err(), false);
        assert_eq!(p.num_conns(), 3);
        assert_eq!(p.queues[0].reserved(), 2);
        assert_eq!(p.queues[0].num_conns(), 2);
        assert_eq!(p.queues[1].reserved(), 1);
        assert_eq!(p.queues[1].num_conns(), 1);

        // can't make more, all queues are full
        assert_eq!(p.make_conn(1).await.is_err(), true);
        assert_eq!(p.num_conns(), 3);
        assert_eq!(p.queues[0].reserved(), 2);
        assert_eq!(p.queues[0].num_conns(), 2);
        assert_eq!(p.queues[1].reserved(), 1);
        assert_eq!(p.queues[1].num_conns(), 1);

        // can't make more, all queues are full
        let mut c = p.get(0).unwrap();
        // we are at capacity, no more connections can be created
        assert_eq!(p.make_conn(1).await.is_err(), true);
        // but there is one connection in flight
        assert_eq!(p.num_conns(), 2);
        assert_eq!(p.queues[0].reserved(), 2);
        assert_eq!(p.queues[0].num_conns(), 1);
        assert_eq!(p.queues[1].reserved(), 1);
        assert_eq!(p.queues[1].num_conns(), 1);
        c.reset_state();
        // c should go back to the pool
        drop(c);
        assert_eq!(p.num_conns(), 3);
        assert_eq!(p.queues[0].reserved(), 2);
        assert_eq!(p.queues[0].num_conns(), 2);
        assert_eq!(p.queues[1].reserved(), 1);
        assert_eq!(p.queues[1].num_conns(), 1);

        // SAME as above, but with a different hint
        // can't make more, all queues are full
        let mut c = p.get(1).unwrap();
        // we are at capacity, no more connections can be created
        assert_eq!(p.make_conn(1).await.is_err(), true);
        // but there is one connection in flight
        assert_eq!(p.num_conns(), 2);
        assert_eq!(p.queues[0].reserved(), 2);
        assert_eq!(p.queues[0].num_conns(), 2);
        assert_eq!(p.queues[1].reserved(), 1);
        assert_eq!(p.queues[1].num_conns(), 0);
        c.reset_state();
        // c should go back to the pool
        drop(c);
        assert_eq!(p.num_conns(), 3);
        assert_eq!(p.queues[0].reserved(), 2);
        assert_eq!(p.queues[0].num_conns(), 2);
        assert_eq!(p.queues[1].reserved(), 1);
        assert_eq!(p.queues[1].num_conns(), 1);
    }

    // Pool's Drop contract: retain Ready conns, close non-Ready ones;
    // asserted independently of the auth code path.

    /// Non-Ready conn at drop must be closed and its slot released.
    #[aerospike_macro::test]
    async fn writing_state_at_drop_evicts_from_pool() {
        let host = Host::new("some-url", 30000);
        let policy = ClientPolicy {
            max_conns_per_node: 8,
            ..ClientPolicy::default()
        };
        let p = ConnectionPool::new(host.clone(), policy.clone());

        {
            let mut pconn = p.make_conn(0).await.expect("make_conn failed");
            assert_eq!(p.queues[0].reserved(), 1);
            pconn.set_state(ConnectionState::Writing);
        }

        assert_eq!(
            p.queues[0].reserved(),
            0,
            "non-Ready drop must free the slot"
        );
        assert_eq!(p.num_conns(), 0, "non-Ready conn must not reach the queue");
    }

    /// Ready conn at drop must be put back into the pool.
    #[aerospike_macro::test]
    async fn ready_state_at_drop_returns_connection_to_pool() {
        let host = Host::new("some-url", 30000);
        let policy = ClientPolicy {
            max_conns_per_node: 8,
            ..ClientPolicy::default()
        };
        let p = ConnectionPool::new(host.clone(), policy.clone());

        {
            let pconn = p.make_conn(0).await.expect("make_conn failed");
            assert_eq!(p.queues[0].reserved(), 1);
            drop(pconn);
        }

        assert_eq!(p.queues[0].reserved(), 1, "Ready drop must keep the slot");
        assert_eq!(p.num_conns(), 1, "Ready conn must be in the queue");
    }

    /// fill_min_conns fixpoint: non-Ready path leaves reserved at 0 (churn);
    /// Ready path reaches `min` in one pass so next tend does nothing.
    #[aerospike_macro::test]
    async fn fill_min_conns_fixpoint_bug_vs_fixed() {
        let host = Host::new("some-url", 30000);
        let min = 32usize;
        let policy = ClientPolicy {
            min_conns_per_node: min,
            max_conns_per_node: 128,
            conn_pools_per_node: 4,
            ..ClientPolicy::default()
        };

        // Non-Ready path: nothing accumulates.
        let buggy = ConnectionPool::new(host.clone(), policy.clone());
        for i in 0..min {
            let mut pconn = buggy.make_conn(i).await.expect("make_conn failed");
            pconn.set_state(ConnectionState::Writing);
        }
        let buggy_total = buggy.queues.iter().map(|q| q.reserved()).sum::<usize>();
        assert_eq!(buggy_total, 0, "non-Ready loop never grows the pool");
        assert_eq!(buggy.num_conns(), 0);

        // Ready path: pool reaches min in one pass.
        let fixed = ConnectionPool::new(host.clone(), policy.clone());
        for i in 0..min {
            let pconn = fixed.make_conn(i).await.expect("make_conn failed");
            drop(pconn);
        }
        let fixed_total = fixed.queues.iter().map(|q| q.reserved()).sum::<usize>();
        assert_eq!(fixed_total, min, "Ready loop reaches min");
        assert_eq!(fixed.num_conns(), min);
    }

    #[aerospike_macro::test]
    async fn failed_open_releases_reserved_capacity() {
        let queue = Queue::with_capacity(1, Host::new("some-url", 30000), ClientPolicy::default());
        assert!(queue.reserve_capacity());
        assert_eq!(queue.reserved(), 1);

        let error = ConnectionPool::finish_open(
            queue.clone(),
            Err(Error::Connection(
                "simulated connection failure".to_string(),
            )),
        )
        .unwrap_err();

        assert!(matches!(error, Error::Connection(_)));
        assert_eq!(queue.reserved(), 0, "a failed open must return its slot");
        assert!(
            queue.reserve_capacity(),
            "the queue must accept a later open"
        );
    }

    /// End-to-end version of the above: drive real (test-mode) failed opens
    /// through `make_conn` and show the queue is still usable afterwards. On an
    /// unpatched client the third call returns `ClientError` because the two
    /// leaked slots have permanently filled the queue.
    #[aerospike_macro::test]
    async fn repeated_failed_opens_do_not_exhaust_the_pool() {
        let policy = ClientPolicy {
            max_conns_per_node: 2,
            conn_pools_per_node: 1,
            ..ClientPolicy::default()
        };
        let pool = ConnectionPool::new(
            Host::new(Connection::TEST_UNREACHABLE_HOST, 3000),
            policy,
        );

        for attempt in 0..10 {
            let error = pool.make_conn(0).await.unwrap_err();
            assert!(
                matches!(error, Error::Connection(_)),
                "attempt {} lost pool capacity: {}",
                attempt,
                error
            );
        }

        assert_eq!(pool.reserved_per_queue(), vec![0]);
    }

    #[aerospike_macro::test]
    async fn expired_connection_releases_reserved_capacity() {
        let host = Host::new("some-url", 30000);
        let policy = ClientPolicy {
            idle_timeout: 1,
            ..ClientPolicy::default()
        };
        let pool = ConnectionPool::new(host, policy);

        drop(
            pool.make_conn(0)
                .await
                .expect("make_conn uses a test connection"),
        );
        assert_eq!(pool.reserved_per_queue(), vec![1]);

        aerospike_rt::sleep(Duration::from_millis(10)).await;
        assert!(matches!(pool.get(0), Err(Error::NoMoreConnections)));
        assert_eq!(pool.reserved_per_queue(), vec![0]);
        assert!(
            pool.make_conn(0).await.is_ok(),
            "the expired slot must be reusable"
        );
    }

    #[aerospike_macro::test]
    async fn concurrent_get_and_return_keeps_all_slots() {
        let policy = ClientPolicy {
            max_conns_per_node: 64,
            ..ClientPolicy::default()
        };
        let pool = std::sync::Arc::new(ConnectionPool::new(Host::new("some-url", 30000), policy));

        for _ in 0..64 {
            drop(
                pool.make_conn(0)
                    .await
                    .expect("make_conn uses a test connection"),
            );
        }

        let workers = (0..32).map(|_| {
            let pool = pool.clone();
            async move {
                for _ in 0..32 {
                    let connection = pool.get(0).expect("a connection should be available");
                    aerospike_rt::sleep(Duration::from_micros(1)).await;
                    drop(connection);
                }
            }
        });
        join_all(workers).await;

        assert_eq!(pool.num_conns(), 64);
        assert_eq!(pool.reserved_per_queue(), vec![64]);
    }
}
