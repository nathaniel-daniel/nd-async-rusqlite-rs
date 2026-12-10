mod nd_async_rusqlite_impl;
mod r2d2_rusqlite_impl;
mod rusqlite_mutex_impl;
mod tokio_rusqlite_impl;

use anyhow::Context;
use async_trait::async_trait;

use nd_async_rusqlite::rusqlite;
use rand::RngExt;
use rand::SeedableRng;
use rand::prelude::IndexedRandom;
use rand::rngs::StdRng;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::Mutex;
use std::time::Duration;
use std::time::Instant;
use tokio::task::JoinSet;

const NAMES_TXT: &str = include_str!("./names.txt");
static NAMES: LazyLock<Vec<&str>> = LazyLock::new(|| {
    NAMES_TXT
        .lines()
        .filter(|value| !value.is_empty())
        .collect()
});

const OPERATIONS: usize = 100_000;
const DATABASE_PATH: &str = "database.db";

const SET_WAL_MODE_SQL: &str = "PRAGMA journal_mode=WAL;";
const SETUP_SYNCHRONOUS_SQL: &str = "PRAGMA synchronous = NORMAL;";
const SETUP_TABLE_SQL: &str =
    "CREATE TABLE users (name TEXT NOT NULL, value INTEGER NOT NULL) STRICT;";
const SETUP_INDEX_SQL: &str = "CREATE INDEX users_name_idx ON users(name);";
const SETUP_SQL: &[&str] = &[SETUP_SYNCHRONOUS_SQL, SETUP_TABLE_SQL, SETUP_INDEX_SQL];
const INSERT_USER_SQL: &str = "INSERT INTO users (name, value) VALUES (:name, :value);";
const GET_USERS_SQL: &str = "SELECT name, value FROM users WHERE name LIKE '%' || :name || '%';";

fn try_remove_file(path: impl AsRef<Path>) -> std::io::Result<bool> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

struct User {
    name: String,
    value: u32,
}

#[async_trait]
trait DatabaseImpl: Clone + Send + Sized + 'static {
    /// Create a new DatabaseImpl
    async fn new() -> anyhow::Result<Self>;

    /// Setup.
    async fn setup(&self) -> anyhow::Result<()>;

    /// Run a write query.
    async fn write(&self, user: User) -> anyhow::Result<()>;

    /// Run a read query.
    async fn read(&self, name: String) -> anyhow::Result<Vec<User>>;

    // Shutdown.
    async fn shutdown(self) -> anyhow::Result<()>;
}

enum Operation {
    Write(User),
    Read(String),
}

fn generate_operations(
    rng: &mut StdRng,
    operations_split: f32,
    count: usize,
) -> anyhow::Result<Vec<Operation>> {
    let mut operations = Vec::with_capacity(count);

    for _ in 0..count {
        let target_name = NAMES.choose(rng).context("Missing name")?.to_string();
        let is_write = rng.random_range(0.0..1.0) > operations_split;
        if is_write {
            operations.push(Operation::Write(User {
                name: target_name,
                value: rng.random_range(..u32::MAX),
            }));
        } else {
            operations.push(Operation::Read(target_name));
        }
    }

    Ok(operations)
}

fn spawn_operation<D>(
    database_impl: &D,
    operation: Operation,
    set: &mut JoinSet<anyhow::Result<()>>,
) where
    D: DatabaseImpl,
{
    let database_impl = database_impl.clone();
    match operation {
        Operation::Write(user) => {
            set.spawn(async move {
                database_impl.write(user).await?;
                anyhow::Ok(())
            });
        }
        Operation::Read(name) => {
            set.spawn(async move {
                let users = database_impl.read(name.clone()).await?;
                let name_lower = name.to_lowercase();
                for user in users {
                    assert!(user.name.to_lowercase().contains(&name_lower));
                    assert!(user.value != u32::MAX);
                }
                anyhow::Ok(())
            });
        }
    }
}

async fn run_benchmark<D>(
    label: &str,
    operations_split: f32,
    rng_seed: u64,
) -> anyhow::Result<Duration>
where
    D: DatabaseImpl,
{
    let concurrency_limit = 32;

    println!("Testing \"{label}\"...");

    try_remove_file(DATABASE_PATH)?;
    try_remove_file(format!("{DATABASE_PATH}-shm"))?;
    try_remove_file(format!("{DATABASE_PATH}-wal"))?;

    let database_impl = D::new().await?;

    let mut rng = StdRng::seed_from_u64(rng_seed);

    database_impl.setup().await?;

    for _ in 0..100 {
        let target_name = NAMES.choose(&mut rng).context("Missing name")?.to_string();
        let user = User {
            name: target_name.clone(),
            value: rng.random_range(..u32::MAX),
        };
        database_impl.write(user).await?;
    }

    let operations = generate_operations(&mut rng, operations_split, OPERATIONS)?;
    let mut operations_iter = operations.into_iter();
    let mut set = JoinSet::new();
    let start = Instant::now();
    let mut operation = 0;

    for _ in 0..concurrency_limit {
        let next_operation = operations_iter.next().context("Missing operation")?;
        spawn_operation(&database_impl, next_operation, &mut set);
        operation += 1;
    }

    while let Some(result) = set.join_next().await {
        result??;

        if operation < OPERATIONS {
            let next_operation = operations_iter.next().context("Missing operation")?;
            spawn_operation(&database_impl, next_operation, &mut set);
            operation += 1;
        }
    }

    database_impl.shutdown().await?;

    let end = Instant::now();

    Ok(end - start)
}

async fn async_main() -> anyhow::Result<()> {
    let rng_seed = 12345;
    let operations_split = 0.8;

    let async_connection_time = run_benchmark::<nd_async_rusqlite::AsyncConnection>(
        "nd_async_rusqlite::AsyncConnection",
        operations_split,
        rng_seed,
    )
    .await?;
    let wal_pool_time = run_benchmark::<nd_async_rusqlite::WalPool>(
        "nd_async_rusqlite::WalPool",
        operations_split,
        rng_seed,
    )
    .await?;
    let rusqlite_mutex_time = run_benchmark::<Arc<Mutex<rusqlite::Connection>>>(
        "Arc<Mutex<rusqlite::Connection>>",
        operations_split,
        rng_seed,
    )
    .await?;
    let tokio_rusqlite_time = run_benchmark::<tokio_rusqlite::Connection>(
        "tokio_rusqlite::Connection",
        operations_split,
        rng_seed,
    )
    .await?;
    let r2d2_time = run_benchmark::<r2d2::Pool<r2d2_sqlite::SqliteConnectionManager>>(
        "r2d2::Pool<r2d2_sqlite::SqliteConnectionManager>",
        operations_split,
        rng_seed,
    )
    .await?;

    let results = [
        ("nd_async_rusqlite::AsyncConnection", async_connection_time),
        ("nd_async_rusqlite::WalPool", wal_pool_time),
        ("Arc<Mutex<rusqlite::Connection>>", rusqlite_mutex_time),
        ("tokio_rusqlite::Connection", tokio_rusqlite_time),
        (
            "r2d2::Pool<r2d2_sqlite::SqliteConnectionManager>",
            r2d2_time,
        ),
    ];

    for (label, time) in results.iter() {
        println!("{label}: {time:?}");
    }

    let mut writer = csv::Writer::from_writer(File::create("results.csv")?);
    writer.write_record(["label", "time"])?;
    for (label, time) in results.iter() {
        let time = time.as_millis().to_string();
        writer.write_record([label, time.as_str()])?;
    }
    writer.flush()?;

    Ok(())
}

fn main() -> anyhow::Result<()> {
    LazyLock::force(&NAMES);

    let tokio_rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    tokio_rt.block_on(async_main())?;

    Ok(())
}
