//! SQLite calls the WAL hook only after a successful commit, after releasing
//! the write lock. A nonzero result is returned to the issuer of COMMIT.
//! This differs from a commit hook, whose nonzero result rolls back.
use super::lost_reply;
use jobloom::{SqliteBackend, SqliteConfig};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions};
use std::ffi::{c_char, c_int, c_void};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

static ARMED: AtomicBool = AtomicBool::new(false);
static COMMITS: AtomicUsize = AtomicUsize::new(0);
static ATTEMPTS: AtomicUsize = AtomicUsize::new(0);

type WalHook = extern "C" fn(*mut c_void, *mut c_void, *const c_char, c_int) -> c_int;
unsafe extern "C" {
    fn sqlite3_wal_hook(db: *mut c_void, callback: WalHook, context: *mut c_void) -> *mut c_void;
}

extern "C" fn after_commit(_: *mut c_void, _: *mut c_void, _: *const c_char, _: c_int) -> c_int {
    COMMITS.fetch_add(1, Ordering::SeqCst);
    if ARMED.swap(false, Ordering::SeqCst) {
        10
    } else {
        0
    } // SQLITE_IOERR
}

pub async fn check(case: lost_reply::Case) {
    // The two isolated WAL hook tests share process-local counters.
    static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let _guard = SERIAL.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wal.db");
    let peer = SqliteBackend::connect(SqliteConfig {
        dsn: path.to_str().unwrap().into(),
        auto_migrate: true,
        ..Default::default()
    })
    .await
    .unwrap();
    let options = SqliteConnectOptions::new()
        .filename(path)
        .journal_mode(SqliteJournalMode::Wal)
        .foreign_keys(true);
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .after_connect(|conn, _| {
            Box::pin(async move {
                let mut handle = conn.lock_handle().await?;
                // SAFETY: SQLx's worker is locked, and this isolated connection
                // uses the linked SQLite library. The hook and atomics are static,
                // never access the raw handle, and cannot unwind across the ABI.
                unsafe {
                    sqlite3_wal_hook(
                        handle.as_raw_handle().as_ptr().cast(),
                        after_commit,
                        std::ptr::null_mut(),
                    );
                }
                Ok(())
            })
        })
        .before_acquire(|_, _| {
            Box::pin(async {
                ATTEMPTS.fetch_add(1, Ordering::SeqCst);
                Ok(true)
            })
        })
        .connect_with(options)
        .await
        .unwrap();
    let writer = SqliteBackend::from_pool(pool, Default::default(), false)
        .await
        .unwrap();
    let peer = std::sync::Arc::new(peer);
    lost_reply::check(
        case,
        &writer,
        peer.clone(),
        || ARMED.store(true, Ordering::SeqCst),
        || {
            (
                ATTEMPTS.load(Ordering::SeqCst),
                COMMITS.load(Ordering::SeqCst),
            )
        },
        async || {},
    )
    .await;
    if matches!(case, lost_reply::Case::Step) {
        return;
    }
    sqlx::raw_sql(
        "CREATE TRIGGER block_receipt BEFORE INSERT ON jobloom_schedule_runs
        WHEN NEW.schedule_id='broken' BEGIN SELECT RAISE(ABORT,'blocked'); END;
        CREATE TRIGGER block_finish BEFORE INSERT ON jobloom_jobs
        WHEN NEW.job_type='reject' BEGIN SELECT RAISE(ABORT,'blocked'); END;",
    )
    .execute(peer.pool())
    .await
    .unwrap();
    super::rollback::rollback(peer.as_ref()).await;
}
