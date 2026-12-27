use std::sync::Arc;
use turso_core::storage::sqlite3_ondisk::{WAL_MAGIC_BE, WAL_MAGIC_LE};
use turso_core::{ConnectOpts, Database, LimboError, PlatformIO, SessionRole};
use turso_sqlite::SqliteDialect;

const WAL_FORMAT_VERSION: u32 = 3007000;

fn checksum(data: &[u8], (mut a, mut b): (u32, u32), big_endian: bool) -> (u32, u32) {
    let word = |bytes: &[u8]| {
        let bytes = bytes.try_into().unwrap();
        if big_endian {
            u32::from_be_bytes(bytes)
        } else {
            u32::from_le_bytes(bytes)
        }
    };
    for pair in data.chunks_exact(8) {
        a = a.wrapping_add(word(&pair[..4])).wrapping_add(b);
        b = b.wrapping_add(word(&pair[4..])).wrapping_add(a);
    }
    (a, b)
}

fn put_u32_pair(wal: &mut [u8], at: usize, (a, b): (u32, u32)) {
    wal[at..at + 4].copy_from_slice(&a.to_be_bytes());
    wal[at + 4..at + 8].copy_from_slice(&b.to_be_bytes());
}

/// Rewrites the WAL header's magic number and format version and recomputes all
/// header and frame checksums using the endianness selected by `magic & 1`.
fn rewrite_wal_header(wal: &mut [u8], magic: u32, version: u32, corrupt_header_checksum: bool) {
    let big_endian = (magic & 1) != 0;
    let page_size = u32::from_be_bytes(wal[8..12].try_into().unwrap()) as usize;
    put_u32_pair(wal, 0, (magic, version));
    let mut sum = checksum(&wal[..24], (0, 0), big_endian);
    if corrupt_header_checksum {
        put_u32_pair(wal, 24, (sum.0 ^ 1, sum.1));
    } else {
        put_u32_pair(wal, 24, sum);
    }
    let mut at = 32;
    while at + 24 + page_size <= wal.len() {
        sum = checksum(&wal[at..at + 8], sum, big_endian);
        sum = checksum(&wal[at + 24..at + 24 + page_size], sum, big_endian);
        put_u32_pair(wal, at + 16, sum);
        at += 24 + page_size;
    }
}

fn open_and_count_sqlite(path: &std::path::Path) -> Result<i64, rusqlite::Error> {
    let conn = rusqlite::Connection::open(path)?;
    conn.query_row("SELECT count(*) FROM t", [], |row| row.get(0))
}

fn open_and_count_turso(path: &std::path::Path) -> Result<i64, LimboError> {
    let io = Arc::new(PlatformIO::new()?);
    let db = Database::open_file(io, path.to_str().unwrap(), Arc::new(SqliteDialect))?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    let mut stmt = conn.prepare("SELECT count(*) FROM t")?;
    let rows = stmt.run_collect_rows()?;
    Ok(rows[0][0].as_int().unwrap())
}

fn setup_wal_fixture(
    checkpoint_first_row: bool,
    magic: u32,
    version: u32,
    corrupt_header_checksum: bool,
) -> (tempfile::TempDir, std::path::PathBuf, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source.db");
    {
        let conn = rusqlite::Connection::open(&source).unwrap();
        if checkpoint_first_row {
            conn.execute_batch(
                "PRAGMA journal_mode = WAL;
                 CREATE TABLE t(x);
                 INSERT INTO t VALUES (1);
                 PRAGMA wal_checkpoint(TRUNCATE);
                 INSERT INTO t VALUES (2);",
            )
            .unwrap();
        } else {
            conn.execute_batch(
                "PRAGMA journal_mode = WAL;
                 CREATE TABLE t(x);
                 INSERT INTO t VALUES (1), (2);",
            )
            .unwrap();
        }
        // Keep the connection open while copying so SQLite does not checkpoint
        // the WAL on close.
        let database = std::fs::read(&source).unwrap();
        let mut wal = std::fs::read(dir.path().join("source.db-wal")).unwrap();
        rewrite_wal_header(&mut wal, magic, version, corrupt_header_checksum);

        for name in ["sqlite.db", "turso.db"] {
            std::fs::write(dir.path().join(name), &database).unwrap();
            std::fs::write(dir.path().join(format!("{name}-wal")), &wal).unwrap();
        }
    }
    let sqlite_path = dir.path().join("sqlite.db");
    let turso_path = dir.path().join("turso.db");
    (dir, sqlite_path, turso_path)
}

#[test]
fn valid_wal_header_le_and_be_are_read() {
    for magic in [WAL_MAGIC_LE, WAL_MAGIC_BE] {
        let (_dir, sqlite_path, turso_path) =
            setup_wal_fixture(false, magic, WAL_FORMAT_VERSION, false);
        assert_eq!(open_and_count_sqlite(&sqlite_path).unwrap(), 2);
        assert_eq!(open_and_count_turso(&turso_path).unwrap(), 2);
    }
}

#[test]
fn wal_with_unknown_version_is_refused() {
    for magic in [WAL_MAGIC_LE, WAL_MAGIC_BE] {
        for version in [WAL_FORMAT_VERSION + 1, WAL_FORMAT_VERSION - 1, 0] {
            let (_dir, sqlite_path, turso_path) = setup_wal_fixture(false, magic, version, false);

            let sqlite_err = open_and_count_sqlite(&sqlite_path).unwrap_err();
            assert_eq!(
                sqlite_err.sqlite_error_code(),
                Some(rusqlite::ErrorCode::CannotOpen),
                "expected SQLite SQLITE_CANTOPEN for magic={magic:#x} version={version}, got {sqlite_err:?}"
            );

            let turso_err = open_and_count_turso(&turso_path).unwrap_err();
            assert_eq!(
                turso_err.sqlite_result_code(),
                14,
                "expected Turso SQLITE_CANTOPEN (14) for magic={magic:#x} version={version}, got {turso_err:?}"
            );
        }
    }
}

#[test]
fn wal_with_unknown_version_is_refused_even_when_main_db_has_data() {
    let (_dir, sqlite_path, turso_path) =
        setup_wal_fixture(true, WAL_MAGIC_LE, WAL_FORMAT_VERSION + 1, false);

    let sqlite_err = open_and_count_sqlite(&sqlite_path).unwrap_err();
    assert_eq!(
        sqlite_err.sqlite_error_code(),
        Some(rusqlite::ErrorCode::CannotOpen)
    );

    let turso_err = open_and_count_turso(&turso_path).unwrap_err();
    assert_eq!(turso_err.sqlite_result_code(), 14);
}

#[test]
fn wal_with_unknown_magic_number_is_ignored() {
    for magic in [0x1234_5678, 0x1234_5679] {
        // Table only exists in the WAL: ignoring the WAL yields "no such table".
        let (_dir, sqlite_path, turso_path) =
            setup_wal_fixture(false, magic, WAL_FORMAT_VERSION, false);
        assert!(open_and_count_sqlite(&sqlite_path).is_err());
        let turso_err = open_and_count_turso(&turso_path).unwrap_err();
        assert!(
            matches!(turso_err, LimboError::UndefinedTable(_)),
            "expected UndefinedTable when WAL is ignored for magic={magic:#x}, got {turso_err:?}"
        );

        // Table exists in the main database with 1 row, WAL has a 2nd row:
        // ignoring the WAL sees only the 1 checkpointed row.
        let (_dir, sqlite_path, turso_path) =
            setup_wal_fixture(true, magic, WAL_FORMAT_VERSION, false);
        assert_eq!(open_and_count_sqlite(&sqlite_path).unwrap(), 1);
        assert_eq!(open_and_count_turso(&turso_path).unwrap(), 1);
    }
}

#[test]
fn wal_with_unknown_version_and_invalid_magic_or_checksum_is_ignored() {
    // Unknown version + invalid magic -> ignored (not SQLITE_CANTOPEN).
    let (_dir, sqlite_path, turso_path) =
        setup_wal_fixture(true, 0x1234_5678, WAL_FORMAT_VERSION + 1, false);
    assert_eq!(open_and_count_sqlite(&sqlite_path).unwrap(), 1);
    assert_eq!(open_and_count_turso(&turso_path).unwrap(), 1);

    // Unknown version + valid magic + bad header checksum -> ignored (not SQLITE_CANTOPEN).
    let (_dir, sqlite_path, turso_path) =
        setup_wal_fixture(true, WAL_MAGIC_LE, WAL_FORMAT_VERSION + 1, true);
    assert_eq!(open_and_count_sqlite(&sqlite_path).unwrap(), 1);
    assert_eq!(open_and_count_turso(&turso_path).unwrap(), 1);
}
