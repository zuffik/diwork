//! The state on disk, in SQLite: every run for good, the known runners and the
//! number of the last event.
//!
//! The environment of a run is kept only until it starts, and then nothing of it
//! may be left in the files. SQLite overwrites what is deleted (`secure_delete`),
//! and the write-ahead log, which still holds it, is emptied right after.

use std::collections::BTreeSet;
use std::fs::{OpenOptions, Permissions};
use std::io::ErrorKind;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, bail};
use rusqlite::types::ValueRef;
use rusqlite::{Connection, OptionalExtension, params};
use serde::de::DeserializeOwned;
use serde_json::Value;

use super::model::{Env, RunRecord, RunnerRecord};
use crate::config::{Kind, TaskSpec};
use crate::proto::{RunId, RunState, Submit};

const SCHEMA_VERSION: i64 = 1;
const PAGE: usize = 4096;
/// How long a write waits for another program that writes. Readers are no obstacle.
const BUSY: Duration = Duration::from_secs(1);

/// Runs with what is stored about them.
pub type Ended = Vec<(RunId, Option<RunRecord>)>;

pub struct Store {
    db: Connection,
    /// The write-ahead log still holds an environment that was deleted.
    scrub: bool,
}

/// What the coordinator goes on with after a restart.
pub struct Saved {
    pub seq: u64,
    pub next_order: u64,
    pub runs: Vec<(RunRecord, Option<Env>)>,
    pub runners: Vec<RunnerRecord>,
}

impl Store {
    pub fn open(path: &Path) -> anyhow::Result<Store> {
        // SQLite gives its other files the permissions of the first one.
        let created = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path);
        match created {
            Err(e) if e.kind() != ErrorKind::AlreadyExists => {
                return Err(e).with_context(|| format!("cannot create {}", path.display()));
            }
            _ => std::fs::set_permissions(path, Permissions::from_mode(0o600))?,
        }
        let db = Connection::open(path)?;
        db.busy_timeout(BUSY)?;
        db.pragma_update(None, "page_size", PAGE as i64)?;
        db.pragma_update_and_check(None, "journal_mode", "WAL", |_| Ok(()))?;
        // Survives a crash of the coordinator. A crash of the machine ends the
        // runs as well.
        db.pragma_update(None, "synchronous", "NORMAL")?;
        db.pragma_update_and_check(None, "secure_delete", "ON", |_| Ok(()))?;

        let version: i64 = db.pragma_query_value(None, "user_version", |r| r.get(0))?;
        if version > SCHEMA_VERSION {
            bail!("{} was written by a newer diwork", path.display());
        }
        db.execute_batch(
            "BEGIN;
             CREATE TABLE IF NOT EXISTS runs (
                 ord INTEGER PRIMARY KEY,
                 run TEXT NOT NULL UNIQUE,
                 ended_ms INTEGER,
                 record TEXT NOT NULL
             );
             CREATE INDEX IF NOT EXISTS runs_ended ON runs (ended_ms);
             CREATE TABLE IF NOT EXISTS env (ord INTEGER PRIMARY KEY, env BLOB NOT NULL);
             CREATE TABLE IF NOT EXISTS runners (name TEXT PRIMARY KEY, record TEXT NOT NULL);
             CREATE TABLE IF NOT EXISTS last_event (id INTEGER PRIMARY KEY CHECK (id = 1), seq INTEGER NOT NULL);
             PRAGMA user_version = 1;
             COMMIT;",
        )?;
        // The last coordinator may have ended between deleting and emptying.
        let mut store = Store { db, scrub: true };
        store.scrub()?;
        Ok(store)
    }

    /// Everything but the runs that ended before `ended_after`. A run that cannot
    /// be read, or cannot start without its unreadable environment, is lost.
    pub fn load(&mut self, ended_after: SystemTime, now: SystemTime) -> anyhow::Result<Saved> {
        let (saved, lost) = self.read(ended_after, now)?;
        let lost = saved.runs.iter().filter(|r| lost.contains(&r.0.order));
        let lost: Vec<_> = lost.map(|r| (&r.0, None)).collect();
        if !lost.is_empty() {
            self.save(saved.seq, &lost, &[], &[])?;
        }
        Ok(saved)
    }

    /// Also returns the `order` of the runs that turned out to be lost.
    fn read(
        &self,
        ended_after: SystemTime,
        now: SystemTime,
    ) -> anyhow::Result<(Saved, BTreeSet<u64>)> {
        let mut runs = Vec::new();
        let mut lost = BTreeSet::new();
        let mut query = self.db.prepare(
            "SELECT record, env, ord, run, ended_ms IS NULL FROM runs LEFT JOIN env USING (ord)
             WHERE ended_ms IS NULL OR ended_ms > ? ORDER BY ord",
        )?;
        let mut rows = query.query([millis(ended_after)])?;
        while let Some(row) = rows.next()? {
            let json = row.get_ref(0)?;
            let env = match row.get_ref(1)? {
                ValueRef::Null => Ok(None),
                blob => blob
                    .as_blob()
                    .map_err(|_| Damaged)
                    .and_then(unpack)
                    .map(Some),
            };
            if let (Ok(record), Ok(env)) = (parse(json), env) {
                runs.push((record, env));
                continue;
            }
            let (order, run) = (row.get::<_, i64>(2)? as u64, row.get::<_, String>(3)?);
            eprintln!("diwork: what is stored about {run} is damaged");
            // One that has ended is only left out.
            if row.get(4)? {
                lost.insert(order);
                runs.push((lost_record(order, run, json, now), None));
            }
        }
        let mut runners = Vec::new();
        let mut query = self.db.prepare("SELECT record, name FROM runners")?;
        let mut rows = query.query([])?;
        while let Some(row) = rows.next()? {
            match parse(row.get_ref(0)?) {
                Ok(record) => runners.push(record),
                // It introduces itself again when it connects.
                Err(Damaged) => {
                    let name: String = row.get(1)?;
                    eprintln!("diwork: what is stored about runner {name} is damaged");
                }
            }
        }
        let seq: Option<i64> = self
            .db
            .query_row("SELECT seq FROM last_event", [], |r| r.get(0))
            .optional()?;
        let last_order: Option<i64> = self
            .db
            .query_row("SELECT max(ord) FROM runs", [], |r| r.get(0))?;
        let saved = Saved {
            seq: seq.unwrap_or(0) as u64,
            next_order: last_order.unwrap_or(0) as u64 + 1,
            runs,
            runners,
        };
        Ok((saved, lost))
    }

    /// Stores all of it or nothing. A run without an environment loses the
    /// stored one, and then nothing of it is left in the files.
    pub fn save(
        &mut self,
        seq: u64,
        runs: &[(&RunRecord, Option<&Env>)],
        runners: &[&RunnerRecord],
        forgotten: &[&String],
    ) -> anyhow::Result<()> {
        let tx = self.db.transaction()?;
        let mut deleted = 0;
        for (record, env) in runs {
            let ord = record.order as i64;
            tx.prepare_cached(
                "INSERT INTO runs (ord, run, ended_ms, record) VALUES (?, ?, ?, ?)
                 ON CONFLICT (ord) DO UPDATE SET ended_ms = excluded.ended_ms, record = excluded.record",
            )?
            .execute(params![
                ord,
                record.run,
                record.ended.map(millis),
                serde_json::to_string(record)?
            ])?;
            match env {
                // It never changes, so it is written once.
                Some(env) if !env.is_empty() => {
                    tx.prepare_cached("INSERT OR IGNORE INTO env (ord, env) VALUES (?, ?)")?
                        .execute(params![ord, pack(env)?])?;
                }
                _ => {
                    deleted += tx
                        .prepare_cached("DELETE FROM env WHERE ord = ?")?
                        .execute([ord])?;
                }
            }
        }
        for record in runners {
            tx.prepare_cached("INSERT OR REPLACE INTO runners (name, record) VALUES (?, ?)")?
                .execute(params![record.config.name, serde_json::to_string(record)?])?;
        }
        for name in forgotten {
            tx.prepare_cached("DELETE FROM runners WHERE name = ?")?
                .execute([name])?;
        }
        tx.prepare_cached("INSERT OR REPLACE INTO last_event (id, seq) VALUES (1, ?)")?
            .execute([seq as i64])?;
        tx.commit()?;
        self.scrub |= deleted > 0;
        self.scrub()
    }

    /// Empties the write-ahead log if a deleted environment is still in it. When
    /// someone else reads the database just now, the next call does it.
    pub fn scrub(&mut self) -> anyhow::Result<()> {
        if self.scrub {
            // Never waits: a long reader would hold up everything, every time.
            self.db.busy_timeout(Duration::ZERO)?;
            let busy = self
                .db
                .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
                    r.get::<_, i64>(0)
                });
            self.db.busy_timeout(BUSY)?;
            self.scrub = busy? != 0;
        }
        Ok(())
    }

    /// Runs that have ended, the last one first, after `before` in this order. One that
    /// cannot be read is `None`. Nothing at all when there never was a run `before`; one
    /// that goes on has all of them after it.
    pub fn ended(&self, before: Option<&str>, max: usize) -> anyhow::Result<Option<Ended>> {
        let place = match before {
            None => (i64::MAX, i64::MAX),
            Some(run) => {
                let place = self
                    .db
                    .prepare_cached("SELECT ended_ms, ord FROM runs WHERE run = ?")?
                    .query_row([run], |r| {
                        let ended: Option<i64> = r.get(0)?;
                        Ok((ended.unwrap_or(i64::MAX), r.get(1)?))
                    })
                    .optional()?;
                match place {
                    Some(place) => place,
                    None => return Ok(None),
                }
            }
        };
        let mut query = self.db.prepare_cached(
            "SELECT run, record FROM runs WHERE (ended_ms, ord) < (?, ?)
             ORDER BY ended_ms DESC, ord DESC LIMIT ?",
        )?;
        let rows = query.query_map(params![place.0, place.1, max as i64], |r| {
            Ok((r.get(0)?, parse(r.get_ref(1)?).ok()))
        })?;
        Ok(Some(rows.collect::<Result<_, _>>()?))
    }

    /// The outer error is one of the database.
    pub fn run(&self, run: &str) -> anyhow::Result<Option<Result<RunRecord, Damaged>>> {
        Ok(self
            .db
            .prepare_cached("SELECT record FROM runs WHERE run = ?")?
            .query_row([run], |r| Ok(parse(r.get_ref(0)?)))
            .optional()?)
    }
}

/// The database works, but this row does not make sense. Says nothing of what is
/// in it.
#[derive(Debug, PartialEq)]
pub struct Damaged;

fn parse<T: DeserializeOwned>(json: ValueRef) -> Result<T, Damaged> {
    let json = json.as_bytes().map_err(|_| Damaged)?;
    serde_json::from_slice(json).map_err(|_| Damaged)
}

/// Stands in for a run that cannot be read, with what is left of it.
fn lost_record(order: u64, run: RunId, json: ValueRef, now: SystemTime) -> RunRecord {
    let left: Value = parse(json).unwrap_or_default();
    let submit = serde_json::from_value(left["submit"].clone()).unwrap_or_else(|_| Submit {
        origin: String::new(),
        dir: PathBuf::new(),
        project: String::new(),
        command: String::new(),
        agent: None,
        agent_session: None,
        task: TaskSpec {
            id: String::new(),
            kind: Kind::Other,
            weight: 1,
            weight_on: Default::default(),
            needs: Default::default(),
            prefer: Vec::new(),
            on: None,
            locks: Vec::new(),
            priority: 0,
            timeout: Duration::ZERO,
            keep_children: false,
            described: false,
        },
        env: Env::new(),
        detach: false,
        force: false,
        max_wait_s: None,
        copy: None,
    });
    RunRecord {
        order,
        run,
        state: RunState::Lost,
        runner: left["runner"].as_str().map(Into::into),
        weight: submit.task.weight,
        submit,
        submitted: now,
        started_at: left["started_at"].as_str().map(Into::into),
        ended: Some(now),
        exit_code: None,
        duration_s: None,
        reason: Some("what was stored about it is damaged".into()),
        incomplete: false,
        cancel: None,
        copy_to: None,
        nested: Vec::new(),
    }
}

/// A row keeps its beginning in a page shared with other rows, which SQLite may
/// rearrange. The rest goes to pages of its own, which are overwritten as a whole
/// when deleted. To rely on the latter only, the beginning is a page of nothing.
fn pack(env: &Env) -> anyhow::Result<Vec<u8>> {
    let mut blob = vec![0; PAGE];
    serde_json::to_writer(&mut blob, env)?;
    Ok(blob)
}

fn unpack(blob: &[u8]) -> Result<Env, Damaged> {
    let json = blob.get(PAGE..).ok_or(Damaged)?;
    serde_json::from_slice(json).map_err(|_| Damaged)
}

fn millis(t: SystemTime) -> i64 {
    let since = t.duration_since(UNIX_EPOCH).unwrap_or_default();
    i64::try_from(since.as_millis()).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(order: u64, state: RunState) -> RunRecord {
        RunRecord {
            order,
            run: format!("r-{order}"),
            submit: Submit {
                origin: "box".into(),
                dir: "/work/app".into(),
                project: "app".into(),
                command: "make".into(),
                agent: None,
                agent_session: None,
                task: TaskSpec {
                    id: "app".into(),
                    kind: Kind::Build,
                    weight: 4,
                    weight_on: Default::default(),
                    needs: Default::default(),
                    prefer: Vec::new(),
                    on: None,
                    locks: Vec::new(),
                    priority: 0,
                    timeout: Duration::from_secs(60),
                    keep_children: false,
                    described: true,
                },
                env: Env::new(),
                detach: true,
                force: false,
                max_wait_s: None,
                copy: None,
            },
            state,
            runner: None,
            weight: 4,
            submitted: UNIX_EPOCH + Duration::from_millis(1500),
            started_at: None,
            ended: None,
            exit_code: None,
            duration_s: None,
            reason: None,
            incomplete: false,
            cancel: None,
            copy_to: None,
            nested: Vec::new(),
        }
    }

    fn env(value: &str) -> Env {
        Env::from([("TOKEN".into(), value.into())])
    }

    #[test]
    fn what_is_saved_is_loaded() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let mut store = Store::open(&path).unwrap();
        let empty = store.load(UNIX_EPOCH, UNIX_EPOCH).unwrap();
        assert_eq!((empty.seq, empty.next_order), (0, 1));
        let waiting = record(1, RunState::Queued);
        let ended = RunRecord {
            ended: Some(UNIX_EPOCH + Duration::from_secs(100)),
            exit_code: Some(0),
            ..record(2, RunState::Finished)
        };
        let secret = env("x");
        store
            .save(7, &[(&waiting, Some(&secret)), (&ended, None)], &[], &[])
            .unwrap();
        drop(store);

        let mut store = Store::open(&path).unwrap();
        let all = store
            .load(UNIX_EPOCH + Duration::from_secs(99), UNIX_EPOCH)
            .unwrap();
        assert_eq!((all.seq, all.next_order), (7, 3));
        let expected = [(waiting.clone(), Some(secret)), (ended.clone(), None)];
        assert_eq!(all.runs, expected);
        let recent = store
            .load(UNIX_EPOCH + Duration::from_secs(100), UNIX_EPOCH)
            .unwrap();
        assert_eq!(recent.runs.len(), 1);
        assert_eq!(recent.next_order, 3);
        assert_eq!(store.run("r-2").unwrap(), Some(Ok(ended)));
        assert_eq!(store.run("r-3").unwrap(), None);
    }

    #[test]
    fn a_database_of_a_newer_version_is_left_alone() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let store = Store::open(&path).unwrap();
        store.db.pragma_update(None, "user_version", 2).unwrap();
        drop(store);
        assert!(Store::open(&path).is_err());
    }

    /// Environments of all sizes come and go, so that SQLite splits, merges and
    /// reuses its pages. Each is gone from all three files once it is deleted.
    #[test]
    fn nothing_of_a_deleted_environment_is_left_in_the_files() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let mut store = Store::open(&path).unwrap();
        let mark = |i: u64| format!("<secret-{i}>");
        let value = |i: u64| mark(i).repeat(1 + (i as usize * 7) % 60);
        let on_disk = || {
            let mut bytes = Vec::new();
            for name in ["db", "db-wal", "db-shm"] {
                bytes.extend(std::fs::read(dir.path().join(name)).unwrap());
            }
            String::from_utf8_lossy(&bytes).into_owned()
        };
        let count = 60;
        for i in 1..=count {
            let run = record(i, RunState::Queued);
            store
                .save(i, &[(&run, Some(&env(&value(i))))], &[], &[])
                .unwrap();
            // The older half goes while the younger half is still coming.
            if i > count / 2 {
                let gone = i - count / 2;
                let run = record(gone, RunState::Running);
                store.save(i, &[(&run, None)], &[], &[]).unwrap();
                let bytes = on_disk();
                for old in 1..=gone {
                    assert!(!bytes.contains(&mark(old)), "{old} after {gone}");
                }
                assert!(bytes.contains(&mark(i)));
            }
        }
    }
}
