//! Single SQLite authority. A trusted ingress supplies a MAC-verified signed
//! body digest and immutable revision. Worker identity and persistent clock
//! are authenticated by the surrounding service, never by this library.
#![forbid(unsafe_code)]
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use std::{path::Path, time::Duration};

#[derive(Debug)]
pub enum Error {
    Sql(rusqlite::Error),
    Invalid,
    Conflict,
    Stale,
    NotFound,
    ClockRollback,
    UnsupportedJournalMode,
}
impl From<rusqlite::Error> for Error {
    fn from(e: rusqlite::Error) -> Self {
        Self::Sql(e)
    }
}
pub type Result<T> = std::result::Result<T, Error>;
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobSpec {
    pub installation: i64,
    pub repository: i64,
    pub signed_body: [u8; 32],
    pub revision: [u8; 20],
    pub pipeline: [u8; 32],
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Lease {
    pub job: i64,
    pub epoch: i64,
    pub worker: i64,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Intent {
    pub job: i64,
    pub installation: i64,
    pub repository: i64,
    pub revision: Vec<u8>,
    pub generation: i64,
    pub status: String,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Claimed {
    pub lease: Lease,
    pub spec: JobSpec,
    pub expires: i64,
}
pub struct Scheduler {
    db: Connection,
}
type ClaimRow = (i64, i64, Vec<u8>, Vec<u8>, Vec<u8>);

impl Scheduler {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let db = Connection::open(path)?;
        db.busy_timeout(Duration::from_secs(5))?;
        let journal: String = db.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))?;
        if !journal.eq_ignore_ascii_case("wal") {
            return Err(Error::UnsupportedJournalMode);
        }
        db.execute_batch("PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;
          CREATE TABLE IF NOT EXISTS clock (id INTEGER PRIMARY KEY CHECK(id=1), observed INTEGER NOT NULL);
          INSERT OR IGNORE INTO clock VALUES(1,0);
          CREATE TABLE IF NOT EXISTS jobs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            installation INTEGER NOT NULL CHECK(installation>0), repository INTEGER NOT NULL CHECK(repository>0),
            body BLOB NOT NULL CHECK(length(body)=32), revision BLOB NOT NULL CHECK(length(revision)=20),
            pipeline BLOB NOT NULL CHECK(length(pipeline)=32),
            state TEXT NOT NULL CHECK(state IN ('queued','running','built','failed','cancelled')),
            epoch INTEGER NOT NULL DEFAULT 0 CHECK(epoch>=0), worker INTEGER, expires INTEGER, artifact BLOB,
            UNIQUE(installation,repository,body),
            CHECK((state='running' AND worker IS NOT NULL AND expires IS NOT NULL) OR
                  (state!='running' AND worker IS NULL AND expires IS NULL)),
            CHECK((state='built' AND artifact IS NOT NULL AND length(artifact)=32) OR
                  (state!='built' AND artifact IS NULL)));
          CREATE INDEX IF NOT EXISTS ready_jobs ON jobs(state,expires,id);
          CREATE TABLE IF NOT EXISTS publication (
            job INTEGER PRIMARY KEY REFERENCES jobs(id),
            generation INTEGER NOT NULL CHECK(generation>0),
            acknowledged INTEGER NOT NULL DEFAULT 0 CHECK(acknowledged>=0 AND acknowledged<=generation));
        ")?;
        Ok(Self { db })
    }
    /// Atomically creates the durable inbox/job and its first check intent.
    /// Exact signed-body redelivery never queues new work. One configured pilot
    /// pipeline per event; config drift on replay is rejected, not reinterpreted.
    pub fn submit(&mut self, s: &JobSpec) -> Result<i64> {
        if s.installation <= 0
            || s.repository <= 0
            || s.signed_body == [0; 32]
            || s.revision == [0; 20]
            || s.pipeline == [0; 32]
        {
            return Err(Error::Invalid);
        }
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let old: Option<(i64,Vec<u8>,Vec<u8>)> = tx.query_row(
            "SELECT id,revision,pipeline FROM jobs WHERE installation=?1 AND repository=?2 AND body=?3",
            params![s.installation,s.repository,&s.signed_body[..]], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
        if let Some((id, revision, pipeline)) = old {
            if revision.as_slice() != &s.revision[..] || pipeline.as_slice() != &s.pipeline[..] {
                return Err(Error::Conflict);
            }
            tx.commit()?;
            return Ok(id);
        }
        tx.execute("INSERT INTO jobs(installation,repository,body,revision,pipeline,state) VALUES(?1,?2,?3,?4,?5,'queued')",
            params![s.installation,s.repository,&s.signed_body[..],&s.revision[..],&s.pipeline[..]])?;
        let id = tx.last_insert_rowid();
        tx.execute("INSERT INTO publication(job,generation) VALUES(?1,1)", [id])?;
        tx.commit()?;
        Ok(id)
    }
    /// A persistent nondecreasing trusted time source is required across restart.
    /// Epoch allocation and claim serialize across every SQLite connection.
    pub fn claim_next(&mut self, worker: i64, now: i64, ttl: i64) -> Result<Option<Lease>> {
        if worker <= 0 || ttl <= 0 {
            return Err(Error::Invalid);
        }
        let expires = now.checked_add(ttl).ok_or(Error::Invalid)?;
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tick(&tx, now)?;
        let next: Option<(i64,i64)> = tx.query_row(
            "SELECT id,epoch FROM jobs WHERE state='queued' OR (state='running' AND expires<=?1) ORDER BY id LIMIT 1",
            [now], |r| Ok((r.get(0)?,r.get(1)?))).optional()?;
        let Some((job, old_epoch)) = next else {
            tx.commit()?;
            return Ok(None);
        };
        let epoch = old_epoch.checked_add(1).ok_or(Error::Invalid)?;
        tx.execute(
            "UPDATE jobs SET state='running',epoch=?1,worker=?2,expires=?3 WHERE id=?4",
            params![epoch, worker, expires, job],
        )?;
        bump(&tx, job)?;
        tx.commit()?;
        Ok(Some(Lease { job, epoch, worker }))
    }
    /// Atomic scope-specific claim + immutable job identity for a trusted pool.
    /// Scope is authenticated by the host; never accept it from guest input.
    pub fn claim_for(
        &mut self,
        installation: i64,
        repository: i64,
        worker: i64,
        now: i64,
        ttl: i64,
    ) -> Result<Option<Claimed>> {
        if installation <= 0 || repository <= 0 || worker <= 0 || ttl <= 0 {
            return Err(Error::Invalid);
        }
        let expires = now.checked_add(ttl).ok_or(Error::Invalid)?;
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tick(&tx, now)?;
        let row: Option<ClaimRow>=tx.query_row(
          "SELECT id,epoch,body,revision,pipeline FROM jobs WHERE installation=?1 AND repository=?2
           AND (state='queued' OR (state='running' AND expires<=?3)) ORDER BY id LIMIT 1",
          params![installation,repository,now],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).optional()?;
        let Some((job, old, body, rev, pipeline)) = row else {
            tx.commit()?;
            return Ok(None);
        };
        let spec = JobSpec {
            installation,
            repository,
            signed_body: body.try_into().map_err(|_| Error::Invalid)?,
            revision: rev.try_into().map_err(|_| Error::Invalid)?,
            pipeline: pipeline.try_into().map_err(|_| Error::Invalid)?,
        };
        let epoch = old.checked_add(1).ok_or(Error::Invalid)?;
        tx.execute(
            "UPDATE jobs SET state='running',epoch=?1,worker=?2,expires=?3 WHERE id=?4",
            params![epoch, worker, expires, job],
        )?;
        bump(&tx, job)?;
        tx.commit()?;
        Ok(Some(Claimed {
            lease: Lease { job, epoch, worker },
            spec,
            expires,
        }))
    }
    /// Scope-specific publication scan prevents another tenant's backlog from starving this pool.
    pub fn pending_for(&self, installation: i64, repository: i64) -> Result<Vec<Intent>> {
        if installation <= 0 || repository <= 0 {
            return Err(Error::Invalid);
        }
        let mut stmt = self.db.prepare(
            "SELECT j.id,j.installation,j.repository,j.revision,p.generation,j.state
          FROM jobs j JOIN publication p ON j.id=p.job WHERE p.generation>p.acknowledged
          AND j.installation=?1 AND j.repository=?2 ORDER BY j.id LIMIT 100",
        )?;
        let result = stmt
            .query_map(params![installation, repository], |r| {
                Ok(Intent {
                    job: r.get(0)?,
                    installation: r.get(1)?,
                    repository: r.get(2)?,
                    revision: r.get(3)?,
                    generation: r.get(4)?,
                    status: r.get(5)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(result)
    }
    /// Success here is only a build observation, never a verification or release.
    pub fn complete(&mut self, lease: Lease, now: i64, artifact: Option<[u8; 32]>) -> Result<()> {
        if artifact == Some([0; 32]) {
            return Err(Error::Invalid);
        }
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tick(&tx, now)?;
        let state = if artifact.is_some() {
            "built"
        } else {
            "failed"
        };
        let bytes = artifact.as_ref().map(|a| &a[..]);
        let n = tx.execute(
            "UPDATE jobs SET state=?1,artifact=?2,worker=NULL,expires=NULL
            WHERE id=?3 AND epoch=?4 AND worker=?5 AND state='running' AND expires>?6",
            params![state, bytes, lease.job, lease.epoch, lease.worker, now],
        )?;
        if n != 1 {
            return Err(Error::Stale);
        }
        bump(&tx, lease.job)?;
        tx.commit()?;
        Ok(())
    }
    pub fn cancel(&mut self, job: i64) -> Result<()> {
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let s: String = tx
            .query_row("SELECT state FROM jobs WHERE id=?1", [job], |r| r.get(0))
            .optional()?
            .ok_or(Error::NotFound)?;
        if s == "cancelled" {
            tx.commit()?;
            return Ok(());
        }
        if s == "built" || s == "failed" {
            return Err(Error::Stale);
        }
        tx.execute(
            "UPDATE jobs SET state='cancelled',worker=NULL,expires=NULL WHERE id=?1",
            [job],
        )?;
        bump(&tx, job)?;
        tx.commit()?;
        Ok(())
    }
    /// Desired-state outbox: a publisher must serialize remote operations by job,
    /// validate exact revision and reconcile ambiguous remote create responses.
    pub fn pending(&self) -> Result<Vec<Intent>> {
        let mut stmt=self.db.prepare("SELECT j.id,j.installation,j.repository,j.revision,p.generation,j.state
          FROM jobs j JOIN publication p ON j.id=p.job WHERE p.generation>p.acknowledged ORDER BY j.id LIMIT 100")?;
        let result = stmt
            .query_map([], |r| {
                Ok(Intent {
                    job: r.get(0)?,
                    installation: r.get(1)?,
                    repository: r.get(2)?,
                    revision: r.get(3)?,
                    generation: r.get(4)?,
                    status: r.get(5)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(result)
    }
    /// A late acknowledgement cannot clear a newer desired state.
    pub fn acknowledge(&mut self, job: i64, generation: i64) -> Result<()> {
        if generation <= 0 {
            return Err(Error::Invalid);
        }
        let n = self.db.execute(
            "UPDATE publication SET acknowledged=?1 WHERE job=?2 AND generation=?1",
            params![generation, job],
        )?;
        if n != 1 {
            return Err(Error::Stale);
        }
        Ok(())
    }
}
fn tick(tx: &Transaction<'_>, now: i64) -> Result<()> {
    let last: i64 = tx.query_row("SELECT observed FROM clock WHERE id=1", [], |r| r.get(0))?;
    if now < last {
        return Err(Error::ClockRollback);
    }
    tx.execute("UPDATE clock SET observed=?1 WHERE id=1", [now])?;
    Ok(())
}
fn bump(tx: &Transaction<'_>, job: i64) -> Result<()> {
    let generation: i64 = tx.query_row(
        "SELECT generation FROM publication WHERE job=?1",
        [job],
        |r| r.get(0),
    )?;
    let next = generation.checked_add(1).ok_or(Error::Invalid)?;
    tx.execute(
        "UPDATE publication SET generation=?1 WHERE job=?2",
        params![next, job],
    )?;
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    fn spec() -> JobSpec {
        JobSpec {
            installation: 1,
            repository: 2,
            signed_body: [3; 32],
            revision: [4; 20],
            pipeline: [5; 32],
        }
    }
    #[test]
    fn scoped_claim_and_publication_use_exact_job_identity() {
        let d = tempfile::tempdir().unwrap();
        let mut s = Scheduler::open(d.path().join("ci.db")).unwrap();
        let a = spec();
        let mut b = spec();
        b.repository = 99;
        b.revision = [9; 20];
        let id = s.submit(&a).unwrap();
        let other = s.submit(&b).unwrap();
        assert!(s.claim_for(1, 3, 7, 1, 10).unwrap().is_none());
        let c = s.claim_for(1, 99, 7, 2, 10).unwrap().unwrap();
        assert_eq!(c.lease.job, other);
        assert_eq!(c.spec, b);
        assert_eq!(s.pending_for(1, 2).unwrap()[0].job, id);
        assert_eq!(s.pending_for(1, 99).unwrap().len(), 1);
        assert!(s.claim_for(1, 99, 8, 3, 10).unwrap().is_none());
        let c2 = s.claim_for(1, 99, 8, 12, 10).unwrap().unwrap();
        assert_eq!(c2.spec, b);
        assert!(c2.lease.epoch > c.lease.epoch);
        assert!(matches!(s.complete(c.lease, 13, None), Err(Error::Stale)));
    }
    #[test]
    fn duplicate_and_outbox_survive_reopen() {
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("ci.db");
        let mut a = Scheduler::open(&path).unwrap();
        let id = a.submit(&spec()).unwrap();
        drop(a);
        let mut b = Scheduler::open(&path).unwrap();
        assert_eq!(b.submit(&spec()).unwrap(), id);
        let mut different = spec();
        different.pipeline = [6; 32];
        assert!(matches!(b.submit(&different), Err(Error::Conflict)));
        let p = b.pending().unwrap();
        assert_eq!(p.len(), 1);
        assert_eq!(p[0].revision, vec![4; 20]);
    }
    #[test]
    fn transaction_rolls_back_inbox_when_outbox_fails() {
        let d = tempfile::tempdir().unwrap();
        let mut s = Scheduler::open(d.path().join("ci.db")).unwrap();
        s.db.execute_batch("CREATE TRIGGER fault BEFORE INSERT ON publication BEGIN SELECT RAISE(ABORT,'fault'); END;").unwrap();
        assert!(s.submit(&spec()).is_err());
        let count: i64 =
            s.db.query_row("SELECT count(*) FROM jobs", [], |r| r.get(0))
                .unwrap();
        assert_eq!(count, 0);
        s.db.execute_batch("DROP TRIGGER fault").unwrap();
        assert!(s.submit(&spec()).is_ok());
    }
    #[test]
    fn competing_connections_and_recovery_fence_stale_completion() {
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("ci.db");
        let mut a = Scheduler::open(&path).unwrap();
        let mut b = Scheduler::open(&path).unwrap();
        let id = a.submit(&spec()).unwrap();
        let old = a.claim_next(10, 100, 10).unwrap().unwrap();
        assert!(b.claim_next(11, 109, 10).unwrap().is_none());
        drop(a);
        let new = b.claim_next(11, 110, 10).unwrap().unwrap();
        assert_eq!(new.job, id);
        assert!(new.epoch > old.epoch);
        assert!(matches!(b.complete(old, 111, None), Err(Error::Stale)));
        assert!(matches!(
            b.complete(new, 109, None),
            Err(Error::ClockRollback)
        ));
        b.complete(new, 111, Some([7; 32])).unwrap();
        assert_eq!(b.pending().unwrap()[0].status, "built");
    }
    #[test]
    fn cancellation_and_late_ack_cannot_erase_newer_state() {
        let d = tempfile::tempdir().unwrap();
        let mut s = Scheduler::open(d.path().join("ci.db")).unwrap();
        let id = s.submit(&spec()).unwrap();
        let old = s.pending().unwrap()[0].generation;
        let lease = s.claim_next(1, 1, 5).unwrap().unwrap();
        s.cancel(id).unwrap();
        s.cancel(id).unwrap();
        assert!(matches!(s.complete(lease, 2, None), Err(Error::Stale)));
        assert!(matches!(s.acknowledge(id, old), Err(Error::Stale)));
        let p = s.pending().unwrap();
        assert_eq!(p[0].status, "cancelled");
        s.acknowledge(id, p[0].generation).unwrap();
        assert!(s.pending().unwrap().is_empty());
    }
}
