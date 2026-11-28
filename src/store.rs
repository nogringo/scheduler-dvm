use std::path::Path;
use std::str::FromStr;
use std::time::Duration;

use anyhow::{Context, bail};
use nostr::prelude::{EventId, PublicKey, RelayUrl, Timestamp};
use serde_json::{Map, Value};
use sqlx::Row;
use sqlx::sqlite::{
    SqliteConnectOptions, SqliteJournalMode, SqlitePool, SqlitePoolOptions, SqliteRow, SqliteSynchronous,
};

use crate::jobs::Job;
use crate::settings::Settings;

/// Job state and other operational data. Metadata only: scheduled content never lands here.
#[derive(Clone)]
pub struct Store {
    pool: SqlitePool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobState {
    Scheduled,
    Publishing,
    Published,
    Failed,
    Cancelled,
}

impl JobState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Scheduled => "scheduled",
            Self::Publishing => "publishing",
            Self::Published => "published",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
}

impl FromStr for JobState {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> anyhow::Result<Self> {
        Ok(match s {
            "scheduled" => Self::Scheduled,
            "publishing" => Self::Publishing,
            "published" => Self::Published,
            "failed" => Self::Failed,
            "cancelled" => Self::Cancelled,
            other => bail!("unknown job state: {other}"),
        })
    }
}

#[derive(Debug, Clone)]
pub struct JobRow {
    pub request_id: EventId,
    pub requester: PublicKey,
    pub job_id: String,
    pub schedule_at: Timestamp,
    pub event_id: EventId,
    pub event_kind: u16,
    pub event_author: PublicKey,
    pub relays: Vec<RelayUrl>,
    pub source: String,
    pub state: JobState,
    pub state_at: Timestamp,
    pub published_at: Option<Timestamp>,
    pub last_error: Option<String>,
    pub received_at: Timestamp,
}

#[derive(Debug, Clone)]
pub struct DeliveryRow {
    pub relay: String,
    pub attempt: u32,
    pub outcome: String,
    pub message: Option<String>,
    pub latency_ms: Option<u64>,
    pub at: Timestamp,
}

#[derive(Debug, PartialEq, Eq)]
pub enum InsertOutcome {
    Inserted,
    AlreadyExists,
    JobIdTaken,
}

#[derive(Debug)]
pub enum CancelOutcome {
    Cancelled(JobRow),
    NotCancellable(JobRow),
    Unknown,
}

macro_rules! columns {
    () => {
        "request_id, requester, job_id, schedule_at, event_id, event_kind, event_author, \
         relays, source, state, state_at, published_at, last_error, received_at"
    };
}

impl Store {
    pub async fn open(path: &Path) -> anyhow::Result<Self> {
        let options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal)
            .foreign_keys(true)
            .busy_timeout(Duration::from_secs(5));
        let pool = SqlitePoolOptions::new()
            .max_connections(4)
            .connect_with(options)
            .await
            .with_context(|| format!("cannot open {}", path.display()))?;
        sqlx::migrate!("./migrations").run(&pool).await?;
        Ok(Self { pool })
    }

    pub async fn close(&self) {
        self.pool.close().await;
    }

    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    pub async fn insert_job(&self, job: &Job, source: &str, now: Timestamp) -> anyhow::Result<InsertOutcome> {
        let relays = serde_json::to_string(&job.relays.iter().map(RelayUrl::as_str).collect::<Vec<_>>())?;
        let inserted = sqlx::query(concat!(
            "INSERT INTO jobs (",
            columns!(),
            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'scheduled', ?, NULL, NULL, ?) ON CONFLICT DO NOTHING"
        ))
        .bind(job.request_id.to_hex())
        .bind(job.requester.to_hex())
        .bind(&job.job_id)
        .bind(job.schedule_at.as_secs() as i64)
        .bind(job.event.id.to_hex())
        .bind(job.event.kind.as_u16() as i64)
        .bind(job.event.pubkey.to_hex())
        .bind(relays)
        .bind(source)
        .bind(now.as_secs() as i64)
        .bind(now.as_secs() as i64)
        .execute(&self.pool)
        .await?
        .rows_affected();

        Ok(match (inserted, self.job(&job.request_id).await?) {
            (1, _) => InsertOutcome::Inserted,
            (_, Some(_)) => InsertOutcome::AlreadyExists,
            (_, None) => InsertOutcome::JobIdTaken,
        })
    }

    pub async fn job_id_taken(&self, requester: &PublicKey, job_id: &str) -> anyhow::Result<bool> {
        let row = sqlx::query("SELECT 1 FROM jobs WHERE requester = ? AND job_id = ?")
            .bind(requester.to_hex())
            .bind(job_id)
            .fetch_optional(&self.pool)
            .await?;
        Ok(row.is_some())
    }

    pub async fn job(&self, request_id: &EventId) -> anyhow::Result<Option<JobRow>> {
        sqlx::query(concat!("SELECT ", columns!(), " FROM jobs WHERE request_id = ?"))
            .bind(request_id.to_hex())
            .fetch_optional(&self.pool)
            .await?
            .map(|row| job_row(&row))
            .transpose()
    }

    /// `scheduled -> cancelled`. The publisher's claim races with it on the same row.
    pub async fn cancel(&self, request_id: &EventId, now: Timestamp) -> anyhow::Result<CancelOutcome> {
        let row = sqlx::query(concat!(
            "UPDATE jobs SET state = 'cancelled', state_at = ? WHERE request_id = ? AND state = 'scheduled' RETURNING ",
            columns!()
        ))
        .bind(now.as_secs() as i64)
        .bind(request_id.to_hex())
        .fetch_optional(&self.pool)
        .await?;
        if let Some(row) = row {
            return Ok(CancelOutcome::Cancelled(job_row(&row)?));
        }
        Ok(match self.job(request_id).await? {
            Some(job) => CancelOutcome::NotCancellable(job),
            None => CancelOutcome::Unknown,
        })
    }

    /// `scheduled -> publishing`. Returns false when a cancellation won the race.
    pub async fn claim(&self, request_id: &EventId, now: Timestamp) -> anyhow::Result<bool> {
        self.transition(request_id, JobState::Scheduled, JobState::Publishing, now, None).await
    }

    pub async fn mark_published(&self, request_id: &EventId, now: Timestamp) -> anyhow::Result<bool> {
        let changed = sqlx::query(
            "UPDATE jobs SET state = 'published', state_at = ?, published_at = ?, last_error = NULL \
             WHERE request_id = ? AND state = 'publishing'",
        )
        .bind(now.as_secs() as i64)
        .bind(now.as_secs() as i64)
        .bind(request_id.to_hex())
        .execute(&self.pool)
        .await?
        .rows_affected();
        Ok(changed == 1)
    }

    pub async fn mark_failed(
        &self,
        request_id: &EventId,
        from: JobState,
        error: &str,
        now: Timestamp,
    ) -> anyhow::Result<bool> {
        self.transition(request_id, from, JobState::Failed, now, Some(error)).await
    }

    async fn transition(
        &self,
        request_id: &EventId,
        from: JobState,
        to: JobState,
        now: Timestamp,
        error: Option<&str>,
    ) -> anyhow::Result<bool> {
        let changed = sqlx::query(
            "UPDATE jobs SET state = ?, state_at = ?, last_error = COALESCE(?, last_error) \
             WHERE request_id = ? AND state = ?",
        )
        .bind(to.as_str())
        .bind(now.as_secs() as i64)
        .bind(error)
        .bind(request_id.to_hex())
        .bind(from.as_str())
        .execute(&self.pool)
        .await?
        .rows_affected();
        Ok(changed == 1)
    }

    pub async fn mark_notified(&self, request_id: &EventId, state: JobState) -> anyhow::Result<()> {
        sqlx::query("UPDATE jobs SET notified = ? WHERE request_id = ?")
            .bind(state.as_str())
            .bind(request_id.to_hex())
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Jobs whose current state has no stored feedback yet. `publishing` has none by design.
    pub async fn unnotified(&self) -> anyhow::Result<Vec<JobRow>> {
        sqlx::query(concat!(
            "SELECT ",
            columns!(),
            " FROM jobs WHERE state != 'publishing' AND (notified IS NULL OR notified != state)"
        ))
        .fetch_all(&self.pool)
        .await?
        .iter()
        .map(job_row)
        .collect()
    }

    pub async fn accepted_relays(&self, request_id: &EventId) -> anyhow::Result<usize> {
        let count: i64 = sqlx::query(
            "SELECT COUNT(DISTINCT relay) FROM deliveries WHERE request_id = ? AND outcome = 'accepted'",
        )
        .bind(request_id.to_hex())
        .fetch_one(&self.pool)
        .await?
        .try_get(0)?;
        Ok(count as usize)
    }

    pub async fn next_due(&self) -> anyhow::Result<Option<Timestamp>> {
        let at: Option<i64> = sqlx::query("SELECT MIN(schedule_at) FROM jobs WHERE state = 'scheduled'")
            .fetch_one(&self.pool)
            .await?
            .try_get(0)?;
        Ok(at.map(|s| Timestamp::from_secs(s as u64)))
    }

    /// Scheduled jobs due at or before `until`, earliest first.
    pub async fn due(&self, until: Timestamp, limit: u32) -> anyhow::Result<Vec<JobRow>> {
        sqlx::query(concat!(
            "SELECT ",
            columns!(),
            " FROM jobs WHERE state = 'scheduled' AND schedule_at <= ? ORDER BY schedule_at LIMIT ?"
        ))
        .bind(until.as_secs() as i64)
        .bind(limit as i64)
        .fetch_all(&self.pool)
        .await?
        .iter()
        .map(job_row)
        .collect()
    }

    pub async fn in_state(&self, state: JobState) -> anyhow::Result<Vec<JobRow>> {
        sqlx::query(concat!("SELECT ", columns!(), " FROM jobs WHERE state = ?"))
            .bind(state.as_str())
            .fetch_all(&self.pool)
            .await?
            .iter()
            .map(job_row)
            .collect()
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn record_delivery(
        &self,
        request_id: &EventId,
        relay: &RelayUrl,
        attempt: u32,
        outcome: &str,
        message: Option<&str>,
        latency_ms: Option<u64>,
        at: Timestamp,
    ) -> anyhow::Result<()> {
        sqlx::query(
            "INSERT INTO deliveries (request_id, relay, attempt, outcome, message, latency_ms, at) \
             VALUES (?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(request_id.to_hex())
        .bind(relay.as_str())
        .bind(attempt as i64)
        .bind(outcome)
        .bind(message)
        .bind(latency_ms.map(|l| l as i64))
        .bind(at.as_secs() as i64)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn deliveries(&self, request_id: &EventId) -> anyhow::Result<Vec<DeliveryRow>> {
        let rows = sqlx::query(
            "SELECT relay, attempt, outcome, message, latency_ms, at FROM deliveries \
             WHERE request_id = ? ORDER BY at, attempt, relay",
        )
        .bind(request_id.to_hex())
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|row| {
                Ok(DeliveryRow {
                    relay: row.try_get("relay")?,
                    attempt: row.try_get::<i64, _>("attempt")? as u32,
                    outcome: row.try_get("outcome")?,
                    message: row.try_get("message")?,
                    latency_ms: row.try_get::<Option<i64>, _>("latency_ms")?.map(|l| l as u64),
                    at: Timestamp::from_secs(row.try_get::<i64, _>("at")? as u64),
                })
            })
            .collect()
    }

    pub async fn cursor(&self, relay: &RelayUrl) -> anyhow::Result<Option<Timestamp>> {
        let row = sqlx::query("SELECT last_seen FROM intake_cursors WHERE relay = ?")
            .bind(relay.as_str())
            .fetch_optional(&self.pool)
            .await?;
        Ok(match row {
            Some(row) => Some(Timestamp::from_secs(row.try_get::<i64, _>(0)? as u64)),
            None => None,
        })
    }

    pub async fn save_cursor(&self, relay: &RelayUrl, at: Timestamp) -> anyhow::Result<()> {
        sqlx::query(
            "INSERT INTO intake_cursors (relay, last_seen) VALUES (?, ?) \
             ON CONFLICT (relay) DO UPDATE SET last_seen = MAX(last_seen, excluded.last_seen)",
        )
        .bind(relay.as_str())
        .bind(at.as_secs() as i64)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Stored values override the defaults, field by field.
    pub async fn settings(&self) -> anyhow::Result<Settings> {
        let rows = sqlx::query("SELECT key, value FROM settings").fetch_all(&self.pool).await?;
        let mut map = Map::new();
        for row in rows {
            let key: String = row.try_get("key")?;
            let value: String = row.try_get("value")?;
            map.insert(key, serde_json::from_str(&value)?);
        }
        serde_json::from_value(Value::Object(map)).context("invalid stored settings")
    }

    pub async fn save_settings(&self, settings: &Settings) -> anyhow::Result<()> {
        let Value::Object(map) = serde_json::to_value(settings)? else {
            bail!("settings must serialize to an object");
        };
        for (key, value) in map {
            sqlx::query("INSERT INTO settings (key, value) VALUES (?, ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value")
                .bind(key)
                .bind(value.to_string())
                .execute(&self.pool)
                .await?;
        }
        Ok(())
    }
}

fn job_row(row: &SqliteRow) -> anyhow::Result<JobRow> {
    let ts = |col: &str| -> anyhow::Result<Timestamp> { Ok(Timestamp::from_secs(row.try_get::<i64, _>(col)? as u64)) };
    let relays: Vec<String> = serde_json::from_str(&row.try_get::<String, _>("relays")?)?;
    Ok(JobRow {
        request_id: EventId::from_hex(&row.try_get::<String, _>("request_id")?)?,
        requester: PublicKey::from_hex(&row.try_get::<String, _>("requester")?)?,
        job_id: row.try_get("job_id")?,
        schedule_at: ts("schedule_at")?,
        event_id: EventId::from_hex(&row.try_get::<String, _>("event_id")?)?,
        event_kind: row.try_get::<i64, _>("event_kind")? as u16,
        event_author: PublicKey::from_hex(&row.try_get::<String, _>("event_author")?)?,
        relays: relays.iter().map(|r| RelayUrl::parse(r)).collect::<Result<_, _>>()?,
        source: row.try_get("source")?,
        state: row.try_get::<String, _>("state")?.parse()?,
        state_at: ts("state_at")?,
        published_at: row.try_get::<Option<i64>, _>("published_at")?.map(|s| Timestamp::from_secs(s as u64)),
        last_error: row.try_get("last_error")?,
        received_at: ts("received_at")?,
    })
}
