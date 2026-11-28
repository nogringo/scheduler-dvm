use std::collections::{BTreeMap, HashSet};
use std::fmt::Write as _;
use std::sync::Mutex;

use nostr::prelude::{MachineReadablePrefix, RelayUrl};

use crate::jobs::Rejection;
use crate::store::JobState;

/// Target relays are chosen by requesters: past this many, the others share one label.
const MAX_RELAY_LABELS: usize = 200;
const OTHER_RELAYS: &str = "other";

const LATENESS_BUCKETS: [f64; 12] = [0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0, 300.0, 1800.0, 3600.0];

#[derive(Default)]
struct RelayCounts {
    labels: HashSet<String>,
    counts: BTreeMap<(String, &'static str), u64>,
}

#[derive(Default)]
struct Histogram {
    counts: [u64; LATENESS_BUCKETS.len()],
    count: u64,
    sum: f64,
}

/// Prometheus counters, rendered by hand in the text format.
#[derive(Default)]
pub struct Metrics {
    jobs_received: Mutex<BTreeMap<(String, &'static str), u64>>,
    relay_publish: Mutex<RelayCounts>,
    intake_events: Mutex<BTreeMap<String, u64>>,
    lateness: Mutex<Histogram>,
}

fn result_label(result: &Result<(), Rejection>) -> &'static str {
    match result {
        Ok(()) => "accepted",
        Err(r) => match r.prefix {
            MachineReadablePrefix::Invalid => "invalid",
            MachineReadablePrefix::Blocked => "blocked",
            MachineReadablePrefix::RateLimited => "rate_limited",
            MachineReadablePrefix::Error => "error",
            _ => "rejected",
        },
    }
}

impl Metrics {
    /// `source` is the intake relay, or `None` for the inbox.
    pub fn job_received(&self, source: Option<&RelayUrl>, result: &Result<(), Rejection>) {
        let source = source.map_or("inbox", RelayUrl::as_str).to_string();
        *self.jobs_received.lock().unwrap().entry((source, result_label(result))).or_default() += 1;
    }

    pub fn relay_publish(&self, relay: &RelayUrl, outcome: &'static str) {
        let mut c = self.relay_publish.lock().unwrap();
        let mut relay = relay.as_str().to_string();
        if !c.labels.contains(&relay) {
            if c.labels.len() >= MAX_RELAY_LABELS {
                relay = OTHER_RELAYS.into();
            } else {
                c.labels.insert(relay.clone());
            }
        }
        *c.counts.entry((relay, outcome)).or_default() += 1;
    }

    pub fn intake_event(&self, relay: &RelayUrl) {
        *self.intake_events.lock().unwrap().entry(relay.as_str().to_string()).or_default() += 1;
    }

    pub fn publish_lateness(&self, lateness_ms: i64) {
        let secs = lateness_ms.max(0) as f64 / 1000.0;
        let mut h = self.lateness.lock().unwrap();
        for (i, bound) in LATENESS_BUCKETS.iter().enumerate() {
            if secs <= *bound {
                h.counts[i] += 1;
            }
        }
        h.count += 1;
        h.sum += secs;
    }

    /// `jobs` is read from the state store at scrape time.
    pub fn render(&self, jobs: &[(JobState, u64)]) -> String {
        let mut out = String::new();
        header(&mut out, "build_info", "gauge", "Version of the running DVM.");
        let _ = writeln!(out, "scheduler_dvm_build_info{{version=\"{}\"}} 1", env!("CARGO_PKG_VERSION"));

        header(&mut out, "jobs_received_total", "counter", "Job requests received, by source and validation result.");
        for ((source, result), n) in self.jobs_received.lock().unwrap().iter() {
            let _ = writeln!(out, "scheduler_dvm_jobs_received_total{{source=\"{}\",result=\"{result}\"}} {n}", escape(source));
        }

        header(&mut out, "jobs", "gauge", "Stored jobs, by state.");
        for state in [JobState::Scheduled, JobState::Publishing, JobState::Published, JobState::Failed, JobState::Cancelled] {
            let n = jobs.iter().find(|(s, _)| *s == state).map_or(0, |(_, n)| *n);
            let _ = writeln!(out, "scheduler_dvm_jobs{{state=\"{}\"}} {n}", state.as_str());
        }

        header(&mut out, "publish_lateness_seconds", "histogram", "Publication time minus schedule_at, when the first relay accepts.");
        {
            let h = self.lateness.lock().unwrap();
            for (bound, n) in LATENESS_BUCKETS.iter().zip(h.counts) {
                let _ = writeln!(out, "scheduler_dvm_publish_lateness_seconds_bucket{{le=\"{bound}\"}} {n}");
            }
            let _ = writeln!(out, "scheduler_dvm_publish_lateness_seconds_bucket{{le=\"+Inf\"}} {}", h.count);
            let _ = writeln!(out, "scheduler_dvm_publish_lateness_seconds_sum {}", h.sum);
            let _ = writeln!(out, "scheduler_dvm_publish_lateness_seconds_count {}", h.count);
        }

        header(&mut out, "relay_publish_total", "counter", "Delivery attempts to target relays, by outcome.");
        for ((relay, outcome), n) in self.relay_publish.lock().unwrap().counts.iter() {
            let _ = writeln!(out, "scheduler_dvm_relay_publish_total{{relay=\"{}\",outcome=\"{outcome}\"}} {n}", escape(relay));
        }

        header(&mut out, "intake_events_total", "counter", "Events received from intake relays.");
        for (relay, n) in self.intake_events.lock().unwrap().iter() {
            let _ = writeln!(out, "scheduler_dvm_intake_events_total{{relay=\"{}\"}} {n}", escape(relay));
        }
        out
    }
}

fn header(out: &mut String, name: &str, kind: &str, help: &str) {
    let _ = writeln!(out, "# HELP scheduler_dvm_{name} {help}");
    let _ = writeln!(out, "# TYPE scheduler_dvm_{name} {kind}");
}

fn escape(label: &str) -> String {
    label.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_counters_and_the_lateness_histogram() {
        let m = Metrics::default();
        m.job_received(None, &Ok(()));
        m.job_received(None, &Err(Rejection::invalid("bad")));
        m.publish_lateness(300);
        m.publish_lateness(4_000);
        let text = m.render(&[(JobState::Scheduled, 2)]);
        assert!(text.contains("scheduler_dvm_jobs_received_total{source=\"inbox\",result=\"accepted\"} 1"));
        assert!(text.contains("scheduler_dvm_jobs_received_total{source=\"inbox\",result=\"invalid\"} 1"));
        assert!(text.contains("scheduler_dvm_jobs{state=\"scheduled\"} 2"));
        assert!(text.contains("scheduler_dvm_jobs{state=\"failed\"} 0"));
        assert!(text.contains("scheduler_dvm_publish_lateness_seconds_bucket{le=\"0.25\"} 0"));
        assert!(text.contains("scheduler_dvm_publish_lateness_seconds_bucket{le=\"0.5\"} 1"));
        assert!(text.contains("scheduler_dvm_publish_lateness_seconds_bucket{le=\"5\"} 2"));
        assert!(text.contains("scheduler_dvm_publish_lateness_seconds_count 2"));
    }

    #[test]
    fn caps_relay_labels() {
        let m = Metrics::default();
        for i in 0..MAX_RELAY_LABELS + 5 {
            m.relay_publish(&RelayUrl::parse(&format!("wss://r{i}.example.com")).unwrap(), "accepted");
        }
        let text = m.render(&[]);
        assert!(text.contains("scheduler_dvm_relay_publish_total{relay=\"other\",outcome=\"accepted\"} 5"));
    }
}
