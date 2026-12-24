//! Usage summed up by hour, for machines other than the one it was measured on.
//!
//! Costs and cache waste depend on the single requests: some models charge more for a large
//! prompt, and waste compares each request with the one before. Both are worked out before
//! summing, so a report over these totals matches one over the requests, to the hour.

use super::compact::{FilterFields, UsageEventView};
use super::facts::{FactRow, select_fact_rows};
use super::filter::FilterPlan;
use super::pricing::{PRICE_CATALOG_ID, event_cost_nanos, visit_cache_waste};
use super::scan::{SCANNERS, source_ordinal};
use super::{
    CacheWaste, CostMode, TokenBuckets, UsageActivityPoint, UsageEvent, UsageQuery, UsageReport,
    UsageSummary,
};
use crate::types::SourceFilter;
use anyhow::Result;
use rusqlite::{Connection, OpenFlags, params};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

const HOUR_MS: u64 = 60 * 60 * 1000;

/// Totals change when this does, even if the requests do not.
pub(crate) const HOURLY_METHOD: &str = PRICE_CATALOG_ID;

/// What one transcript used of one model in one hour.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct HourlyUsage {
    /// When the hour starts.
    pub hour_ms: u64,
    pub source: String,
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(skip_serializing_if = "is_default")]
    pub permission_review: bool,
    pub events: u64,
    /// Events without token counts. Everything below leaves them out, except credits.
    #[serde(skip_serializing_if = "is_default")]
    pub unavailable_token_events: u64,
    #[serde(skip_serializing_if = "is_default")]
    pub conservative_events: u64,
    pub tokens: TokenBuckets,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub credits: Option<f64>,
    /// One for each way to work out costs.
    #[serde(skip_serializing_if = "is_default")]
    pub source_cost: Cost,
    #[serde(skip_serializing_if = "is_default")]
    pub auto_cost: Cost,
    #[serde(skip_serializing_if = "is_default")]
    pub reprice_cost: Cost,
    #[serde(skip_serializing_if = "is_default")]
    pub cache_waste: CacheWaste,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cost {
    pub nanos: u64,
    /// How many events had a known cost.
    pub events: u64,
}

fn is_default<T: Default + PartialEq>(value: &T) -> bool {
    *value == T::default()
}

impl Cost {
    fn add(&mut self, nanos: Option<u64>) {
        if let Some(nanos) = nanos {
            self.nanos = self.nanos.saturating_add(nanos);
            self.events += 1;
        }
    }
}

impl TokenBuckets {
    fn absorb(&mut self, other: &Self) {
        let add = |total: &mut u64, more: u64| *total = total.saturating_add(more);
        add(&mut self.raw_input, other.raw_input);
        add(&mut self.uncached_input, other.uncached_input);
        add(&mut self.cache_read, other.cache_read);
        add(&mut self.cache_write, other.cache_write);
        add(&mut self.cache_write_1h, other.cache_write_1h);
        add(&mut self.output, other.output);
        add(&mut self.reasoning, other.reasoning);
    }
}

type Key<'a> = (u64, &'a str, [Option<&'a str>; 4], bool);

fn key<'a>(event: &UsageEventView<'a>) -> Key<'a> {
    let hour_ms = event.timestamp_ms / HOUR_MS * HOUR_MS;
    let text = [event.session_id, event.project, event.provider, event.model];
    (hour_ms, event.source_path, text, event.permission_review)
}

/// Sum up what the usage database at `path` recorded from `since_ms` until `until_ms`, which
/// must both start an hour.
pub(crate) fn measure(path: &Path, since_ms: u64, until_ms: u64) -> Result<Vec<HourlyUsage>> {
    let connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    connection.busy_timeout(Duration::from_secs(5))?;
    connection.pragma_update(None, "query_only", true)?;
    let mut totals = Vec::new();
    for (filter, _) in SCANNERS {
        let rows = requests(&connection, filter, since_ms, until_ms)?;
        sum(filter.as_str(), &rows, since_ms, &mut totals);
    }
    Ok(totals)
}

/// The requests in that time, and the earlier ones they might have reused the cache of.
fn requests(
    connection: &Connection,
    filter: SourceFilter,
    since_ms: u64,
    until_ms: u64,
) -> Result<Vec<FactRow>> {
    let among = |column: &str| {
        format!(
            "{column} in (select {column} from usage_facts
                          where ordinal = ?2 and timestamp_ms >= ?3 and timestamp_ms < ?4)"
        )
    };
    // As in `visit_cache_waste`, requests follow each other in a file, or in OpenCode's case in
    // a session.
    let related = match filter {
        SourceFilter::Opencode => format!(
            "({} or (session_id is null and timestamp_ms >= ?3))",
            among("session_id")
        ),
        _ => among("path"),
    };
    // The plus signs keep SQLite from walking through all of history to find a few files.
    select_fact_rows(
        connection,
        &format!("source = ?1 and +ordinal = ?2 and +timestamp_ms < ?4 and {related}"),
        params![
            filter.as_str(),
            source_ordinal(filter) as i64,
            since_ms as i64,
            until_ms as i64
        ],
    )
}

fn sum(source: &str, rows: &[FactRow], since_ms: u64, totals: &mut Vec<HourlyUsage>) {
    let mut by_key: BTreeMap<Key<'_>, HourlyUsage> = BTreeMap::new();
    let recent = rows.iter().filter(|row| row.timestamp_ms >= since_ms);
    for event in recent.map(FactRow::view) {
        let key = key(&event);
        let total = by_key.entry(key).or_insert_with(|| HourlyUsage {
            hour_ms: key.0,
            source: source.to_string(),
            path: event.source_path.to_string(),
            session_id: event.session_id.map(str::to_string),
            project: event.project.map(str::to_string),
            provider: event.provider.map(str::to_string),
            model: event.model.map(str::to_string),
            permission_review: event.permission_review,
            ..HourlyUsage::default()
        });
        total.events += 1;
        if let Some(credits) = event.credits {
            *total.credits.get_or_insert(0.0) += credits;
        }
        if !event.token_usage_available {
            total.unavailable_token_events += 1;
            continue;
        }
        total.conservative_events += u64::from(event.conservative_undercount);
        total.tokens.absorb(&event.tokens);
        let mut add = |cost: fn(&mut HourlyUsage) -> &mut Cost, mode| {
            cost(total).add(event_cost_nanos(&event, mode));
        };
        add(|total| &mut total.source_cost, CostMode::Source);
        add(|total| &mut total.auto_cost, CostMode::Auto);
        add(|total| &mut total.reprice_cost, CostMode::Reprice);
    }
    visit_cache_waste(rows.iter().map(FactRow::view), |event, waste| {
        if event.timestamp_ms >= since_ms
            && let Some(total) = by_key.get_mut(&key(event))
        {
            total.cache_waste.absorb(&waste);
        }
    });
    totals.extend(by_key.into_values());
}

/// The totals `query` asks about, with the name of their source.
fn matching<'a>(
    query: &'a UsageQuery,
    totals: &'a [HourlyUsage],
) -> impl Iterator<Item = (&'static str, &'a HourlyUsage)> {
    let mut plan = FilterPlan::new(query);
    totals.iter().filter_map(move |total| {
        // A newer machine may know sources that this one does not.
        let (filter, _) = SCANNERS
            .iter()
            .find(|(filter, _)| filter.as_str() == total.source)?;
        let wanted = query.source.is_none_or(|source| source == *filter)
            && query.since_ms.is_none_or(|since| total.hour_ms >= since)
            && query.until_ms.is_none_or(|until| total.hour_ms < until)
            && plan.matches(FilterFields {
                source: filter.as_str(),
                permission_review: total.permission_review,
                project: total.project.as_deref(),
                session_id: total.session_id.as_deref(),
            });
        wanted.then_some((filter.as_str(), total))
    })
}

pub(super) fn points<'a>(
    query: &'a UsageQuery,
    totals: &'a [HourlyUsage],
) -> impl Iterator<Item = UsageActivityPoint> + 'a {
    matching(query, totals).map(|(source, total)| UsageActivityPoint {
        source,
        timestamp_ms: total.hour_ms,
        total_tokens: total.tokens.total(),
    })
}

/// What [`super::scan_usage`] reports. Each of its events is one hour's total.
pub(super) fn report(query: &UsageQuery, totals: &[HourlyUsage]) -> UsageReport {
    let mut report = UsageReport {
        authority: "local_log",
        cost_mode: query.cost_mode,
        price_catalog: PRICE_CATALOG_ID,
        ..UsageReport::default()
    };
    let mut by_source: BTreeMap<&str, UsageSummary> = BTreeMap::new();
    for (source, total) in matching(query, totals) {
        let row = by_source.entry(source).or_insert_with(|| UsageSummary {
            source: source.to_string(),
            ..UsageSummary::default()
        });
        row.add(total, query.cost_mode);
        report.conservative_events += total.conservative_events;
        if total.model.is_none() {
            report.unknown_model_events += total.events - total.unavailable_token_events;
        }
        if query.include_events {
            report.details.push(total.as_event(source));
        }
    }
    for row in by_source.values() {
        report.events += row.events;
        report.total_tokens = report.total_tokens.saturating_add(row.total_tokens);
        report.unavailable_token_events += row.unavailable_token_events;
        report.known_cost_usd += row.known_cost_usd;
        report.priced_events += row.priced_events;
        report.unpriced_events += row.unpriced_events;
        report.cache_waste.absorb(&row.cache_waste);
        if let Some(credits) = row.credits {
            *report.credits.get_or_insert(0.0) += credits;
        }
    }
    report.details.sort_by_key(|event| event.timestamp_ms);
    report.by_source = by_source.into_values().collect();
    report
}

impl UsageSummary {
    fn add(&mut self, total: &HourlyUsage, mode: CostMode) {
        let cost = match mode {
            CostMode::Source => total.source_cost,
            CostMode::Auto => total.auto_cost,
            CostMode::Reprice => total.reprice_cost,
        };
        let tokens = &total.tokens;
        self.events += total.events;
        self.unavailable_token_events += total.unavailable_token_events;
        self.uncached_input = self.uncached_input.saturating_add(tokens.uncached_input);
        self.cache_read = self.cache_read.saturating_add(tokens.cache_read);
        self.cache_write = self.cache_write.saturating_add(tokens.cache_write);
        self.output = self.output.saturating_add(tokens.output);
        self.reasoning = self.reasoning.saturating_add(tokens.reasoning);
        self.total_tokens = self.total_tokens.saturating_add(tokens.total());
        self.known_cost_usd += cost.nanos as f64 / 1_000_000_000.0;
        self.priced_events += cost.events;
        self.unpriced_events +=
            (total.events - total.unavailable_token_events).saturating_sub(cost.events);
        self.cache_waste.absorb(&total.cache_waste);
        if let Some(credits) = total.credits {
            *self.credits.get_or_insert(0.0) += credits;
        }
    }
}

impl HourlyUsage {
    fn as_event(&self, source: &'static str) -> UsageEvent {
        UsageEvent {
            source,
            source_path: Arc::from(self.path.as_str()),
            source_record_id: None,
            session_id: self.session_id.clone(),
            request_id: None,
            message_id: None,
            timestamp_ms: self.hour_ms,
            project: self.project.clone(),
            provider: self.provider.clone(),
            model: self.model.clone(),
            tokens: self.tokens.clone(),
            credits: self.credits,
            token_usage_available: self.events > self.unavailable_token_events,
            source_cost_usd: (self.source_cost.events > 0)
                .then_some(self.source_cost.nanos as f64 / 1_000_000_000.0),
            cost_authoritative: false,
            dedupe_confidence: "exact",
            conservative_undercount: self.conservative_events > 0,
            cache_chain_excluded: true,
            sidechain: false,
            permission_review: self.permission_review,
            source_order: 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::cache::UsageCache;
    use super::super::facts::scan_usage_from_facts;
    use super::super::{cache_event, snapshot::sort_usage_events};
    use super::*;

    /// Reports over the totals of any split of history match one over the single requests.
    #[test]
    fn hourly_totals_report_what_the_requests_do() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("usage-cache.sqlite3");
        let mut cache = UsageCache::open(&path).unwrap();
        let mut events = Vec::new();
        for index in 0..720_u64 {
            // Two files take turns, ten minutes apart. Prompts cross the size where prices rise.
            let prompt = 30_000 + (index % 7) * 20_000;
            let read = if index % 5 == 0 { 0 } else { prompt };
            let model = if index % 50 < 9 {
                "claude-sonnet-4-6"
            } else {
                "claude-haiku-5-5"
            };
            let mut event = cache_event("s", index * 10 * 60_000, model, 100, read, prompt - read);
            event.session_id = (index % 13 != 0).then(|| format!("session-{}", index % 2));
            event.source_path = Arc::from(format!("{}.jsonl", index % 2));
            if index % 31 == 0 {
                // Permission reviews are sessions of their own.
                event.permission_review = true;
                event.session_id = Some("review".into());
                event.source_path = Arc::from("review.jsonl");
            }
            event.project = Some(format!("/work/{}", index % 2));
            event.source_cost_usd = (index % 4 == 0).then_some(0.25);
            event.model = event.model.filter(|_| index % 17 != 0);
            event.credits = (index % 6 == 0).then_some(1.5);
            event.token_usage_available = index % 19 != 0;
            event.conservative_undercount = index % 23 == 0;
            event.sidechain = index % 29 == 0;
            events.push(event);
        }
        sort_usage_events(&mut events);
        cache
            .replace_partition_facts(SourceFilter::Claude, &events, &[], &[])
            .unwrap();
        for event in &mut events {
            event.source = "opencode";
        }
        cache
            .replace_partition_facts(SourceFilter::Opencode, &events, &[], &[])
            .unwrap();

        let day = 24 * HOUR_MS;
        let mut totals = Vec::new();
        for start in (0..5 * day).step_by(day as usize) {
            totals.extend(measure(&path, start, start + day).unwrap());
        }
        let requests = 2 * events.len();
        assert!(totals.len() < requests * 2 / 3, "{} totals", totals.len());
        // They travel as JSON.
        let json = serde_json::to_string(&totals).unwrap();
        let totals: Vec<HourlyUsage> = serde_json::from_str(&json).unwrap();

        let everything = UsageQuery::default();
        let queries = [
            everything.clone(),
            UsageQuery {
                cost_mode: CostMode::Source,
                include_reviews: true,
                ..everything.clone()
            },
            UsageQuery {
                cost_mode: CostMode::Reprice,
                source: Some(SourceFilter::Opencode),
                ..everything.clone()
            },
        ];
        for query in &queries {
            let mut expected = scan_usage_from_facts(query, &path, &[]).unwrap();
            let mut found = report(query, &totals);
            // Adding up in another order rounds differently.
            for report in [&mut expected, &mut found] {
                let round = |usd: &mut f64| *usd = (*usd * 1e6).round();
                round(&mut report.known_cost_usd);
                round(&mut report.cache_waste.missed_cost_usd);
                for row in &mut report.by_source {
                    round(&mut row.known_cost_usd);
                    round(&mut row.cache_waste.missed_cost_usd);
                }
            }
            assert!(expected.cache_waste.miss_count > 0 && expected.unpriced_events > 0);
            assert_eq!(
                serde_json::to_value(&found).unwrap(),
                serde_json::to_value(&expected).unwrap()
            );
        }

        let some = UsageQuery {
            project: Some("/work/1".into()),
            session_keys: Some([("claude".to_string(), "session-1".to_string())].into()),
            since_ms: Some(day),
            until_ms: Some(3 * day),
            ..everything
        };
        let expected = scan_usage_from_facts(&some, &path, &[]).unwrap();
        let found = report(&some, &totals);
        assert!(expected.events > 0);
        assert_eq!(
            (found.events, found.total_tokens, found.priced_events),
            (
                expected.events,
                expected.total_tokens,
                expected.priced_events
            )
        );
        let charted: u64 = points(&some, &totals).map(|point| point.total_tokens).sum();
        assert_eq!(charted, expected.total_tokens);
    }
}
