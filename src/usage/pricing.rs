//! Bundled model pricing and cache-waste estimation.

use super::compact::UsageEventView;
use super::{CacheWaste, CostMode, TokenBuckets, UsageEventData, UsageReport, UsageSummary};
use genai_prices::{Calculator, PriceRequest, Usage, UsageKey};
use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;
use std::time::{Duration, UNIX_EPOCH};

impl CacheWaste {
    pub(crate) fn absorb(&mut self, other: &CacheWaste) {
        self.missed_tokens = self.missed_tokens.saturating_add(other.missed_tokens);
        self.missed_cost_usd += other.missed_cost_usd;
        self.miss_count += other.miss_count;
        self.idle_misses += other.idle_misses;
        self.model_switch_misses += other.model_switch_misses;
    }
}

/// Prompt-cache TTL: misses after idle gaps at least this long are attributed to expiry.
/// Anthropic's default cache TTL is 5 minutes.
const CACHE_TTL_MS: u64 = 5 * 60 * 1000;

/// Per-request misses at or below this are cache breakpoint granularity noise.
const CACHE_MISS_NOISE_FLOOR_TOKENS: u64 = 1024;

/// The last request seen in a session chain; everything in its prompt should be cached.
struct CacheChainState<'a> {
    prompt_tokens: u64,
    /// (provider, model); a change re-bills the full prompt and is counted as a miss.
    model: (&'a str, &'a str),
    timestamp_ms: u64,
    /// Sticky: some earlier request in this chain reported cache activity. Distinguishes a
    /// total miss on a read-only-reporting provider (OpenAI-style, writes unreported) from
    /// a provider that never reports caching at all.
    reported_cache: bool,
}

/// Total cache waste per source.
pub(crate) fn compute_cache_waste<'a>(
    events: impl IntoIterator<Item = UsageEventView<'a>>,
) -> HashMap<&'static str, CacheWaste> {
    let mut by_source: HashMap<&'static str, CacheWaste> = HashMap::new();
    visit_cache_waste(events, |event, waste| {
        by_source.entry(event.source).or_default().absorb(&waste);
    });
    by_source
}

/// Estimate the cache waste of each request that has any, by chaining each session's requests in order and
/// comparing every request's cache reads against the previous request's prompt.
///
/// This follows pi's cache-stats algorithm (earendil-works/pi, core/cache-stats.ts) with
/// adaptations for reconstructed logs: sidechain requests are excluded (subagents have
/// their own prompt caches), conservatively undercounted events break the chain (their
/// buckets are clamped dedupe deltas, not a real request's shape), and a prompt shrinking
/// below half of its predecessor stands in for the compaction/clear markers the logs don't
/// carry — the context legitimately changed, so the re-billing is not counted as waste.
/// Chains start at the first event a caller passes in, so window filters only undercount at
/// their leading edge.
pub(crate) fn visit_cache_waste<'a>(
    events: impl IntoIterator<Item = UsageEventView<'a>>,
    mut visit: impl FnMut(&UsageEventView<'a>, CacheWaste),
) {
    let mut chains: HashMap<(&'a str, &'a str, &'a str), CacheChainState<'a>> = HashMap::new();
    for event in events {
        if event.sidechain {
            continue;
        }
        let Some(session_id) = event.session_id else {
            continue;
        };
        // A chain is one process's linear request stream, which is the transcript file, not
        // the session: codex spawned/resumed threads share a session id across rollout
        // files, and interleaving them fabricates misses. OpenCode is the exception — it
        // persists one file per message, so there the session is the stream.
        let thread = if event.source == "opencode" {
            ""
        } else {
            event.source_path
        };
        let key = (event.source, session_id, thread);
        if event.cache_chain_excluded {
            chains.remove(&key);
            continue;
        }
        if event.conservative_undercount {
            chains.remove(&key);
            continue;
        }
        let tokens = &event.tokens;
        let prompt_tokens = prompt_tokens(tokens);
        if prompt_tokens == 0 {
            continue;
        }
        let cached = tokens.cache_read.saturating_add(tokens.cache_write);
        let model = (event.provider.unwrap_or(""), event.model.unwrap_or(""));
        let mut reported_cache = cached > 0;
        if let Some(prev) = chains.get(&key) {
            reported_cache |= prev.reported_cache;
            // A current cache write alone doesn't qualify: the chain's first write creates
            // the cache, so the previous prompt could not have been served from it. A read
            // proves a cache already existed (OpenAI-style writes are unreported), as does
            // earlier reported activity.
            if (tokens.cache_read > 0 || prev.reported_cache)
                && prompt_tokens.saturating_mul(2) >= prev.prompt_tokens
            {
                let missed = prev
                    .prompt_tokens
                    .min(prompt_tokens)
                    .saturating_sub(tokens.cache_read);
                if missed > CACHE_MISS_NOISE_FLOOR_TOKENS {
                    let switched = model != prev.model;
                    let idle = event.timestamp_ms.saturating_sub(prev.timestamp_ms) >= CACHE_TTL_MS;
                    let waste = CacheWaste {
                        miss_count: 1,
                        missed_tokens: missed,
                        missed_cost_usd: cache_miss_cost_usd(&event, missed),
                        model_switch_misses: u64::from(switched),
                        idle_misses: u64::from(!switched && idle),
                    };
                    visit(&event, waste);
                }
            }
        }
        chains.insert(
            key,
            CacheChainState {
                prompt_tokens,
                model,
                timestamp_ms: event.timestamp_ms,
                reported_cache,
            },
        );
    }
}

/// Value a miss by repricing the same prompt as a full cache hit. Keeping its length fixed
/// preserves the request's price tier. Allocate the difference across the paid input tokens.
fn cache_miss_cost_usd(event: &UsageEventView<'_>, missed_tokens: u64) -> f64 {
    let paid = event
        .tokens
        .uncached_input
        .saturating_add(event.tokens.cache_write);
    if paid == 0 {
        return 0.0;
    }
    let Some(actual) = catalog_cost(event, &event.tokens) else {
        return 0.0;
    };
    let cached = TokenBuckets::disjoint(0, prompt_tokens(&event.tokens), 0, 0);
    let Some(hit) = catalog_cost(event, &cached) else {
        return 0.0;
    };
    (actual.input_price - hit.input_price).max(0.0) * missed_tokens as f64 / paid as f64
}

pub(crate) const PRICE_CATALOG_ID: &str = "genai-prices-0.2.5";

fn prompt_tokens(tokens: &TokenBuckets) -> u64 {
    tokens
        .uncached_input
        .saturating_add(tokens.cache_read)
        .saturating_add(tokens.cache_write)
}

pub(crate) fn event_cost_nanos<S: std::ops::Deref<Target = str>, P>(
    event: &UsageEventData<S, P>,
    mode: CostMode,
) -> Option<u64> {
    let source = event.source_cost_usd.and_then(usd_to_nanos);
    match mode {
        CostMode::Source => source,
        CostMode::Auto if source.is_some() || event.cost_authoritative => source,
        CostMode::Auto | CostMode::Reprice => calculated_cost_nanos(event),
    }
}

fn usd_to_nanos(usd: f64) -> Option<u64> {
    if usd < 0.0 {
        return None;
    }
    let nanos = (usd * 1_000_000_000.0).round();
    (0.0..u64::MAX as f64)
        .contains(&nanos)
        .then_some(nanos as u64)
}

fn calculated_cost_nanos<S: std::ops::Deref<Target = str>, P>(
    event: &UsageEventData<S, P>,
) -> Option<u64> {
    let price = catalog_cost(event, &event.tokens)?;
    // Memex has token counts, but an aggregate has no reliable request or tool-call count.
    usd_to_nanos(price.input_price + price.output_price)
}

fn catalog_cost<S: std::ops::Deref<Target = str>, P>(
    event: &UsageEventData<S, P>,
    tokens: &TokenBuckets,
) -> Option<TokenCost> {
    let model = event.model.as_deref()?.trim().to_ascii_lowercase();
    let provider = event
        .provider
        .as_deref()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    let provider = match provider.as_str() {
        "" => None,
        "codex" | "openai-codex" => Some("openai"),
        "amazon-bedrock" | "bedrock" => Some("aws"),
        "google-vertex" | "gemini" => Some("google"),
        "xai" => Some("x-ai"),
        id => Some(id),
    };
    let model = match (provider, snapshot_base(&model)) {
        // These earlier Mythos names are aliases of Fable but absent from the Anthropic catalog.
        (None | Some("anthropic"), "claude-mythos-5") => "claude-fable-5",
        (None | Some("anthropic"), "claude-mythos-5-1") => "claude-fable-5-1",
        _ => model.as_str(),
    };

    // The calculator takes inclusive totals. Cache reads/writes are subsets of input,
    // one-hour writes are a subset of writes, and reasoning is a subset of output.
    let prompt = prompt_tokens(tokens);
    // Aggregate rows combine multiple requests. Scale their token mix to a one-token prompt
    // to select base rates, then scale the token charges back to the recorded counts.
    let scale = if event.cache_chain_excluded {
        prompt.max(1) as f64
    } else {
        1.0
    };
    let hour = tokens.cache_write_1h.min(tokens.cache_write);
    let mut usage = Usage::new();
    for (key, count) in [
        (UsageKey::INPUT_TOKENS, prompt),
        (UsageKey::CACHE_READ_TOKENS, tokens.cache_read),
        (UsageKey::CACHE_WRITE_TOKENS, tokens.cache_write),
        (UsageKey::CACHE_WRITE_5M_TOKENS, tokens.cache_write - hour),
        (UsageKey::CACHE_WRITE_1H_TOKENS, hour),
        (UsageKey::OUTPUT_TOKENS, tokens.output),
        (
            UsageKey::OUTPUT_REASONING_TOKENS,
            tokens.reasoning.min(tokens.output),
        ),
    ] {
        if count > 0 {
            usage.insert(key, count as f64 / scale);
        }
    }
    let timestamp = UNIX_EPOCH.checked_add(Duration::from_millis(event.timestamp_ms))?;
    let mut request = PriceRequest::new(model, &usage).with_timestamp(timestamp);
    request.provider_id = provider;
    let price = match genai_prices::calculate(&request) {
        Ok(price) => price,
        // Prefer a snapshot's own rate card when one exists. Some previously supported
        // timestamps have only the base model in this catalog.
        Err(error) if error.kind() == genai_prices::ErrorKind::ModelNotFound => {
            let base = snapshot_base(model);
            if base == model {
                return None;
            }
            request.model = base;
            genai_prices::calculate(&request).ok()?
        }
        Err(_) => return None,
    };
    // The upstream resolver can match provider substrings or borrow another provider's model.
    // An explicit provider in a transcript must own the selected catalog row.
    if provider.is_some_and(|id| id != price.provider_id)
        || !CATALOG_MODELS
            .get(price.provider_id.as_str())?
            .contains(price.model_id.as_str())
        || !supported_model_ref(model, &price.model_id, &price.provider_id)
    {
        return None;
    }
    // A catalog row can exist with an empty price card or prices only for other units.
    // A source-reported zero is authoritative. A missing token rate is not.
    if (prompt > 0 && price.input_price == 0.0) || (tokens.output > 0 && price.output_price == 0.0)
    {
        return None;
    }
    Some(TokenCost {
        input_price: price.input_price * scale,
        output_price: price.output_price * scale,
    })
}

struct TokenCost {
    input_price: f64,
    output_price: f64,
}

fn snapshot_base(model: &str) -> &str {
    for (offset, _) in model.match_indices("-20") {
        let date = &model[offset + 1..];
        let format = match date.len() {
            8 => "%Y%m%d",
            10 => "%Y-%m-%d",
            _ => continue,
        };
        if chrono::NaiveDate::parse_from_str(date, format).is_ok() {
            return &model[..offset];
        }
    }
    model
}

/// Some upstream rules match arbitrary prefixes. Only accept an identifiable model or
/// alias so a future release cannot silently inherit an older sibling's price.
fn supported_model_ref(model: &str, matched: &str, provider: &str) -> bool {
    if model.eq_ignore_ascii_case(matched) {
        return true;
    }
    let base = snapshot_base(model);
    let base = base.strip_suffix("-latest").unwrap_or(base);
    if base == matched {
        return true;
    }
    if provider == "openai" {
        return base.strip_suffix("-codex") == Some(matched)
            || base.strip_suffix("-chat") == Some(matched);
    }
    if provider == "anthropic" {
        return matched.strip_suffix("-0") == Some(base);
    }
    if provider == "aws" {
        let model = model
            .split_once('.')
            .filter(|(prefix, _)| {
                matches!(
                    *prefix,
                    "us" | "eu" | "apac" | "au" | "jp" | "in" | "us-gov"
                )
            })
            .map_or(model, |(_, rest)| rest);
        let matched = matched.strip_prefix("regional.").unwrap_or(matched);
        return model == matched || matched.strip_suffix("-v1:0") == Some(model);
    }
    false
}

static CATALOG_MODELS: LazyLock<HashMap<&str, HashSet<&str>>> = LazyLock::new(|| {
    Calculator::bundled()
        .providers()
        .map(|p| (p.id(), p.models().map(|m| m.id()).collect()))
        .collect()
});

/// Shared per-event totals aggregation so single and merged reports cannot drift.
pub(crate) fn accumulate_usage_event(
    report: &mut UsageReport,
    by_source: &mut HashMap<&'static str, UsageSummary>,
    event: &UsageEventView<'_>,
    cost_mode: CostMode,
) {
    let total = event.tokens.additive_total();
    report.events += 1;
    let row = by_source
        .entry(event.source)
        .or_insert_with(|| UsageSummary {
            source: event.source.to_string(),
            ..UsageSummary::default()
        });
    row.events += 1;
    // Kiro V2 can report both metered credits and token counts for a turn.
    if let Some(credits) = event.credits {
        *report.credits.get_or_insert(0.0) += credits;
        *row.credits.get_or_insert(0.0) += credits;
    }
    if !event.token_usage_available {
        report.unavailable_token_events += 1;
        row.unavailable_token_events += 1;
        return;
    }
    report.total_tokens = report.total_tokens.saturating_add(total);
    report.unknown_model_events += u64::from(event.model.is_none());
    report.conservative_events += u64::from(event.conservative_undercount);
    let cost = event_cost_nanos(event, cost_mode);
    if let Some(cost) = cost {
        report.priced_events += 1;
        report.known_cost_usd += cost as f64 / 1_000_000_000.0;
    } else {
        report.unpriced_events += 1;
    }
    row.uncached_input = row
        .uncached_input
        .saturating_add(event.tokens.uncached_input);
    row.cache_read = row.cache_read.saturating_add(event.tokens.cache_read);
    row.cache_write = row.cache_write.saturating_add(event.tokens.cache_write);
    row.output = row.output.saturating_add(event.tokens.output);
    row.reasoning = row.reasoning.saturating_add(event.tokens.reasoning);
    row.total_tokens = row.total_tokens.saturating_add(total);
    if let Some(cost) = cost {
        row.priced_events += 1;
        row.known_cost_usd += cost as f64 / 1_000_000_000.0;
    } else {
        row.unpriced_events += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::super::cache_event;
    use super::super::compact::UsageAssembly;
    use super::super::{TokenBuckets, UsageEvent};
    use super::*;
    use std::sync::Arc;

    fn waste_for(events: &[UsageEvent]) -> Option<CacheWaste> {
        let assembly = UsageAssembly::new(events.to_vec(), None);
        compute_cache_waste((0..assembly.len()).map(|index| assembly.view(index))).remove("claude")
    }

    #[test]
    fn cache_idle_gap_miss_is_counted_and_attributed() {
        let events = vec![
            cache_event("s", 0, "claude-sonnet-4-6", 0, 0, 100_000),
            cache_event("s", 10 * 60 * 1000, "claude-sonnet-4-6", 0, 0, 100_500),
        ];
        let waste = waste_for(&events).expect("miss counted");
        assert_eq!(waste.miss_count, 1);
        assert_eq!(waste.missed_tokens, 100_000);
        assert_eq!(waste.idle_misses, 1);
        assert_eq!(waste.model_switch_misses, 0);
        // 100k tokens re-billed at the 5m cache-write rate ($3.75/M) vs read ($0.30/M).
        assert!((waste.missed_cost_usd - 0.345).abs() < 1e-9);
    }

    #[test]
    fn cache_warm_hit_is_not_a_miss() {
        let events = vec![
            cache_event("s", 0, "claude-sonnet-4-6", 0, 0, 100_000),
            cache_event("s", 60_000, "claude-sonnet-4-6", 0, 100_000, 500),
        ];
        assert!(waste_for(&events).is_none());
    }

    #[test]
    fn cache_model_switch_miss_is_attributed_to_the_switch() {
        let events = vec![
            cache_event("s", 0, "claude-sonnet-4-6", 0, 0, 100_000),
            cache_event("s", 60_000, "claude-opus-4-8", 0, 0, 100_000),
        ];
        let waste = waste_for(&events).expect("miss counted");
        assert_eq!(waste.miss_count, 1);
        assert_eq!(waste.model_switch_misses, 1);
        assert_eq!(waste.idle_misses, 0);
    }

    #[test]
    fn cache_prompt_shrink_is_treated_as_context_reset() {
        // A prompt below half of its predecessor stands in for compaction/clear: the first
        // post-shrink request is exempt, and the chain rebases onto the shrunk prompt.
        let events = vec![
            cache_event("s", 0, "claude-sonnet-4-6", 0, 0, 100_000),
            cache_event("s", 60_000, "claude-sonnet-4-6", 0, 0, 20_000),
            cache_event("s", 120_000, "claude-sonnet-4-6", 0, 0, 20_500),
        ];
        let waste = waste_for(&events).expect("post-reset miss counted");
        assert_eq!(waste.miss_count, 1);
        assert_eq!(waste.missed_tokens, 20_000);
    }

    #[test]
    fn cache_miss_below_noise_floor_is_ignored() {
        let events = vec![
            cache_event("s", 0, "claude-sonnet-4-6", 0, 0, 10_000),
            cache_event("s", 60_000, "claude-sonnet-4-6", 0, 9_500, 1_000),
        ];
        assert!(waste_for(&events).is_none());
    }

    #[test]
    fn cache_first_write_after_uncached_prompts_is_not_a_miss() {
        // The chain's first cache write creates the cache; the earlier uncached prompt
        // could not have been served from it. Once the chain has reported cache activity,
        // a later write-only turn is a genuine full miss.
        let events = vec![
            cache_event("s", 0, "claude-sonnet-4-6", 50_000, 0, 0),
            cache_event("s", 60_000, "claude-sonnet-4-6", 0, 0, 52_000),
            cache_event("s", 120_000, "claude-sonnet-4-6", 0, 0, 53_000),
        ];
        let waste = waste_for(&events).expect("post-write miss counted");
        assert_eq!(waste.miss_count, 1);
        assert_eq!(waste.missed_tokens, 52_000);
    }

    #[test]
    fn cache_never_reported_provider_is_not_counted() {
        let events = vec![
            cache_event("s", 0, "claude-sonnet-4-6", 50_000, 0, 0),
            cache_event("s", 60_000, "claude-sonnet-4-6", 50_500, 0, 0),
        ];
        assert!(waste_for(&events).is_none());
    }

    #[test]
    fn cache_read_only_provider_total_miss_counts_after_reported_cache() {
        // OpenAI-style: reads reported, writes not. Once cache activity has been seen, a
        // zero-cache request is a total miss.
        let mut first = cache_event("s", 0, "gpt-5.4", 10_000, 40_000, 0);
        first.provider = Some("openai".to_string());
        let mut second = cache_event("s", 60_000, "gpt-5.4", 50_500, 0, 0);
        second.provider = Some("openai".to_string());
        let waste = waste_for(&[first, second]).expect("total miss counted");
        assert_eq!(waste.miss_count, 1);
        assert_eq!(waste.missed_tokens, 50_000);
        // 50k tokens at gpt-5.4 input ($2.50/M) vs cached ($0.25/M).
        assert!((waste.missed_cost_usd - 0.1125).abs() < 1e-9);
    }

    #[test]
    fn cache_sidechain_events_are_excluded_from_chains() {
        let mut sidechain = cache_event("s", 30_000, "claude-sonnet-4-6", 0, 0, 5_000);
        sidechain.sidechain = true;
        let events = vec![
            cache_event("s", 0, "claude-sonnet-4-6", 0, 0, 100_000),
            sidechain,
            cache_event("s", 60_000, "claude-sonnet-4-6", 0, 100_000, 500),
        ];
        assert!(waste_for(&events).is_none());
    }

    #[test]
    fn hermes_aggregate_rows_are_excluded_from_cache_chains() {
        let mut first = cache_event("s", 0, "claude-sonnet-4-6", 0, 0, 100_000);
        first.source = "hermes";
        first.source_path = Arc::from("hermes.db");
        first.cache_chain_excluded = true;
        let mut second = cache_event("s", 60_000, "claude-sonnet-4-6", 0, 0, 100_500);
        second.source = "hermes";
        second.source_path = Arc::from("hermes.db");
        second.cache_chain_excluded = true;
        let assembly = UsageAssembly::new(vec![first, second], None);
        let waste = compute_cache_waste([assembly.view(0), assembly.view(1)]);
        assert!(!waste.contains_key("hermes"));
    }

    #[test]
    fn cache_conservative_events_break_the_chain() {
        // Clamped dedupe deltas do not describe a real request's prompt; neither the
        // conservative event nor its successor may be counted against the chain.
        let mut clamped = cache_event("s", 30_000, "claude-sonnet-4-6", 0, 0, 40_000);
        clamped.conservative_undercount = true;
        let events = vec![
            cache_event("s", 0, "claude-sonnet-4-6", 0, 0, 100_000),
            clamped,
            cache_event("s", 60_000, "claude-sonnet-4-6", 0, 0, 100_500),
        ];
        assert!(waste_for(&events).is_none());
    }

    #[test]
    fn cache_sessions_chain_independently() {
        let events = vec![
            cache_event("a", 0, "claude-sonnet-4-6", 0, 0, 100_000),
            cache_event("b", 60_000, "claude-sonnet-4-6", 0, 0, 100_000),
        ];
        assert!(waste_for(&events).is_none());
    }

    #[test]
    fn cache_parallel_threads_sharing_a_session_chain_per_file() {
        // Codex spawned/resumed threads share a session id across rollout files; comparing
        // across files fabricates misses.
        let mut thread = cache_event("s", 30_000, "claude-sonnet-4-6", 0, 0, 90_000);
        thread.source_path = Arc::from("thread.jsonl");
        let events = vec![
            cache_event("s", 0, "claude-sonnet-4-6", 0, 0, 100_000),
            thread,
            cache_event("s", 60_000, "claude-sonnet-4-6", 0, 100_000, 500),
        ];
        assert!(waste_for(&events).is_none());
    }

    #[test]
    fn cache_opencode_chains_across_per_message_files() {
        let mut first = cache_event("s", 0, "claude-sonnet-4-6", 0, 0, 100_000);
        first.source = "opencode";
        first.source_path = Arc::from("msg-1.json");
        let mut second = cache_event("s", 10 * 60 * 1000, "claude-sonnet-4-6", 0, 0, 100_500);
        second.source = "opencode";
        second.source_path = Arc::from("msg-2.json");
        let assembly = UsageAssembly::new(vec![first, second], None);
        let waste = compute_cache_waste([assembly.view(0), assembly.view(1)])
            .remove("opencode")
            .expect("miss counted");
        assert_eq!(waste.miss_count, 1);
        assert_eq!(waste.idle_misses, 1);
    }

    #[test]
    fn claude_cache_write_durations_get_distinct_rates() {
        let mut tokens = TokenBuckets::disjoint(100, 40, 30, 20);
        tokens.cache_write_1h = 10;
        let event = UsageEvent {
            source: "claude",
            source_path: "x".into(),
            source_record_id: None,
            session_id: None,
            request_id: None,
            message_id: None,
            timestamp_ms: 0,
            project: None,
            provider: Some("anthropic".into()),
            model: Some("claude-sonnet-4-6".into()),
            tokens,
            credits: None,
            token_usage_available: true,
            source_cost_usd: None,
            cost_authoritative: false,
            dedupe_confidence: "exact",
            conservative_undercount: false,
            cache_chain_excluded: false,
            sidechain: false,
            permission_review: false,
            source_order: 0,
        };
        // 100*3 + 40*.3 + 20*3.75 + 10*6 + 20*15 = $0.000747
        assert_eq!(calculated_cost_nanos(&event), Some(747_000));
    }

    #[test]
    fn current_claude_models_are_priced_without_matching_their_predecessors() {
        let cost = |model: &str| {
            let event = UsageEvent {
                source: "claude",
                source_path: "x".into(),
                source_record_id: None,
                session_id: None,
                request_id: None,
                message_id: None,
                timestamp_ms: 0,
                project: None,
                provider: Some("anthropic".into()),
                model: Some(model.into()),
                tokens: TokenBuckets::disjoint(1_000_000, 0, 0, 0),
                credits: None,
                token_usage_available: true,
                source_cost_usd: None,
                cost_authoritative: false,
                dedupe_confidence: "exact",
                conservative_undercount: false,
                cache_chain_excluded: false,
                sidechain: false,
                permission_review: false,
                source_order: 0,
            };
            calculated_cost_nanos(&event)
        };
        // One million uncached input tokens, priced at each model's list input rate.
        assert_eq!(cost("claude-opus-5-5"), Some(4_000_000_000));
        assert_eq!(cost("claude-opus-5"), Some(5_000_000_000));
        assert_eq!(cost("claude-fable-5-2"), Some(8_000_000_000));
        assert_eq!(cost("claude-fable-5-1"), Some(10_000_000_000));
        assert_eq!(cost("claude-mythos-5-2"), Some(8_000_000_000));
        assert_eq!(cost("claude-mythos-5-1"), Some(10_000_000_000));
        assert_eq!(cost("claude-mythos-5"), Some(10_000_000_000));
        assert_eq!(cost("claude-sonnet-5-5"), Some(2_000_000_000));
        // A one-million-token prompt is over Haiku 5.5's 100K threshold: the higher row applies.
        assert_eq!(cost("claude-haiku-5-5"), Some(500_000_000));
    }

    fn anthropic_cost(model: &str, tokens: TokenBuckets) -> Option<u64> {
        let mut event = cache_event("s", 0, model, 0, 0, 0);
        event.tokens = tokens;
        calculated_cost_nanos(&event)
    }

    #[test]
    fn gemini_request_uses_its_prompt_tier_but_aggregate_uses_base_rates() {
        let mut event = cache_event("s", 0, "gemini-2.5-pro", 100_000, 100_000, 0);
        event.provider = Some("google".into());
        event.tokens.output = 10_000;
        assert_eq!(calculated_cost_nanos(&event), Some(237_500_000));
        event.tokens.uncached_input += 1;
        assert_eq!(calculated_cost_nanos(&event), Some(425_002_500));
        event.cache_chain_excluded = true;
        assert_eq!(calculated_cost_nanos(&event), Some(237_501_250));
    }

    #[test]
    fn deepseek_uses_the_transcript_time_for_peak_and_off_peak_prices() {
        // Monday 2026-11-23 at 01:00 UTC, the start of a peak window.
        let mut event = cache_event("s", 1_795_395_600_000, "deepseek-v4-pro", 0, 1_000_000, 0);
        event.provider = Some("deepseek".into());
        event.tokens.output = 1_000_000;
        assert_eq!(calculated_cost_nanos(&event), Some(4_004_000_000));
        event.timestamp_ms -= 1;
        assert_eq!(calculated_cost_nanos(&event), Some(2_002_000_000));
    }

    #[test]
    fn unknown_routes_models_and_missing_token_rates_stay_unpriced() {
        for (provider, model) in [
            ("local", "gemini-2.5-pro"),
            ("local-openai", "gpt-5"),
            ("azure", "claude-fable-5-2"), // upstream can borrow Anthropic's row
            ("google", "gemini-2.5-pro-unreleased"),
            ("cerebras", "qwen-3-coder-480b"), // listed with an empty price card
        ] {
            let mut event = cache_event("s", 0, model, 1_000, 0, 0);
            event.provider = Some(provider.into());
            assert_eq!(calculated_cost_nanos(&event), None, "{provider}/{model}");
        }
    }

    #[test]
    fn bedrock_uses_the_regional_price_for_its_inference_profile() {
        let mut event = cache_event("s", 0, "us.anthropic.claude-sonnet-4-6", 1_000_000, 0, 0);
        event.provider = Some("amazon-bedrock".into());
        event.tokens.output = 0;
        assert_eq!(calculated_cost_nanos(&event), Some(3_300_000_000));
    }

    #[test]
    fn snapshots_prefer_their_own_row_and_preserve_legacy_aliases() {
        let mut event = cache_event("s", 0, "gpt-4o-2024-05-13", 1_000_000, 0, 0);
        event.tokens.output = 0;
        event.provider = None;
        assert_eq!(calculated_cost_nanos(&event), Some(5_000_000_000));
        event.model = Some("claude-mythos-5-1-20260820".into());
        assert_eq!(calculated_cost_nanos(&event), Some(10_000_000_000));
    }

    #[test]
    fn claude_cache_reads_bill_at_each_models_own_rate() {
        // One million cache-read tokens. Fable/Mythos 5.1 and later read at 0.025x input, Opus
        // and Sonnet 5.5 at 0.05x, everything else at 0.1x.
        let read = |model: &str| anthropic_cost(model, TokenBuckets::disjoint(0, 1_000_000, 0, 0));
        assert_eq!(read("claude-fable-5-2"), Some(200_000_000));
        assert_eq!(read("claude-mythos-5-2"), Some(200_000_000));
        assert_eq!(read("claude-fable-5-1"), Some(250_000_000));
        assert_eq!(read("claude-mythos-5-1"), Some(250_000_000));
        assert_eq!(read("claude-fable-5"), Some(1_000_000_000));
        assert_eq!(read("claude-mythos-5"), Some(1_000_000_000));
        assert_eq!(read("claude-opus-5-5"), Some(200_000_000));
        assert_eq!(read("claude-sonnet-5-5"), Some(100_000_000));
        assert_eq!(read("claude-sonnet-5"), Some(200_000_000));
    }

    #[test]
    fn claude_sonnet_5_5_cache_writes_and_output_bill_at_list_rates() {
        let mut tokens = TokenBuckets::disjoint(0, 0, 3_000_000, 1_000_000);
        tokens.cache_write_1h = 1_000_000;
        // 2M 5m writes at $2.50 + 1M 1h writes at $4 + 1M output at $10.
        assert_eq!(
            anthropic_cost("claude-sonnet-5-5", tokens),
            Some(19_000_000_000)
        );
    }

    #[test]
    fn claude_haiku_5_5_bills_prompts_over_100k_tokens_at_the_long_prompt_rates() {
        // The prompt counts uncached input, cache reads and cache writes; uncached input alone
        // stays far below the threshold on both sides of the boundary.
        let at_threshold = TokenBuckets::disjoint(40_000, 30_000, 30_000, 1_000);
        let over_threshold = TokenBuckets::disjoint(40_001, 30_000, 30_000, 1_000);
        // 40k*$0.10 + 30k*$0.01 + 30k*$0.125 + 1k*$0.50
        assert_eq!(
            anthropic_cost("claude-haiku-5-5", at_threshold),
            Some(8_550_000)
        );
        // The whole request moves to the higher row: 40,001*$0.50 + 30k*$0.05 + 30k*$0.625
        // + 1k*$2.50.
        assert_eq!(
            anthropic_cost("claude-haiku-5-5", over_threshold.clone()),
            Some(42_750_500)
        );

        // An aggregate row sums many requests, so its total prompt says nothing about any one
        // request; it keeps the base rates.
        let mut aggregate = cache_event("s", 0, "claude-haiku-5-5", 0, 0, 0);
        aggregate.tokens = over_threshold;
        aggregate.cache_chain_excluded = true;
        assert_eq!(calculated_cost_nanos(&aggregate), Some(8_550_100));
    }

    #[test]
    fn auto_cost_honors_explicit_zero_source_cost() {
        let event = UsageEvent {
            source: "claude",
            source_path: "x".into(),
            source_record_id: None,
            session_id: None,
            request_id: None,
            message_id: None,
            timestamp_ms: 0,
            project: None,
            provider: Some("anthropic".into()),
            model: Some("claude-sonnet-4-6".into()),
            tokens: TokenBuckets::disjoint(100, 0, 0, 0),
            credits: None,
            token_usage_available: true,
            source_cost_usd: Some(0.0),
            cost_authoritative: false,
            dedupe_confidence: "exact",
            conservative_undercount: false,
            cache_chain_excluded: false,
            sidechain: false,
            permission_review: false,
            source_order: 0,
        };
        assert_eq!(event_cost_nanos(&event, CostMode::Auto), Some(0));
        assert_eq!(event_cost_nanos(&event, CostMode::Reprice), Some(300_000));
    }
}
