//! Run many seeds: `cargo run --release -p mailtide-sim --example campaign -- FROM TO STEPS`.

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let from: u64 = args.get(1).and_then(|a| a.parse().ok()).unwrap_or(0);
    let to: u64 = args.get(2).and_then(|a| a.parse().ok()).unwrap_or(1_000);
    let steps: u64 = args.get(3).and_then(|a| a.parse().ok()).unwrap_or(1_000);
    let mut failed = 0;
    let mut totals = mailtide_sim::Stats::default();
    for seed in from..to {
        let result = mailtide_sim::run(seed, steps);
        totals.commits += result.stats.commits;
        totals.rebuilds += result.stats.rebuilds;
        totals.expiries += result.stats.expiries;
        totals.user_ops += result.stats.user_ops;
        totals.rejections += result.stats.rejections;
        totals.messages += result.stats.messages;
        totals.threads += result.stats.threads;
        totals.deliveries += result.stats.deliveries;
        totals.label_edits += result.stats.label_edits;
        totals.label_writes_recorded += result.stats.label_writes_recorded;
        totals.label_writes_lost += result.stats.label_writes_lost;
        totals.quiet_label_deletes += result.stats.quiet_label_deletes;
        totals.refused_deliveries += result.stats.refused_deliveries;
        totals.bad_listings += result.stats.bad_listings;
        totals.fenced_listings += result.stats.fenced_listings;
        totals.forgotten_deletions += result.stats.forgotten_deletions;
        totals.label_listings += result.stats.label_listings;
        totals.label_proofs += result.stats.label_proofs;
        totals.label_proof_missing += result.stats.label_proof_missing;
        totals.label_proof_live += result.stats.label_proof_live;
        totals.opens += result.stats.opens;
        totals.raised += result.stats.raised;
        totals.draft_writes += result.stats.draft_writes;
        totals.drafts_sent += result.stats.drafts_sent;
        totals.feed_pages_split += result.stats.feed_pages_split;
        totals.compactions += result.stats.compactions;
        totals.compacted += result.stats.compacted;
        totals.consumers_cut_off += result.stats.consumers_cut_off;
        totals.facts_refreshed += result.stats.facts_refreshed;
        totals.purges += result.stats.purges;
        totals.purge_deletes += result.stats.purge_deletes;
        totals.purged += result.stats.purged;
        totals.purge_batches += result.stats.purge_batches;
        totals.purge_restores_between_requests += result.stats.purge_restores_between_requests;
        totals.purge_token_failures += result.stats.purge_token_failures;
        totals.purge_release_failures += result.stats.purge_release_failures;
        totals.purge_partial_refusals += result.stats.purge_partial_refusals;
        totals.purge_late_confirmations += result.stats.purge_late_confirmations;
        totals.raw_submissions_admitted += result.stats.raw_submissions_admitted;
        totals.raw_sends += result.stats.raw_sends;
        totals.raw_not_sent += result.stats.raw_not_sent;
        totals.raw_lost_answers += result.stats.raw_lost_answers;
        totals.raw_refusals += result.stats.raw_refusals;
        totals.raw_token_conflicts += result.stats.raw_token_conflicts;
        totals.raw_submissions_canceled += result.stats.raw_submissions_canceled;
        totals.raw_pruned += result.stats.raw_pruned;
        totals.raw_prune_deferrals += result.stats.raw_prune_deferrals;
        totals.request_deferrals += result.stats.request_deferrals;
        totals.project_rate_limits += result.stats.project_rate_limits;
        totals.bandwidth_limits += result.stats.bandwidth_limits;
        totals.empty_history_pages += result.stats.empty_history_pages;
        totals.shared_history_id_records += result.stats.shared_history_id_records;
        totals.audit_faults += result.stats.audit_faults;
        totals.audit_malformed_pages += result.stats.audit_malformed_pages;
        totals.audit_reconcile_races += result.stats.audit_reconcile_races;
        if !result.passed() {
            failed += 1;
            println!(
                "FAIL seed {seed}: {:?} {:?}",
                result.convergence,
                result.violations.first()
            );
        }
    }
    println!("seeds {from}..{to} x {steps} steps: {failed} failed; totals {totals:?}");
    if failed > 0 {
        std::process::exit(1);
    }
}
