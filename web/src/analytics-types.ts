export interface AnalyticsPoint {
  at: string; available: boolean; hours_observed: number; hours_expected: number;
  enqueued: number | null; completed: number | null; failed: number | null;
  conflicting: number | null; missing_duration: number | null; duration_count: number | null;
  p50_ms: number | null; p95_ms: number | null; p99_ms: number | null;
  failure_fraction: number | null; value: number | null
}
export interface AnalyticsSeries {
  queue: string; from: string; until: string; step: string; metric: string;
  available: boolean; reason?: string; source: string; quantile_method: string;
  points: AnalyticsPoint[]; limitations: string[]
}
export interface AlertRule {
  id: string; name: string; kind: string; queue: string; worker_id: string;
  threshold: number; window_s: number; enabled: boolean; version: number; updated_at: string
}
export interface AlertRecord {
  id: number; rule_id: string; window_start: string; fired_at: string; resolved_at: string | null;
  value: number; rule: AlertRule; delivery: string
}
export interface AlertPage { items: AlertRecord[]; next_before: number | null; consistency: string }
export interface RulePage { items: AlertRule[]; max_rules: number }
export type AnalyticsData = AnalyticsSeries | AlertPage | RulePage
