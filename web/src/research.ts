import { stateLabel } from './model'

export type RequestJSON = <T>(path: string, body?: object) => Promise<T>
export type RunSummary = { run_id: string; symbol: string; status: string; started_at: string }
export interface Fact {
  tool_call_id: string
  field: string
  value: string
  unit: string
  subject: string
  observed_at: number
}
export interface Observation {
  tool_call_id: string
  tool: string
  source_id: string
  quality: string
  facts: Fact[]
  warnings?: string[]
  job_id?: string
  compute_run_id?: string
}
export interface Citation {
  evidence_id: string
  receipt_id: string
  snapshot_id: string
  source: string
  source_url: string
  excerpt: string
  time_grade: string
  first_seen_at: number
}
interface Decision {
  action: string
  summary: string
  warnings: string[]
  missing: string[]
  numeric_claims?: Fact[]
}
interface Branch {
  actor: string
  status: string
  reason?: string
  decision: Decision | null
  observations: Observation[]
  verified_citations: Citation[]
  warnings: string[]
  missing: string[]
  optional_missing: string[]
  issues: { code: string }[]
}
export interface Report {
  run_id: string
  status: string
  report_status: string
  reason?: string
  event_cursor: number
  spec: { model: string; bindings: { symbol: string; as_of: number } }
  decision: Decision | null
  branches?: Branch[]
  observations: Observation[]
  verified_citations: Citation[]
  issues: { code: string }[]
  totals: {
    model_calls: number
    tool_calls: number
    accounted_tokens: number
    accounted_cost_nusd: number
  }
  calls: {
    id: number
    actor: string
    kind: string
    name: string
    status: string
    reason?: string
  }[]
  synthesis?: {
    agreed_action?: string
    disagreement: { actor: string; action: string; summary: string }[]
    missing: string[]
    optional_missing: string[]
    eligible_for_proposal_precheck: boolean
    eligibility_reason: string
  }
}
interface Reference {
  proposal_id: string
  version: number
  payload_hash: string
}
export interface Handoff {
  run_id: string
  initial_proposal: Reference
  current_proposal: Reference
  resolved_proposal?: Reference
  expires_at: number
  proposal_state: string
  research_state: string
  resolution?: string
  intent?: { intent_id: number; state: string }
}
export const runID = /^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$/
const names: Record<string, string> = {
  intel: '情报',
  counter: '反方',
  shared: '共享',
  QUEUED: '等待开始',
  PENDING: '等待开始',
  RUNNING: '进行中',
  COMPLETED: '已完成',
  INSUFFICIENT_EVIDENCE: '证据不足',
  FAILED: '失败',
  CANCELLED: '已取消',
  INTERRUPTED: '进程中断',
  TIMED_OUT: '已超时',
  BUDGET_EXHAUSTED: '预算耗尽',
  VERIFIED: '已核验',
  PARTIAL: '部分可用',
  UNVERIFIABLE: '无法核验',
  NO_ACTION: '无行动',
  ELIGIBLE_FOR_PRECHECK: '可进入业务预检',
  BRANCH_DISAGREEMENT: '双方意见有分歧',
  INCOMPLETE_RESEARCH_BRANCHES: '研究尚不完整',
  WAITING: '等待读取决定',
  RESUMED: '已读取决定',
  RESERVED: '执行中',
  OK: '已完成',
  ERROR: '失败',
  'market.get_quote': '报价',
  'market.get_closed_bars': '已收盘 K 线',
  'account.get_snapshot': '账户快照',
  'analysis.compute_indicators': '固定指标',
  'news.search': '新闻检索',
  bid: '买一价',
  ask: '卖一价',
  close: '收盘价',
  rsi_14: 'RSI 14',
  bollinger_upper: '布林上轨',
  bollinger_middle: '布林中轨',
  bollinger_lower: '布林下轨',
  log_return_volatility_20: '20 期对数收益波动率',
  row_count: 'K 线根数',
  RECONSTRUCTED: '事后重建',
  ARCHIVE_BACKED: '有早期档案佐证',
  RECORDED_AT_TIME: '当时录制',
  RUN_RUNNING: '等待研究完成',
  MISSING_SHARED_EVIDENCE: '缺少共同证据',
  EVIDENCE_UNVERIFIABLE: '证据无法核验',
}
export function label(s: string): string {
  if (names[s]) return names[s]
  if (s.startsWith('RUN_')) return label(s.slice(4))
  return stateLabel(s)
}
