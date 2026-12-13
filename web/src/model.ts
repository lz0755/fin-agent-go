export class ApiError extends Error {
  constructor(
    readonly code: string,
    readonly status: number,
    readonly body?: Receipt,
  ) {
    super(code)
  }
}

export interface Binding {
  owner_id: string
  account_id: string
  account_epoch: number
  environment: string
}
export interface Session {
  binding: Binding
  csrf_token: string
  expires_at: number
}
export interface Position {
  asset: string
  free: string
  locked: string
  value_usdt?: string
}
export interface Summary {
  proposal_id: string
  version: number
  payload_hash: string
  symbol: string
  side: string
  quantity: string
  limit_price: string
  state: string
  expires_at: number
}
export interface Card {
  research_run_id?: string
  research_as_of?: number
  payload: Binding &
    Omit<Summary, 'state' | 'payload_hash'> & {
      issued_at: number
      order_type: string
      time_in_force: string
    }
  payload_hash: string
  state: string
  preview?: {
    account_as_of: number
    quote_as_of: number
    portfolio_version: number
    gross_usdt: string
    fee_buffer_usdt: string
    reserve_asset: string
    reserve_amount: string
  }
  preview_issue?: string
}
export interface Order {
  intent_id: number
  intent_state: string
  symbol: string
  side: string
  external_order_id?: number
  last_known_order_status?: string
  limit_price: string
  quantity: string
  booked_quantity: string
  reserved_asset?: string
  reserved_amount: string
  release_asset?: string
  terminal_released_amount?: string
  release_check_id?: number
  cancel_request_id?: number
  cancel_state: string
  unknown_since?: number
  manual_review_required?: boolean
}
export interface Board {
  binding: Binding
  proposals: Summary[]
  orders: {
    recent_orders: Order[]
    active_orders: Order[]
    intent_count: number
    unknown_count: number
    oldest_unknown_since?: number
    manual_review_count: number
  }
  pending_count: number
  open_order_count: number
  server_time: number
  recovery_required: boolean
  account: {
    portfolio_version: number
    reset_paused: boolean
    snapshot: { observed_at: number }
    valuation: { managed_nav: string; managed: Position[]; outside_scope: Position[] }
    baseline: { nav: string; start_at: number } | null
    pnl_since_baseline: string | null
    drawdown?: { halt_at?: number; halt_nav_usdt?: string; halt_baseline_nav_usdt?: string }
  }
}
export interface Review {
  review_hash: string
  observed_at: number
  checked_at: number
  facts: {
    managed_nav_usdt: string
    drawdown: { baseline_nav_usdt: string; halt_nav_usdt: string }
    open_sells: number
    ready_sells: number
    closed_orders: number
    booked_fills: number
  }
}
export interface Receipt {
  request_key: string
  action?: string
  proposal_id?: string
  version?: number
  state?: string
  intent?: { intent_id: number; client_order_id: string; state: string }
  cancel?: { request_id: number; intent_id: number; cancel_state: string }
  account_id?: string
  account_epoch?: number
  actor?: string
  review_hash?: string
  halt_at?: number
  observed_at?: number
  checked_at?: number
  portfolio_version?: number
  error?: string
}
export type Params = Record<string, string | number>
export const labels: Record<string, string> = {
  PENDING_APPROVAL: '待审批',
  APPROVED: '已批准',
  REJECTED: '已拒绝',
  INVALIDATED_BY_RESTORE: '备份恢复失效',
  INVALIDATED_BY_RESET: '换期失效',
  READY: '等待发送',
  DISPATCHING: '发送中',
  SUBMISSION_UNKNOWN: '提交待核对',
  ACKNOWLEDGED: '已受理',
  ABORTED: '已终止',
  NEW: '挂单中',
  PENDING_NEW: '待受理',
  PARTIALLY_FILLED: '部分成交',
  FILLED: '全部成交',
  CANCELED: '已撤销',
  EXPIRED: '已过期',
  EXPIRED_IN_MATCH: '撮合时过期',
  REQUESTED: '撤单已申请',
  UNKNOWN: '撤单待核对',
  CONFIRMED: '撤单已确认',
  NONE: '无',
  BUY: '买入',
  SELL: '卖出',
}
export const errors: Record<string, string> = {
  RESEARCH_NOT_FOUND: '当前账户周期中找不到该研究。',
  RESEARCH_PROPOSAL_INELIGIBLE: '研究证据尚不足以生成或确认提案。',
  RESEARCH_CHECKPOINT_INVALID: '研究检查点无法核验，请查看已保存的业务决定。',
  ACCOUNT_PREDATES_QUOTE: '行情已更新，请先取得与报价一致的账户快照。',
  LOGIN_FAILED: '操作令牌无效。',
  SESSION_REQUIRED: '请重新登录。',
  SESSION_EPOCH_CHANGED: '账户已换期，请重新登录后核对当前账户。',
  CSRF_REQUIRED: '会话校验失败，请重新登录。',
  SNAPSHOT_MISSING: '账户或行情数据尚未就绪。',
  SNAPSHOT_CORRUPT: '快照校验失败。',
  OBSERVATION_CONFLICT: '相同请求键已有不同记录，请核对回执。',
  STALE_DATA: '账户或报价已过期，请刷新回放观察。',
  PROPOSAL_VERSION_MISMATCH: '提案版本已改变，请重新查看最新条款。',
  PROPOSAL_EXPIRED: '提案已过期。',
  PROPOSAL_ALREADY_DECIDED: '该提案已有处理结果。',
  DAILY_DRAWDOWN_HALT: '账户已熔断，新增买入暂停。',
  DAILY_BASELINE_REQUIRED: '请先核对并建立当天的基线。',
  RECOVERY_REQUIRED: '备份恢复隔离中。',
  EPOCH_RESET_PAUSED: '账户换期核对中。',
  INVALID_PROPOSAL_TERMS: '限价、数量或金额不符合交易规则。',
  INVALID_MARKET_RULES: '当前市场规则无法接受该提案。',
  INSUFFICIENT_ASSET: '可卖数量不足。',
  BID_ASK_SPREAD: '买卖报价价差超过允许范围。',
  SUBMISSION_UNKNOWN: '账户存在提交结果未明的订单，请先核对。',
  INSUFFICIENT_CASH: '可用资金不足。',
  KNOWN_OPEN_ORDER_REQUIRED: '订单状态已变化，请刷新订单。',
  CANCEL_ALREADY_ACTIVE: '该订单已有撤单请求。',
  DRAWDOWN_STILL_BREACHED: '受管净值仍处在熔断阈值。',
  NO_ACTIVE_DRAWDOWN: '当前没有待恢复的熔断。',
  ACCOUNT_DIFFERENCE: '账户记录与独立交易所不一致。',
  ACCOUNT_NOT_FRESH: '请先刷新账户与行情观察。',
  RESUME_REVIEW_CHANGED: '核对依据已变化，请重新复核。',
  UNRESOLVED_SUBMISSION: '存在未决提交，须先完成对账。',
  CANCEL_UNRESOLVED: '存在未完成的撤单核对。',
  RECONCILIATION_REQUIRED: '请先完成账户和订单核对。',
  LIMIT_PRICE_DEVIATION: '限价与当前报价的偏差超过允许范围。',
  SINGLE_BUY_LIMIT: '本次买入超过单笔额度。',
  SYMBOL_EXPOSURE_LIMIT: '本次买入超过标的敞口上限。',
}
export function stateLabel(s: string) {
  return labels[s] ?? s
}
export function businessError(code: string) {
  return (errors[code] ?? '操作未完成，请核对账户、行情及订单状态。') + '（' + code + '）'
}
export function utc(ms?: number) {
  return ms ? new Date(ms).toISOString().slice(0, 19).replace('T', ' ') + ' UTC' : '—'
}
// Group the server's exact decimal string without converting it to a JS number.
export function money(value: string | null | undefined) {
  if (value == null) return '—'
  const [whole, fraction] = value.split('.')
  return whole.replace(/\B(?=(\d{3})+(?!\d))/g, ',') + (fraction ? '.' + fraction : '')
}
