import type { Binding, Params, Receipt } from './model'

export type Pending = { path: string; data: Params; key: string; binding: string }
const primary = 'fin-pending-action'
const identifier = /^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$/
const positive = (v: unknown) => typeof v === 'number' && Number.isSafeInteger(v) && v > 0
const validID = (v: unknown) => typeof v === 'string' && identifier.test(v)

export function sameBinding(a: Binding, b: Binding) {
  return a.owner_id === b.owner_id && a.account_id === b.account_id &&
    a.account_epoch === b.account_epoch && a.environment === b.environment
}

function operation(path: string) {
  if (path === '/api/account/resume') return { action: 'resume' }
  if (path === '/api/proposals/fixed') return { action: 'fixed' }
  if (path === '/api/proposals/manual-reduction') return { action: 'manual-reduction' }
  const proposal = /^\/api\/proposals\/([a-zA-Z0-9_-]+)\/(approve|reject|revisions)$/.exec(path)
  if (proposal && validID(proposal[1])) {
    return { action: proposal[2] === 'revisions' ? 'revise' : proposal[2], proposal: proposal[1] }
  }
  const cancel = /^\/api\/orders\/([1-9][0-9]*)\/cancel$/.exec(path)
  if (cancel && positive(Number(cancel[1]))) return { action: 'cancel', intent: Number(cancel[1]) }
}

// Keep the original tab key readable across upgrades. A different account or
// epoch gets a separate slot while the original request is still unresolved.
function slot(binding: string) {
  const scoped = primary + ':' + binding
  const raw = sessionStorage.getItem(primary)
  if (sessionStorage.getItem(scoped) || (raw && JSON.parse(raw).binding !== binding)) return scoped
  return primary
}

export function readPending(binding: string): Pending | undefined {
  const raw = sessionStorage.getItem(slot(binding))
  if (!raw) return
  const p = JSON.parse(raw)
  if (p?.binding !== binding || !validID(p.key) || typeof p.path !== 'string' || !operation(p.path) ||
      !p.data || typeof p.data !== 'object' || Array.isArray(p.data)) {
    throw new Error('Invalid pending action')
  }
  return p
}

export function savePending(p: Pending) {
  const old = readPending(p.binding)
  if (old && JSON.stringify(old) !== JSON.stringify(p)) throw new Error('Different pending action')
  sessionStorage.setItem(slot(p.binding), JSON.stringify(p))
}

export function clearPending(p: Pending) {
  const stored = readPending(p.binding)
  if (!stored || JSON.stringify(stored) !== JSON.stringify(p)) return false
  sessionStorage.removeItem(slot(p.binding))
  return true
}

export function matchesReceipt(r: Receipt, p: Pending, scope: Binding): boolean {
  const op = operation(p.path)
  if (!op || !r || r.request_key !== p.key) return false
  if (op.action === 'resume') {
    return r.action === undefined && !r.error && !r.intent && !r.cancel &&
      r.account_id === scope.account_id && r.account_epoch === scope.account_epoch &&
      r.actor === scope.owner_id && !!r.review_hash && r.review_hash === p.data.review_hash &&
      positive(r.portfolio_version) && positive(r.halt_at) && positive(r.observed_at) && positive(r.checked_at)
  }
  if (r.action !== op.action || (op.proposal && r.proposal_id !== op.proposal)) return false
  if (r.error !== undefined) {
    // Earlier negative risk receipts did not include a version.
    return op.action === 'approve' && typeof r.error === 'string' && /^[A-Z][A-Z_0-9]+$/.test(r.error) &&
      (r.version === undefined || r.version === p.data.version) && !r.state && !r.intent && !r.cancel
  }
  if (op.action === 'cancel') {
    if (p.data.expected_state === 'READY') {
      return !r.cancel && r.state === 'ABORTED' && r.intent?.intent_id === op.intent && r.intent?.state === r.state
    }
    return p.data.expected_state === 'ACKNOWLEDGED' && !r.intent && !!r.cancel &&
      positive(r.cancel.request_id) && r.cancel.intent_id === op.intent &&
      r.cancel.cancel_state === r.state && ['REQUESTED','UNKNOWN','REJECTED','CONFIRMED'].includes(r.cancel.cancel_state)
  }
  if (!validID(r.proposal_id) || !positive(r.version) || r.cancel) return false
  switch (op.action) {
    case 'approve':
      return r.version === p.data.version && r.state === 'APPROVED' && !!r.intent &&
        positive(r.intent.intent_id) && validID(r.intent.client_order_id) &&
        ['READY','DISPATCHING','SUBMISSION_UNKNOWN','ACKNOWLEDGED','REJECTED','ABORTED'].includes(r.intent.state)
    case 'reject':
      return r.version === p.data.version && r.state === 'REJECTED' && !r.intent
    case 'revise':
      return r.version === Number(p.data.version) + 1 && r.state === 'PENDING_APPROVAL' && !r.intent
    default:
      return r.version === 1 && r.state === 'PENDING_APPROVAL' && !r.intent
  }
}
