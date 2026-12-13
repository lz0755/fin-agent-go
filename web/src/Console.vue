<script setup lang="ts">
import { computed, nextTick, onMounted, onUnmounted, ref, watch } from 'vue'
import { clearPending, matchesReceipt, readPending, sameBinding, savePending, type Pending } from './pending'
import ResearchPanel from './ResearchPanel.vue'
import { runID } from './research'
import {
  ApiError,
  businessError,
  money,
  stateLabel,
  utc,
  type Board,
  type Card,
  type Order,
  type Params,
  type Receipt,
  type Review,
  type Session,
} from './model'

type Page = 'research' | 'overview' | 'proposals' | 'orders' | 'risk'
type Confirm = { title: string; detail: string; path: string; data: Params }
const nav: { id: Page; label: string; icon: string }[] = [
  { id: 'overview', label: '账户概览', icon: '▦' },
  { id: 'research', label: '研究工作台', icon: '◫' },
  { id: 'proposals', label: '提案审批', icon: '≡' },
  { id: 'orders', label: '订单记录', icon: '⇄' },
  { id: 'risk', label: '风险恢复', icon: '◇' },
]
const session = ref<Session>(),
  board = ref<Board>(),
  card = ref<Card>(),
  review = ref<Review>(),
  dialog = ref<Confirm>()
const confirmBox = ref<HTMLDialogElement>()
watch(dialog, async (value) => {
  await nextTick()
  if (value && !confirmBox.value?.open) confirmBox.value?.showModal()
  if (!value && confirmBox.value?.open) confirmBox.value.close()
})
const page = ref<Page>('overview'),
  token = ref(''),
  busy = ref(false),
  loading = ref(true),
  notice = ref(''),
  error = ref(''),
  amount = ref('')
const reduce = ref(false),
  symbol = ref('BTCUSDT'),
  price = ref(''),
  qty = ref(''),
  now = ref(Date.now())
const last = ref<Pending>()
let operationID = 0
const researchID = ref(''),
  researchRefresh = ref(0)
const currentPage = computed(() => nav.find((n) => n.id === page.value)!.label)
const halted = computed(() => !!board.value?.account.drawdown?.halt_at)
const blocked = computed(
  () => !!board.value?.recovery_required || !!board.value?.account.reset_paused,
)
const positions = computed(() => board.value?.account.valuation.managed ?? [])
const visibleOrders = computed(() => {
  const orders = board.value?.orders
  if (!orders) return []
  const active = orders.active_orders ?? []
  const live = new Set(active.map((order) => order.intent_id))
  return [...active, ...orders.recent_orders.filter((order) => !live.has(order.intent_id))]
})
const staleTerms = computed(() => {
  const p = card.value
  if (!p) return false
  return (
    board.value?.proposals.some(
      (v) =>
        v.proposal_id === p.payload.proposal_id &&
        (v.payload_hash !== p.payload_hash || v.state !== p.state),
    ) ?? false
  )
})
const expired = computed(() => !!card.value && now.value >= card.value.payload.expires_at)
const writable = computed(
  () =>
    !!card.value &&
    card.value.state === 'PENDING_APPROVAL' &&
    !staleTerms.value &&
    !blocked.value &&
    !busy.value,
)
const ttl = computed(() =>
  card.value ? Math.max(0, Math.ceil((card.value.payload.expires_at - now.value) / 1000)) : 0,
)
const cap = computed(
  () => positions.value.find((x) => x.asset === symbol.value.replace('USDT', ''))?.free ?? '0',
)
let poll: ReturnType<typeof setInterval>,
  tick: ReturnType<typeof setInterval>,
  clockOffset = 0,
  sequence = 0

async function api<T>(path: string, body?: object, current = () => true): Promise<T> {
  const requestSession = session.value
  const headers: Record<string, string> = { Accept: 'application/json' }
  if (body) {
    headers['Content-Type'] = 'application/json'
    if (session.value) headers['X-CSRF-Token'] = session.value.csrf_token
  }
  const response = await fetch(path, {
    method: body ? 'POST' : 'GET',
    credentials: 'same-origin',
    cache: 'no-store',
    headers,
    body: body ? JSON.stringify(body) : undefined,
  })
  if (!response.ok) {
    const data = await response.json().catch(() => undefined)
    const code = typeof data?.error === 'string' ? data.error : 'HTTP_' + response.status
    if (
      response.status === 401 &&
      path != '/api/operator/login' &&
      session.value === requestSession && current()
    ) {
      clearSession()
    }
    throw new ApiError(code, response.status, data)
  }
  return await response.json() as T
}
function report(e: unknown) {
  error.value = e instanceof ApiError ? businessError(e.code) : '连接中断。可查询上次操作的回执。'
}
function resetMessages() {
  error.value = ''
  notice.value = ''
}
async function loadBoard() {
  const id = ++sequence
  const active = session.value
  const data = await api<Board>('/api/operator/overview')
  if (id === sequence && session.value && session.value === active) {
    if (!sameBinding(session.value.binding, data.binding)) {
      clearSession()
      throw new ApiError('SESSION_EPOCH_CHANGED', 401)
    }
    board.value = data
    clockOffset = data.server_time - Date.now()
    now.value = Date.now() + clockOffset
  }
}
async function refresh() {
  researchRefresh.value++
  resetMessages()
  try {
    await loadBoard()
  } catch (e) {
    report(e)
  }
}
async function login() {
  if (busy.value) return
  busy.value = true
  resetMessages()
  try {
    session.value = await api<Session>('/api/operator/login', { token: token.value })
    token.value = ''
    restorePending()
    await loadBoard()
  } catch (e) {
    report(e)
  } finally {
    busy.value = false
  }
}
function clearSession() {
  operationID++
  sequence++
  navigation++
  busy.value = false
  session.value = undefined
  board.value = undefined
  card.value = undefined
  review.value = undefined
  dialog.value = undefined
  last.value = undefined
  reduce.value = false
  page.value = 'overview'
  researchID.value = ''
  resetMessages()
}
async function logout() {
  try {
    await api('/api/operator/logout', {})
    clearSession()
    route('overview')
  } catch (e) {
    report(e)
  }
}
function route(next: Page, id = '') {
  history.replaceState(null, '', '#' + next + (id ? '/' + id : ''))
}
function restoreRoute() {
  const [section, id, extra] = location.hash.slice(1).split('/')
  if (extra !== undefined || (id && !runID.test(id))) return
  if (section === 'proposals' && id) {
    void openCard(id)
    return
  }
  if (section === 'research') {
    openResearch(id || '')
    return
  }
  if (nav.some((n) => n.id === section)) navigate(section as Page)
}
function openResearch(id: string) {
  researchID.value = id
  navigate('research')
}
let navigation = 0
function navigate(next: Page) {
  navigation++
  page.value = next
  route(
    next,
    next === 'research'
      ? researchID.value
      : next === 'proposals'
        ? card.value?.payload.proposal_id
        : '',
  )
  resetMessages()
  dialog.value = undefined
  reduce.value = false
}
async function openCard(id: string) {
  const request = ++navigation
  const scope = binding()
  route('proposals', id)
  card.value = undefined
  page.value = 'proposals'
  reduce.value = false
  dialog.value = undefined
  amount.value = ''
  try {
    const selected = await api<Card>('/api/proposals/' + encodeURIComponent(id))
    if (request === navigation && scope === binding() && page.value === 'proposals')
      card.value = selected
  } catch (e) {
    if (request !== navigation || scope !== binding() || page.value !== 'proposals') return
    card.value = undefined
    report(e)
  }
}
function binding() {
  return JSON.stringify(session.value?.binding)
}
function restorePending() {
  restoreRoute()
  last.value = undefined
  try {
    last.value = readPending(binding())
  } catch {
    error.value = '无法读取上次操作，请检查会话存储。'
  }
}
function receiptNotice(r: Receipt) {
  if (r.error) {
    error.value = businessError(r.error)
  } else if (r.intent) {
    notice.value = '意图 ' + r.intent.intent_id + ' · ' + stateLabel(r.intent.state)
  } else if (r.cancel) {
    notice.value = '撤单请求 ' + r.cancel.request_id + ' · ' + stateLabel(r.cancel.cancel_state)
  } else if (r.portfolio_version) {
    notice.value = '已恢复，组合版本 ' + r.portfolio_version
  } else if (r.state) {
    notice.value = stateLabel(r.state)
  }
}
async function write(path: string, data: Params = {}) {
  if (busy.value || !session.value) return
  dialog.value = undefined
  resetMessages()
  const retrying = !!last.value
  const pending = last.value ?? { path, data, key: crypto.randomUUID(), binding: binding() }
  if (pending.path !== path || pending.binding !== binding() ||
      JSON.stringify(pending.data) !== JSON.stringify(data)) {
    error.value = '上次提交的结果尚待核对，请使用原请求键查询或重试。'
    return
  }
  try {
    savePending(pending)
  } catch {
    error.value = '无法安全保存请求键，请检查会话存储后刷新。'
    return
  }
  last.value = pending
  await resolveAction(pending, false, retrying)
}
async function lookup() {
  if (last.value && !busy.value) await resolveAction(last.value, true)
}
async function resolveAction(p: Pending, lookupOnly: boolean, retrying = false) {
  const active = session.value
  if (!active || p.binding !== binding() || busy.value) return
  const id = ++operationID
  const startPage = navigation
  const ownsOperation = () => id === operationID && active === session.value && p.binding === binding()
  const current = () => ownsOperation() && last.value?.key === p.key
  busy.value = true
  resetMessages()
  const prefix = p.path === '/api/account/resume' ? '/api/account/resume/' : '/api/operator/receipts/'
  try {
    let receipt: Receipt
    try {
      receipt = lookupOnly
        ? await api<Receipt>(prefix + p.key, undefined, current)
        : await api<Receipt>(p.path, { ...p.data, request_key: p.key }, current)
    } catch (e) {
      if (!current()) return
      if (!(e instanceof ApiError)) throw e
      if (lookupOnly && e.status === 404) {
        error.value = '尚未查到回执。可用同一请求键重试。'
        return
      }
      // The server returns persisted negative approval decisions with HTTP 409.
      if (!lookupOnly && e.status === 409 && e.body?.request_key && e.body.error) {
        receipt = e.body
      } else {
        // Only a definite rejection of a fresh write can discard its key.
        // A failed retry cannot disprove an earlier commit.
        if (!lookupOnly && !retrying && [400, 403, 404, 409, 415].includes(e.status) &&
            e.body?.error && Object.keys(e.body).length === 1 && /^[A-Z][A-Z_0-9]+$/.test(e.code) &&
            e.code !== 'OBSERVATION_CONFLICT' && clearPending(p)) {
          last.value = undefined
        }
        report(e)
        return
      }
    }
    if (!current()) return
    if (!matchesReceipt(receipt, p, active.binding) || !clearPending(p)) {
      error.value = '结果待核对，回执与本次操作不匹配。请使用原请求键查询。'
      return
    }
    last.value = undefined
    receiptNotice(receipt)
    reduce.value = false
    if (p.path === '/api/account/resume') review.value = undefined
    try {
      await loadBoard()
      if (ownsOperation() && receipt.proposal_id && startPage === navigation && page.value !== 'orders')
        await openCard(receipt.proposal_id)
    } catch (e) {
      if (ownsOperation()) report(e)
    }
  } catch {
    if (current()) error.value = '结果待核对，未取得完整回执。请使用原请求键查询。'
  } finally {
    if (ownsOperation()) busy.value = false
  }
}
function decide(action: 'approve' | 'reject') {
  const c = card.value
  if (!c) return
  dialog.value = {
    title: action === 'approve' ? '确认批准此版本' : '确认拒绝此版本',
    detail:
      c.payload.symbol +
      ' · ' +
      stateLabel(c.payload.side) +
      ' ' +
      c.payload.quantity +
      ' · 限价 ' +
      c.payload.limit_price +
      ' USDT · v' +
      c.payload.version,
    path: '/api/proposals/' + c.payload.proposal_id + '/' + action,
    data: { version: c.payload.version, payload_hash: c.payload_hash },
  }
}
function revise() {
  const c = card.value
  if (c)
    void write('/api/proposals/' + c.payload.proposal_id + '/revisions', {
      version: c.payload.version,
      payload_hash: c.payload_hash,
      quote_amount: amount.value,
    })
}
function openReduce() {
  card.value = undefined
  navigate('proposals')
  reduce.value = true
  price.value = ''
  qty.value = ''
  const held = positions.value.find((p) => ['BTC', 'ETH'].includes(p.asset) && p.free !== '0')
  if (held) symbol.value = held.asset + 'USDT'
}
function canCancel(o: Order) {
  return (
    o.intent_state === 'READY' ||
    (o.intent_state === 'ACKNOWLEDGED' &&
      !!o.external_order_id &&
      ['NEW', 'PENDING_NEW', 'PARTIALLY_FILLED'].includes(o.last_known_order_status ?? '') &&
      ['NONE', 'REJECTED'].includes(o.cancel_state) &&
      o.reserved_amount !== '0')
  )
}
function cancelOrder(o: Order) {
  dialog.value = {
    title: o.intent_state === 'READY' ? '终止未发送意图' : '申请撤销已受理订单',
    detail: '意图 ' + o.intent_id + ' · ' + o.symbol + ' · ' + stateLabel(o.intent_state),
    path: '/api/orders/' + o.intent_id + '/cancel',
    data: { expected_state: o.intent_state },
  }
}
async function reviewRisk() {
  busy.value = true
  resetMessages()
  review.value = undefined
  try {
    review.value = await api<Review>('/api/account/resume/review', {})
  } catch (e) {
    report(e)
  } finally {
    busy.value = false
  }
}
function confirmRisk() {
  const v = review.value
  if (v)
    dialog.value = {
      title: '确认恢复本次熔断',
      detail:
        '账户 ' +
        session.value?.binding.account_id +
        ' · 已复核净值 ' +
        v.facts.managed_nav_usdt +
        ' USDT',
      path: '/api/account/resume',
      data: { review_hash: v.review_hash },
    }
}
onMounted(async () => {
  try {
    session.value = await api<Session>('/api/operator/session')
    restorePending()
    await loadBoard()
  } catch (e) {
    if (!(e instanceof ApiError && e.status === 401)) report(e)
  } finally {
    loading.value = false
  }
  poll = setInterval(() => {
    if (session.value && !busy.value && !document.hidden) void loadBoard().catch(report)
  }, 3500)
  tick = setInterval(() => {
    now.value = Date.now() + clockOffset
  }, 500)
})
onUnmounted(() => {
  clearInterval(poll)
  clearInterval(tick)
})
</script>

<template>
  <div v-if="!session" class="login-shell">
    <div class="login-brand">
      <span class="monogram">FA</span><strong>研盘</strong><span class="product">FIN AGENT</span>
    </div>
    <main class="login-card">
      <span class="mode"><i></i>离线回放</span>
      <h1>登录操作台</h1>
      <p>使用本机配置的操作令牌访问模拟账户。</p>
      <form @submit.prevent="login">
        <label for="token">操作令牌</label
        ><input
          id="token"
          v-model="token"
          type="password"
          autocomplete="current-password"
          required
          autofocus
        /><button class="primary" :disabled="busy || loading">登录</button>
      </form>
      <p v-if="error" role="alert" class="error">{{ error }}</p>
    </main>
  </div>
  <div v-else class="shell">
    <aside class="rail">
      <div class="brand">
        <span class="monogram">FA</span>
        <div><strong>研盘</strong><small>FIN AGENT</small></div>
      </div>
      <nav aria-label="工作台导航">
        <button
          v-for="item in nav"
          :key="item.id"
          :class="{ active: page === item.id }"
          :aria-current="page === item.id ? 'page' : undefined"
          @click="navigate(item.id)"
        >
          <span aria-hidden="true">{{ item.icon }}</span
          >{{ item.label }}
        </button>
      </nav>
      <div class="identity">
        <span class="avatar">{{ session.binding.owner_id.slice(0, 1).toUpperCase() }}</span>
        <div>
          <b>{{ session.binding.owner_id }}</b
          ><button @click="logout">退出登录</button>
        </div>
      </div>
    </aside>
    <main class="main">
      <header class="top">
        <div>
          <span class="mode"><i></i>离线回放</span
          ><span class="account-id"
            >{{ session.binding.account_id }} / 周期 {{ session.binding.account_epoch }}</span
          >
        </div>
        <button class="refresh" @click="refresh" :disabled="busy">↻ 刷新</button>
      </header>
      <div v-if="error" role="alert" class="message error">{{ error }}</div>
      <div v-if="notice" role="status" class="message success">{{ notice }}</div>
      <div v-if="last && !busy" class="message">
        上次提交结果待核对。<button @click="lookup">查询回执</button>
        <button
          @click="
            dialog = {
              title: '重试上次操作',
              detail: '将沿用原始请求键与已确认条款。',
              path: last.path,
              data: last.data,
            }
          "
        >
          使用原键重试
        </button>
      </div>
      <div v-if="board" class="page">
        <div class="title-row">
          <div>
            <h1>{{ currentPage }}</h1>
            <p class="sub">
              账户观察 <time>{{ utc(board.account.snapshot.observed_at) }}</time>
            </p>
          </div>
          <button
            v-if="page === 'overview' || page === 'proposals'"
            class="secondary"
            :disabled="blocked || busy"
            @click="openReduce"
          >
            人工限价减仓
          </button>
        </div>
        <div v-if="blocked" role="alert" class="message warn">
          {{ board.recovery_required ? '备份恢复隔离中' : '账户换期核对中' }}，交易操作暂停。
        </div>
        <div v-if="halted && page !== 'risk'" role="status" class="message warn">
          日内亏损已触发熔断，新增买入暂停。 <button @click="navigate('risk')">查看恢复条件</button>
        </div>
        <template v-if="page === 'overview'">
          <div class="metrics">
            <div class="nav-value">
              <div>受管净值 <span>USDT</span></div>
              <strong>{{ money(board.account.valuation.managed_nav) }}</strong
              ><small>日初基线 {{ money(board.account.baseline?.nav) }} USDT</small>
            </div>
            <div class="stat">
              <span>基线以来盈亏</span><strong>{{ money(board.account.pnl_since_baseline) }}</strong
              ><small>USDT</small>
            </div>
            <button class="stat" @click="navigate('proposals')">
              <span>待审批提案</span><strong>{{ board.pending_count }}</strong
              ><small>查看提案 ↗</small>
            </button>
            <button class="stat" @click="navigate('orders')">
              <span>开放订单</span><strong>{{ board.open_order_count }}</strong
              ><small>查看订单 ↗</small>
            </button>
          </div>
          <section class="panel">
            <div class="panel-head">
              <h2>受管持仓</h2>
              <span>计价货币 USDT</span>
            </div>
            <div class="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>资产</th>
                    <th>可用数量</th>
                    <th>冻结数量</th>
                    <th>估值 (USDT)</th>
                  </tr>
                </thead>
                <tbody>
                  <tr v-for="p in positions" :key="p.asset">
                    <td>
                      <span class="assetmark" aria-hidden="true">{{ p.asset.slice(0, 1) }}</span
                      ><b>{{ p.asset }}</b>
                    </td>
                    <td>{{ money(p.free) }}</td>
                    <td>{{ money(p.locked) }}</td>
                    <td>{{ money(p.value_usdt) }}</td>
                  </tr>
                </tbody>
              </table>
            </div>
          </section>
          <section v-if="board.account.valuation.outside_scope.length" class="panel">
            <div class="panel-head">
              <h2>范围外资产</h2>
              <span>单独列示</span>
            </div>
            <p
              class="inline-assets"
              v-for="p in board.account.valuation.outside_scope"
              :key="p.asset"
            >
              {{ p.asset }} · 可用 {{ p.free }} · 冻结 {{ p.locked }}
            </p>
          </section>
        </template>
        <ResearchPanel
          v-if="page === 'research'"
          :key="binding()"
          :run="researchID"
          :request="api"
          :refresh="researchRefresh"
          :observed="board.server_time"
          :now="now"
          :blocked="blocked || !!last"
          @select="openResearch"
          @open-card="openCard"
          @orders="navigate('orders')"
        />
        <template v-if="page === 'proposals'">
          <div class="workgrid">
            <section class="panel proposals">
              <div class="panel-head">
                <h2>提案列表</h2>
                <button :disabled="busy || blocked" @click="write('/api/proposals/fixed')">
                  载入固定提案
                </button>
              </div>
              <p v-if="!board.proposals.length" class="empty">
                尚无提案。可载入固定回放样例，或从持仓创建减仓提案。
              </p>
              <button
                v-for="p in board.proposals"
                :key="p.proposal_id"
                class="proposal-row"
                :class="{ selected: card?.payload.proposal_id === p.proposal_id && !reduce }"
                @click="openCard(p.proposal_id)"
              >
                <div>
                  <b>{{ p.symbol }}</b
                  ><span class="side">{{ stateLabel(p.side) }}</span>
                </div>
                <span>{{ p.quantity }} · v{{ p.version }}</span
                ><small>{{ stateLabel(p.state) }}</small>
              </button>
            </section>
            <section v-if="reduce" class="panel editor">
              <h2>创建限价减仓提案</h2>
              <form
                @submit.prevent="
                  write('/api/proposals/manual-reduction', {
                    symbol,
                    limit_price: price,
                    quantity: qty,
                  })
                "
              >
                <label
                  >交易对<select v-model="symbol">
                    <option>BTCUSDT</option>
                    <option>ETHUSDT</option>
                  </select></label
                >
                <p class="sub">
                  账户可用 {{ cap }} {{ symbol.replace('USDT', '') }}。预检将扣除待执行预留。
                </p>
                <label>卖出限价 (USDT)<input v-model="price" required inputmode="decimal" /></label
                ><label>卖出数量<input v-model="qty" required inputmode="decimal" /></label
                ><button class="primary" :disabled="busy || blocked">生成减仓提案</button>
              </form>
            </section>
            <section v-else-if="card" class="panel editor">
              <div class="panel-head">
                <h2>提案确认卡</h2>
                <span class="pill">{{ stateLabel(card.state) }}</span>
              </div>
              <div class="card-title">
                <h3>{{ card.payload.symbol }}</h3>
                <span class="side">{{ stateLabel(card.payload.side) }}</span
                ><span class="version">v{{ card.payload.version }}</span>
              </div>
              <dl>
                <dt>账户 / 环境</dt>
                <dd>{{ card.payload.account_id }} / 回放</dd>
                <dt>数量 / 委托类型</dt>
                <dd>{{ card.payload.quantity }} / LIMIT · GTC</dd>
                <dt>限价</dt>
                <dd>{{ card.payload.limit_price }} USDT</dd>
                <dt>名义金额</dt>
                <dd>{{ money(card.preview?.gross_usdt) }} USDT</dd>
                <dt>费用缓冲</dt>
                <dd>{{ money(card.preview?.fee_buffer_usdt) }} USDT</dd>
                <dt>预计最大占用</dt>
                <dd>{{ money(card.preview?.reserve_amount) }} {{ card.preview?.reserve_asset }}</dd>
                <dt>账户数据时间</dt>
                <dd>{{ utc(card.preview?.account_as_of) }}</dd>
                <dt>行情数据时间</dt>
                <dd>{{ utc(card.preview?.quote_as_of) }}</dd>
                <dt>研究数据时间</dt>
                <dd v-if="card.research_run_id">
                  {{ card.research_as_of ? utc(card.research_as_of) : '研究时点待核验' }}
                  <button @click="openResearch(card.research_run_id)">查看关联研究</button>
                </dd>
                <dd v-else>无（人工提案）</dd>
                <dt>到期时间</dt>
                <dd>{{ utc(card.payload.expires_at) }}</dd>
                <dt>有效期</dt>
                <dd>{{ expired ? '已过期' : ttl + ' 秒' }}</dd>
                <dt>版本哈希</dt>
                <dd class="hash">{{ card.payload_hash }}</dd>
              </dl>
              <p class="safety">本版本不自动止损，持仓退出由用户操作。</p>
              <p v-if="card.preview_issue" class="error">{{ businessError(card.preview_issue) }}</p>
              <p v-if="staleTerms" class="warn message">
                提案已有新状态。<button @click="openCard(card.payload.proposal_id)">
                  读取最新版本
                </button>
              </p>
              <template v-if="card.state === 'PENDING_APPROVAL'"
                ><form class="revision" @submit.prevent="revise">
                  <label
                    >修改名义金额 (USDT)<input
                      v-model="amount"
                      required
                      inputmode="decimal" /></label
                  ><button :disabled="!writable || expired">生成新版本</button>
                </form>
                <div class="actions">
                  <button
                    class="primary"
                    :disabled="!writable || expired || !card.preview"
                    @click="decide('approve')"
                  >
                    批准此版本</button
                  ><button :disabled="!writable" @click="decide('reject')">拒绝此版本</button>
                </div></template
              >
            </section>
            <section v-else class="panel empty-card">
              <h2>提案详情</h2>
              <p>选择一笔提案，查看规范化条款和复核依据。</p>
            </section>
          </div>
        </template>
        <section v-if="page === 'orders'" class="panel">
          <div class="panel-head">
            <h2>委托与预留</h2>
            <span>共 {{ board.orders.intent_count }} 笔意图 · 活跃 {{ board.orders.active_orders?.length ?? 0 }} 笔 · 另列最近 100 笔中的历史订单</span>
          </div>
          <p
            v-if="board.orders.unknown_count"
            class="message warn"
          >
            有订单提交结果待核对，共 {{ board.orders.unknown_count }} 笔，预留仍有效。
            <span v-if="board.orders.oldest_unknown_since">
              最长已等待 {{ Math.max(0, Math.floor((now - board.orders.oldest_unknown_since) / 1000)) }} 秒。
            </span>
            <strong v-if="board.orders.manual_review_count">
              {{ board.orders.manual_review_count }} 笔需人工核对，请查看查单与对账记录。
            </strong>
          </p>
          <p v-if="!visibleOrders.length" class="empty">暂无已批准的订单意图。</p>
          <div v-else class="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>意图 / 标的</th>
                  <th>意图 / 交易所</th>
                  <th>委托量 / 已记成交</th>
                  <th>剩余预留</th>
                  <th>撤单状态</th>
                  <th>操作</th>
                </tr>
              </thead>
              <tbody>
                <tr v-for="o in visibleOrders" :key="o.intent_id">
                  <td>
                    <b>#{{ o.intent_id }} {{ o.symbol }}</b
                    ><small>{{ stateLabel(o.side) }} · 限价 {{ o.limit_price }} USDT</small>
                  </td>
                  <td>
                    {{ stateLabel(o.intent_state) }}
                    <strong v-if="o.manual_review_required">需人工核对</strong>
                    <small
                      >{{
                        o.last_known_order_status ? stateLabel(o.last_known_order_status) : '—'
                      }}
                      {{ o.external_order_id ? '· #' + o.external_order_id : '' }}</small
                    >
                  </td>
                  <td>{{ o.quantity }} / {{ o.booked_quantity }}</td>
                  <td>
                    {{ o.reserved_amount }} {{ o.reserved_asset }}
                    <small v-if="o.release_check_id">
                      核对 #{{ o.release_check_id }} · 已释放 {{ o.terminal_released_amount }}
                      {{ o.release_asset }}
                    </small>
                  </td>
                  <td>
                    <span>{{ stateLabel(o.cancel_state) }}</span>
                    <small v-if="o.cancel_request_id">撤单请求 #{{ o.cancel_request_id }}</small>
                  </td>
                  <td>
                    <button v-if="canCancel(o)" :disabled="busy || blocked" @click="cancelOrder(o)">
                      {{ o.intent_state === 'READY' ? '终止待发' : '申请撤单' }}</button
                    ><span v-else>—</span>
                  </td>
                </tr>
              </tbody>
            </table>
          </div>
        </section>
        <section v-if="page === 'risk'" class="panel editor risk-panel">
          <div class="panel-head">
            <h2>日内熔断</h2>
            <span class="pill">{{ halted ? '已熔断' : '正常' }}</span>
          </div>
          <dl>
            <dt>当日基线</dt>
            <dd>{{ money(board.account.baseline?.nav) }} USDT</dd>
            <dt>当前净值</dt>
            <dd>{{ money(board.account.valuation.managed_nav) }} USDT</dd>
            <dt>触发时间</dt>
            <dd>{{ utc(board.account.drawdown?.halt_at) }}</dd>
            <dt>触发净值</dt>
            <dd>{{ money(board.account.drawdown?.halt_nav_usdt) }} USDT</dd>
          </dl>
          <p v-if="halted" class="safety">
            恢复前须核对独立交易所的余额、订单与成交，净值须严格高于当日基线的 95%。
          </p>
          <button v-if="halted" :disabled="busy || blocked" @click="reviewRisk">核对恢复条件</button
          ><template v-if="review && halted"
            ><dl>
              <dt>核对时间</dt>
              <dd>{{ utc(review.checked_at) }}</dd>
              <dt>开放 / 待发卖单</dt>
              <dd>{{ review.facts.open_sells }} / {{ review.facts.ready_sells }}</dd>
              <dt>已记成交</dt>
              <dd>{{ review.facts.booked_fills }}</dd>
              <dt>证据哈希</dt>
              <dd class="hash">{{ review.review_hash }}</dd>
            </dl>
            <button class="primary" :disabled="busy || blocked" @click="confirmRisk">
              恢复增仓资格
            </button></template
          >
        </section>
      </div>
      <p v-else-if="!error" class="empty">正在读取账户…</p>
    </main>
    <dialog
      ref="confirmBox"
      class="confirm"
      aria-labelledby="confirm-title"
      @cancel.prevent="dialog = undefined"
    >
      <section v-if="dialog">
        <h2 id="confirm-title">{{ dialog.title }}</h2>
        <p>{{ dialog.detail }}</p>
        <div class="actions">
          <button autofocus @click="dialog = undefined">返回</button
          ><button class="primary" :disabled="busy" @click="write(dialog.path, dialog.data)">
            确认操作
          </button>
        </div>
      </section>
    </dialog>
  </div>
</template>
