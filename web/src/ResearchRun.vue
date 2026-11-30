<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref, watch } from 'vue'
import { ApiError, businessError, money, utc } from './model'
import { label, type Handoff, type Report, type RequestJSON } from './research'
import ResearchEvidence from './ResearchEvidence.vue'
const props = defineProps<{
  id: string
  request: RequestJSON
  refresh: number
  observed: number
  now: number
  blocked: boolean
}>()
const emit = defineEmits<{
  openCard: [id: string]
  orders: []
  status: [id: string, state: string]
}>()
const path = '/api/operator/research-runs/' + encodeURIComponent(props.id)
const report = ref<Report>(),
  handoff = ref<Handoff>(),
  amount = ref(''),
  streamState = ref(''),
  reportError = ref(''),
  linkError = ref(''),
  actionError = ref('')
const checked = ref(false),
  busy = ref(false)
let live = true,
  loading = false,
  queued = false,
  sequence = 0,
  source: EventSource | undefined,
  timer: ReturnType<typeof setTimeout> | undefined
const issues = (err: unknown) =>
  err instanceof ApiError ? businessError(err.code) : '连接中断，请刷新以读取已保存的状态。'
const latestCalls = computed(() =>
  Object.fromEntries((report.value?.calls ?? []).map((c) => [c.actor, c])),
)
const gaps = computed(() =>
  [
    ...(report.value?.synthesis?.missing ?? []),
    ...(report.value?.synthesis?.optional_missing ?? []),
  ].map((g) => g.split('/').map(label).join(' · ')),
)
const canPrepare = computed(
  () =>
    report.value?.synthesis?.eligible_for_proposal_precheck &&
    checked.value &&
    !handoff.value &&
    !reportError.value &&
    !linkError.value,
)
const terminalDecision = computed(
  () =>
    handoff.value &&
    (handoff.value.proposal_state !== 'PENDING_APPROVAL' || props.now >= handoff.value.expires_at),
)
function stopStream() {
  source?.close()
  source = undefined
  streamState.value = ''
}
function schedule() {
  if (!live || timer !== undefined) return
  timer = setTimeout(() => {
    timer = undefined
    void readReport()
  }, 60)
}
function connect(cursor: number) {
  if (source) return
  streamState.value = '正在连接'
  const s = new EventSource(path + '/events?after=' + cursor)
  source = s
  s.onopen = () => {
    streamState.value = '实时连接'
    schedule()
  }
  s.onerror = () => {
    streamState.value = '连接中断，正在续传'
    schedule()
  }
  for (const kind of [
    'started',
    'snapshot',
    'reserved',
    'settled',
    'branch',
    'cancel_requested',
    'finished',
  ]) {
    s.addEventListener(kind, schedule)
  }
}
async function readReport() {
  if (loading) {
    queued = true
    return
  }
  loading = true
  try {
    const data = await props.request<Report>(path)
    if (!live) return
    report.value = data
    emit('status', props.id, data.status)
    reportError.value = ''
    if (data.status === 'RUNNING') connect(data.event_cursor)
    else stopStream()
  } catch (e) {
    if (live) {
      reportError.value = issues(e)
      if (e instanceof ApiError && (e.status === 404 || e.status === 401)) {
        report.value = undefined
        stopStream()
      }
    }
  } finally {
    loading = false
    if (queued) {
      queued = false
      schedule()
    }
  }
}
async function readLink() {
  const n = ++sequence
  try {
    const data = await props.request<Handoff>(path + '/proposal')
    if (live && n === sequence) {
      handoff.value = data
      checked.value = true
      linkError.value = ''
    }
  } catch (e) {
    if (!live || n !== sequence) return
    if (e instanceof ApiError && e.status === 404 && e.code === 'SNAPSHOT_MISSING') {
      handoff.value = undefined
      checked.value = true
      linkError.value = ''
    } else {
      checked.value = false
      linkError.value = issues(e)
    }
  }
}
async function action(prepare: boolean) {
  if (busy.value || props.blocked) return
  const ref = handoff.value?.current_proposal
  if (prepare ? !canPrepare.value : !ref) return
  busy.value = true
  actionError.value = ''
  try {
    const v = prepare
      ? await props.request<Handoff>(path + '/proposal', { quote_amount_usdt: amount.value })
      : await props.request<Handoff>('/api/proposals/' + ref!.proposal_id + '/research-resume', {
          version: ref!.version,
        })
    if (live) {
      sequence++
      handoff.value = v
      checked.value = true
      linkError.value = ''
      if (prepare) emit('openCard', v.current_proposal.proposal_id)
    }
  } catch (e) {
    if (live) {
      actionError.value = issues(e)
      await Promise.all([readLink(), readReport()])
    }
  } finally {
    busy.value = false
  }
}
watch(
  () => props.observed,
  () => {
    if (
      !busy.value &&
      (!checked.value || handoff.value || report.value?.synthesis?.eligible_for_proposal_precheck)
    )
      void readLink()
  },
)
watch(
  () => props.refresh,
  () => {
    void readReport()
    void readLink()
  },
)
function online() {
  void readReport()
  void readLink()
}
onMounted(() => {
  window.addEventListener('online', online)
  void readReport()
  void readLink()
})
onUnmounted(() => {
  window.removeEventListener('online', online)
  live = false
  stopStream()
  clearTimeout(timer)
})
</script>
<template>
  <article class="study-detail">
    <section class="panel study-head">
      <div class="panel-head">
        <h2>{{ id }}</h2>
        <span v-if="streamState" role="status" class="live-state">{{ streamState }}</span>
      </div>
      <p v-if="reportError" role="alert" class="error">{{ reportError }}</p>
      <p v-if="!report && !reportError">正在读取研究…</p>
      <template v-if="report">
        <div class="study-status">
          <b>{{ report.spec.bindings.symbol }}</b
          ><span class="pill">{{ label(report.status) }}</span
          ><span>{{ label(report.report_status) }}</span>
        </div>
        <p>
          <template v-if="!report.issues?.some((i) => i.code === 'RESEARCH_BINDING_MISMATCH')"
            >研究数据截至 {{ utc(report.spec.bindings.as_of) }}</template
          ><template v-else>研究时点待核验</template> · 事件 #{{ report.event_cursor }}
        </p>
        <div class="usage">
          <span
            >模型 <b>{{ report.totals.model_calls }}</b> 次</span
          ><span
            >工具 <b>{{ report.totals.tool_calls }}</b> 次</span
          ><span
            ><b>{{ money(String(report.totals.accounted_tokens)) }}</b> Token</span
          ><span
            >演示费用 <b>{{ money(String(report.totals.accounted_cost_nusd)) }}</b> 纳美元</span
          >
        </div>
        <p v-if="report.reason" class="warn">{{ label(report.reason) }}</p>
        <p v-for="i in report.issues" :key="i.code" class="warn">{{ i.code }}</p>
      </template>
    </section>
    <template v-if="report">
      <section class="panel" v-if="report.synthesis || report.decision">
        <div class="panel-head">
          <h2>{{ report.status === 'RUNNING' ? '研究进度' : '研究结论' }}</h2>
          <span v-if="report.decision" class="pill">{{ label(report.decision.action) }}</span>
        </div>
        <p v-if="report.synthesis">
          <strong>{{ label(report.synthesis.eligibility_reason) }}</strong>
        </p>
        <p v-if="report.decision">{{ report.decision.summary }}</p>
        <ul v-if="report.synthesis?.disagreement?.length" aria-label="分歧">
          <li v-for="v in report.synthesis.disagreement" :key="v.actor">
            {{ label(v.actor) }} · {{ label(v.action) }} — {{ v.summary }}
          </li>
        </ul>
        <p v-if="gaps.length" class="study-gaps"><b>待补依据</b> {{ gaps.join('、') }}</p>
      </section>
      <div v-if="report.branches?.length" class="branches">
        <section class="panel branch" v-for="b in report.branches" :key="b.actor">
          <div class="panel-head">
            <h3>{{ label(b.actor) }}</h3>
            <span>{{ label(b.status) }}</span>
          </div>
          <p v-if="b.status === 'RUNNING' && latestCalls[b.actor]" class="branch-activity">
            {{
              latestCalls[b.actor].kind === 'model' ? '模型调用' : label(latestCalls[b.actor].name)
            }}
            · {{ label(latestCalls[b.actor].status) }}
          </p>
          <template v-if="b.decision"
            ><strong>{{ label(b.decision.action) }}</strong>
            <p>{{ b.decision.summary }}</p>
            <p v-for="f in b.decision.numeric_claims" :key="f.tool_call_id + f.field">
              {{ label(f.field) }} {{ f.value }} {{ f.unit }} · {{ f.tool_call_id }}
            </p></template
          >
          <p
            v-for="m in [
              ...new Set([
                ...(b.missing ?? []),
                ...(b.warnings ?? []),
                ...(b.optional_missing ?? []),
                ...(b.issues ?? []).map((i) => i.code),
              ]),
            ]"
            :key="m"
            class="warn"
          >
            {{ m.split('/').map(label).join(' · ') }}
          </p>
          <ResearchEvidence :observations="b.observations" :citations="b.verified_citations" />
        </section>
      </div>
      <section
        v-if="report.observations?.length || report.verified_citations?.length"
        class="panel"
      >
        <h2>{{ report.branches?.length ? '共享研究证据' : '研究证据' }}</h2>
        <ResearchEvidence
          :observations="report.observations"
          :citations="report.branches?.length ? [] : report.verified_citations"
        />
      </section>
      <details class="panel" v-if="report.calls?.length">
        <summary>调用明细（{{ report.calls.length }}）</summary>
        <div class="fact" v-for="c in report.calls" :key="c.id">
          <span>#{{ c.id }} · {{ label(c.actor) }} · {{ label(c.name) }}</span
          ><b>{{ label(c.status) }}</b
          ><small v-if="c.reason">{{ c.reason }}</small>
        </div>
      </details>
    </template>
    <section v-if="handoff || canPrepare || linkError || actionError" class="panel study-approval">
      <h2>关联审批</h2>
      <p v-if="linkError || actionError" role="alert" class="error">
        {{ actionError || linkError }}
      </p>
      <form v-if="canPrepare" class="study-search" @submit.prevent="action(true)">
        <label for="study-amount">拟议金额 (USDT)</label>
        <div>
          <input id="study-amount" required inputmode="decimal" v-model="amount" /><button
            class="primary"
            :disabled="busy || blocked"
          >
            生成确认卡
          </button>
        </div>
      </form>
      <template v-if="handoff"
        ><dl>
          <dt>研究恢复</dt>
          <dd>{{ label(handoff.research_state) }}</dd>
          <dt>业务审批</dt>
          <dd>{{ label(handoff.proposal_state) }} · v{{ handoff.current_proposal.version }}</dd>
          <dt>最初展示</dt>
          <dd>
            v{{ handoff.initial_proposal.version }}
            <span class="hash">{{ handoff.initial_proposal.payload_hash }}</span>
          </dd>
          <template v-if="handoff.resolved_proposal"
            ><dt>已读取决定</dt>
            <dd>
              {{ label(handoff.resolution!) }} · v{{ handoff.resolved_proposal.version }}
              <span class="hash">{{ handoff.resolved_proposal.payload_hash }}</span>
            </dd></template
          >
          <template v-if="handoff.intent"
            ><dt>订单意图 #{{ handoff.intent.intent_id }}</dt>
            <dd>
              {{ label(handoff.intent.state) }} <code>{{ handoff.intent.state }}</code>
            </dd></template
          >
        </dl>
        <p v-if="handoff.intent?.state === 'SUBMISSION_UNKNOWN'" class="message warn">
          交易所提交结果待核对，额度预留仍有效。
        </p>
        <div class="actions">
          <button @click="emit('openCard', handoff.current_proposal.proposal_id)">
            查看确认卡
          </button>
          <button
            v-if="handoff.research_state === 'WAITING' && terminalDecision"
            :disabled="busy || blocked || !!linkError"
            @click="action(false)"
          >
            读取审批结果</button
          ><button v-if="handoff.intent" @click="emit('orders')">查看订单记录</button>
        </div>
      </template>
    </section>
  </article>
</template>
