<script setup lang="ts">
import { onMounted, onUnmounted, ref, watch } from 'vue'
import { ApiError, businessError, utc } from './model'
import { label, runID, type RequestJSON, type RunSummary } from './research'
import ResearchRun from './ResearchRun.vue'
const props = defineProps<{
  run: string
  request: RequestJSON
  refresh: number
  observed: number
  now: number
  blocked: boolean
}>()
const emit = defineEmits<{ select: [id: string]; openCard: [id: string]; orders: [] }>()
const rows = ref<RunSummary[]>([]),
  query = ref(''),
  issue = ref(''),
  loaded = ref(false)
let sequence = 0
let detailState: { id: string; state: string } | undefined
function align(id: string, state: string) {
  if (id !== props.run) return
  detailState = { id, state }
  const summary = rows.value.find((r) => r.run_id === id)
  if (summary) summary.status = state
}
async function load() {
  const n = ++sequence
  try {
    const data = await props.request<RunSummary[]>('/api/operator/research-runs')
    if (n !== sequence) return
    rows.value = data
    if (detailState && detailState.state !== 'RUNNING') align(detailState.id, detailState.state)
    loaded.value = true
    issue.value = ''
    if (!props.run && data.length) emit('select', data[0].run_id)
  } catch (err) {
    if (n === sequence)
      issue.value = err instanceof ApiError ? businessError(err.code) : '暂时无法读取研究列表。'
  }
}
function find() {
  const id = query.value.trim()
  if (runID.test(id)) {
    query.value = ''
    emit('select', id)
  }
}
watch(() => [props.observed, props.refresh], load)
onMounted(load)
onUnmounted(() => {
  sequence++
})
</script>
<template>
  <div class="study-grid">
    <section class="panel study-list">
      <h2>最近研究</h2>
      <form class="study-search" @submit.prevent="find">
        <label for="run-search">按研究编号查找</label>
        <div>
          <input
            id="run-search"
            v-model="query"
            maxlength="64"
            required
            pattern="[a-zA-Z0-9][a-zA-Z0-9_\-]{0,63}"
          /><button>查看</button>
        </div>
      </form>
      <p v-if="issue" role="alert" class="error">{{ issue }}</p>
      <p v-if="loaded && !rows.length" class="empty">本周期尚无研究。运行回放研究后可在此查看。</p>
      <button
        v-for="r in rows"
        :key="r.run_id"
        class="study-row"
        :aria-pressed="run === r.run_id"
        @click="emit('select', r.run_id)"
      >
        <b>{{ r.symbol }}</b
        ><span>{{ label(r.status) }}</span
        ><strong>{{ r.run_id }}</strong
        ><small>{{ utc(Date.parse(r.started_at)) }}</small>
      </button>
    </section>
    <ResearchRun
      v-if="run"
      :key="run"
      :id="run"
      :request="request"
      :refresh="refresh"
      :observed="observed"
      :now="now"
      :blocked="blocked"
      @status="align"
      @open-card="emit('openCard', $event)"
      @orders="emit('orders')"
    />
  </div>
</template>
