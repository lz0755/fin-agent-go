<script setup lang="ts">
import { computed } from 'vue'
import { label, type Observation, type Citation } from './research'
import { utc } from './model'
const props = defineProps<{ observations: Observation[]; citations: Citation[] }>()
const indicators = computed(() =>
  props.observations
    .filter((o) => o.tool === 'analysis.compute_indicators')
    .map((o) => {
      const fields = Object.fromEntries(o.facts.map((f) => [f.field, f]))
      const close = props.observations
        .find((x) => x.source_id === o.source_id && x.tool === 'market.get_closed_bars')
        ?.facts.find((f) => f.field === 'close')
      return { o, fields, close }
    }),
)
</script>
<template>
  <div class="evidence">
    <div v-for="{ o, fields, close } in indicators" :key="o.tool_call_id" class="indicator">
      <h4>
        固定指标 <small>{{ label(o.quality) }}</small>
      </h4>
      <div v-if="fields.rsi_14" class="measure">
        <span>RSI 14</span><b>{{ fields.rsi_14.value }}</b>
        <meter
          aria-label="RSI 14，取值零到一百"
          min="0"
          max="100"
          :value="Number(fields.rsi_14.value)"
        ></meter>
      </div>
      <div
        v-if="fields.bollinger_lower && fields.bollinger_middle && fields.bollinger_upper"
        class="measure band"
      >
        <span>布林带 · {{ fields.bollinger_middle.unit }}</span
        ><b>中轨 {{ fields.bollinger_middle.value }}</b>
        <meter
          v-if="
            close && Number(fields.bollinger_upper.value) > Number(fields.bollinger_lower.value)
          "
          aria-label="收盘价在布林带内的位置"
          :min="Number(fields.bollinger_lower.value)"
          :max="Number(fields.bollinger_upper.value)"
          :value="Number(close.value)"
        ></meter>
        <small
          >下轨 {{ fields.bollinger_lower.value }} · 上轨 {{ fields.bollinger_upper.value
          }}<template v-if="close"> · 收盘 {{ close.value }}</template></small
        >
      </div>
      <p v-if="fields.log_return_volatility_20">
        20 期对数收益波动率 <b>{{ fields.log_return_volatility_20.value }}</b
        >（比率）
      </p>
      <p v-if="!o.facts?.length || o.warnings?.length" class="warn">
        {{ o.warnings?.join(' · ') || '该窗口缺少足够的预热数据。' }}
      </p>
    </div>
    <details v-for="o in observations" :key="o.tool_call_id" class="observation">
      <summary>
        {{ label(o.tool) }} <small>{{ o.tool_call_id }}</small>
      </summary>
      <dl>
        <dt>来源 ID</dt>
        <dd class="hash">{{ o.source_id }}</dd>
        <template v-if="o.job_id"
          ><dt>计算作业 / 尝试</dt>
          <dd class="hash">{{ o.job_id }} / {{ o.compute_run_id }}</dd></template
        >
      </dl>
      <div v-for="f in o.facts" :key="f.field + f.subject" class="fact">
        <span>{{ label(f.field) }} · {{ f.subject }}</span
        ><b>{{ f.value }} {{ f.unit }}</b
        ><small>{{ utc(f.observed_at) }}</small>
      </div>
    </details>
    <details v-for="c in citations" :key="c.receipt_id + c.evidence_id" class="observation">
      <summary>{{ c.source }} · {{ label(c.time_grade) }}</summary>
      <p>{{ c.excerpt }}</p>
      <dl>
        <dt>原文地址</dt>
        <dd class="hash">{{ c.source_url }}</dd>
        <dt>证据 / 回执</dt>
        <dd class="hash">{{ c.evidence_id }} / {{ c.receipt_id }}</dd>
        <dt>新闻快照</dt>
        <dd class="hash">{{ c.snapshot_id }}</dd>
        <dt>首次观察</dt>
        <dd>{{ utc(c.first_seen_at) }}</dd>
      </dl>
    </details>
  </div>
</template>
