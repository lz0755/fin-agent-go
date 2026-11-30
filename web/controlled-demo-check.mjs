import assert from 'node:assert/strict'

export async function checkControlledDemo({ page, scenario, btn, nav, clickReply, screenshot }) {
  const run = 'console-approval'
  const study = '/api/operator/research-runs/' + run
  const approve = scenario === 'study-demo-approve'
  const editor = page.locator('.editor')
  async function verifyReceipt(receipt) {
    const saved = await page.evaluate(async (key) => {
      const res = await fetch('/api/operator/receipts/' + encodeURIComponent(key), {
        cache: 'no-store',
      })
      return { status: res.status, value: await res.json() }
    }, receipt.request_key)
    assert.equal(saved.status, 200)
    assert.deepEqual(saved.value, receipt)
  }
  const cardResponse = () =>
    page.waitForResponse(
      (res) =>
        res.request().method() === 'GET' &&
        /^\/api\/proposals\/p-[^/]+$/.test(new URL(res.url()).pathname),
    )
  await page.getByText('离线回放', { exact: true }).waitFor()
  await page.getByText('paper-demo / 周期 1', { exact: true }).waitFor()
  assert.equal(await page.locator('.nav-value strong').textContent(), '56,000')
  await nav('研究工作台')
  await page
    .getByRole('button')
    .filter({ has: page.getByText(run, { exact: true }) })
    .click()
  await page.getByRole('heading', { name: run, exact: true }).waitFor()
  await page.getByLabel('拟议金额 (USDT)').fill('75')
  const [initialResponse, link] = await Promise.all([
    cardResponse(),
    clickReply('生成确认卡', study + '/proposal'),
  ])
  assert.equal(initialResponse.status(), 200)
  const first = await initialResponse.json()
  assert.equal(first.payload_hash, link.initial_proposal.payload_hash)
  const path = '/api/proposals/' + first.payload.proposal_id
  let card = first
  if (approve) {
    await page.getByLabel('修改名义金额 (USDT)').fill('60')
    const [revised, receipt] = await Promise.all([
      cardResponse(),
      clickReply('生成新版本', path + '/revisions'),
    ])
    assert.equal(revised.status(), 200)
    card = await revised.json()
    assert.equal(receipt.version, 2)
    assert.notEqual(first.payload_hash, card.payload_hash)
  }
  const terms = card.payload
  const hash = card.payload_hash
  assert.equal(terms.version, approve ? 2 : 1)
  assert.equal(terms.account_id, 'paper-demo')
  assert.equal(terms.account_epoch, 1)
  assert.equal(terms.environment, 'replay')
  assert.equal(terms.symbol, 'BTCUSDT')
  assert.equal(terms.side, 'BUY')
  assert.equal(terms.order_type, 'LIMIT')
  assert.equal(terms.time_in_force, 'GTC')
  assert.equal(terms.limit_price, '60001')
  assert.equal(terms.quantity, approve ? '0.00075' : '0.001')
  assert.equal(card.research_run_id, run)
  assert.equal(card.research_as_of, 1795168801000)
  assert.ok(
    card.preview.account_as_of > card.research_as_of &&
      card.preview.quote_as_of > card.research_as_of,
  )
  assert.equal(terms.expires_at - terms.issued_at, 120000)
  assert.match(hash, /^[a-f0-9]{64}$/)
  await editor.getByText(hash, { exact: true }).waitFor()
  for (const text of [
    'paper-demo / 回放',
    terms.quantity + ' / LIMIT · GTC',
    card.preview.fee_buffer_usdt + ' USDT',
    card.preview.reserve_amount + ' USDT',
    '本版本不自动止损，持仓退出由用户操作。',
  ]) {
    await editor.getByText(text, { exact: true }).waitFor()
  }
  await screenshot(approve ? 'controlled-approval-card' : 'controlled-rejection-card')
  await btn(approve ? '批准此版本' : '拒绝此版本').click()
  assert.ok((await page.getByRole('dialog').innerText()).includes('v' + terms.version))
  const decision = await clickReply('确认操作', path + (approve ? '/approve' : '/reject'))
  assert.equal(decision.state, approve ? 'APPROVED' : 'REJECTED')
  assert.equal(decision.version, terms.version)
  await verifyReceipt(decision)
  await btn('查看关联研究').click()
  const resumed = await clickReply('读取审批结果', path + '/research-resume')
  assert.equal(resumed.resolution, decision.state)
  assert.equal(resumed.resolved_proposal.payload_hash, hash)
  await nav('订单记录')
  if (!approve) {
    assert.equal(decision.intent, undefined)
    await page.getByText('暂无已批准的订单意图。', { exact: true }).waitFor()
    console.log(
      JSON.stringify({
        demo_path: 'rejected',
        proposal: terms.proposal_id,
        version: terms.version,
        hash,
        epoch: terms.account_epoch,
        receipt: decision.request_key,
        order_intents: 0,
      }),
    )
    return
  }
  assert.equal(decision.intent.state, 'READY')
  const row = page
    .getByRole('row')
    .filter({ hasText: '#' + decision.intent.intent_id + ' BTCUSDT' })
  await row.getByRole('button', { name: '申请撤单' }).waitFor({ timeout: 20000 })
  assert.match(await row.innerText(), /已受理/)
  assert.match(await row.innerText(), /挂单中/)
  await row.getByText(terms.quantity + ' / 0', { exact: true }).waitFor()
  await row.getByText(card.preview.reserve_amount + ' USDT', { exact: true }).waitFor()
  assert.equal(await row.getByText(/核对 #\d+ · 已释放/).count(), 0)
  await row.getByRole('button', { name: '申请撤单' }).click()
  const canceled = await clickReply(
    '确认操作',
    '/api/orders/' + decision.intent.intent_id + '/cancel',
  )
  assert.equal(canceled.cancel.cancel_state, 'REQUESTED')
  await verifyReceipt(canceled)
  await row.getByText('撤单已确认', { exact: true }).waitFor({ timeout: 20000 })
  await row.getByText('撤单请求 #' + canceled.cancel.request_id, { exact: true }).waitFor()
  const release = row.getByText(/核对 #\d+ · 已释放/)
  await release.waitFor({ timeout: 25000 })
  assert.ok((await release.innerText()).includes(card.preview.reserve_amount + ' USDT'))
  assert.match(await row.innerText(), /已撤销/)
  await screenshot('controlled-cancel-settled')
  const writes = []
  page.on('request', (req) => {
    if (req.method() === 'POST') writes.push(new URL(req.url()).pathname)
  })
  await page.reload()
  await release.waitFor()
  assert.equal(writes.length, 0)
  console.log(
    JSON.stringify({
      demo_path: 'approved_and_canceled',
      proposal: terms.proposal_id,
      version: terms.version,
      hash,
      epoch: terms.account_epoch,
      receipt: decision.request_key,
      cancel_receipt: canceled.request_key,
      intent: decision.intent.intent_id,
      cancel_request: canceled.cancel.request_id,
      initial_hold: card.preview.reserve_amount,
      release: await release.innerText(),
      booked: '0',
      refresh_writes: writes.length,
    }),
  )
}
