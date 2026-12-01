import assert from 'node:assert/strict'

export async function checkStudy({
  page,
  context,
  origin,
  scenario,
  btn,
  nav,
  clickReply,
  screenshot,
}) {
  const writes = []
  const track = (req) => {
    if (req.method() === 'POST') writes.push(new URL(req.url()).pathname)
  }
  context.on('request', track)
  const select = async (id) => {
    await page
      .getByRole('button')
      .filter({ has: page.getByText(id, { exact: true }) })
      .click()
    await page.getByRole('heading', { name: id, exact: true }).waitFor()
  }
  const linked = page.locator('.study-approval')
  const heading = (name) => page.getByRole('heading', { name, exact: true })
  const study = (name) => '/api/operator/research-runs/' + name
  const upper = page.locator('.study-status')
  if (scenario === 'study-progress') {
    // Observe Chromium's real EventSource retry. The Go proxy forwards one
    // complete event from the shipped service, then cuts that response.
    await nav('研究工作台')
    await heading('browser-progress').waitFor()
    await upper.getByText('进行中', { exact: true }).waitFor()
    await page
      .locator('.branch')
      .filter({ has: heading('情报') })
      .waitFor()
    await page.getByText('实时连接', { exact: true }).waitFor()
    await screenshot('study-running')
    await page.getByText('连接中断，正在续传', { exact: true }).waitFor({ timeout: 20000 })
    await page.getByText('实时连接', { exact: true }).waitFor({ timeout: 12000 })
    const before = writes.length
    await page.reload()
    await heading('browser-progress').waitFor()
    await upper.getByText('证据不足', { exact: true }).waitFor({ timeout: 25000 })
    assert.equal(await btn('生成确认卡').count(), 0)
    await page
      .locator('.study-row[aria-pressed="true"]')
      .getByText('证据不足', { exact: true })
      .waitFor()
    assert.equal(await page.locator('.branch').count(), 2)
    await page.getByText('报价', { exact: false }).first().waitFor()
    await page.setViewportSize({ width: 390, height: 844 })
    assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth))
    await screenshot('study-mobile')
    assert.equal(writes.length, before)
    console.log(
      JSON.stringify({
        sse_reconnected: true,
        restored_run: 'browser-progress',
        mobile_width: 390,
        refresh_writes: 0,
      }),
    )
    return
  }
  await nav('研究工作台')
  await select('browser-disagreement')
  await page.getByLabel('分歧').waitFor()
  assert.equal(await page.locator('.branch').count(), 2)
  assert.match(await page.getByLabel('分歧').innerText(), /买入/)
  assert.match(await page.getByLabel('分歧').innerText(), /无行动/)
  await page.getByRole('meter', { name: 'RSI 14，取值零到一百' }).waitFor()
  const band = page.getByRole('meter', { name: '收盘价在布林带内的位置' })
  assert.ok(Number(await band.getAttribute('max')) > Number(await band.getAttribute('min')))
  const citation = page
    .locator('details.observation')
    .filter({ has: page.locator('summary', { hasText: '事后重建' }) })
    .first()
  await citation.locator('summary').click()
  assert.match(await citation.innerText(), /证据 \/ 回执/)
  await screenshot('study-disagreement')
  assert.equal(await btn('生成确认卡').count(), 0)

  await select('browser-expired')
  await btn('查看确认卡').click()
  await heading('提案确认卡').waitFor()
  assert.ok(await btn('批准此版本').isDisabled())
  const expiredTerms = await page.evaluate(async () => {
    const id = location.hash.split('/')[1]
    return (await fetch('/api/proposals/' + id)).json()
  })
  const rejected = await page.evaluate(async (terms) => {
    const session = await (await fetch('/api/operator/session')).json()
    const res = await fetch('/api/proposals/' + terms.payload.proposal_id + '/approve', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-CSRF-Token': session.csrf_token },
      body: JSON.stringify({
        request_key: 'expired-browser',
        version: terms.payload.version,
        payload_hash: terms.payload_hash,
      }),
    })
    return { status: res.status, ...(await res.json()) }
  }, expiredTerms)
  assert.equal(rejected.status, 409)
  assert.equal(rejected.error, 'PROPOSAL_EXPIRED')
  await btn('查看关联研究').click()
  await btn('读取审批结果').click()
  await linked.getByText(/已过期 · v1/).waitFor()

  async function prepare(id) {
    const [reportResponse] = await Promise.all([
      page.waitForResponse(
        (r) => r.request().method() === 'GET' && new URL(r.url()).pathname === study(id),
      ),
      select(id),
    ])
    assert.equal(reportResponse.status(), 200)
    const report = await reportResponse.json()
    await page.getByLabel('拟议金额 (USDT)').fill('75')
    const link = await clickReply('生成确认卡', study(id) + '/proposal')
    await heading('提案确认卡').waitFor()
    const asOf =
      new Date(report.spec.bindings.as_of).toISOString().slice(0, 19).replace('T', ' ') + ' UTC'
    assert.ok(
      (
        await page
          .locator('.editor dt')
          .filter({ hasText: '研究数据时间' })
          .locator('+ dd')
          .innerText()
      ).includes(asOf),
    )
    assert.match(await page.locator('.editor').innerText(), /本版本不自动止损/)
    return '/api/proposals/' + link.current_proposal.proposal_id
  }
  const rejectPath = await prepare('browser-rejected')
  await btn('拒绝此版本').click()
  const decision = await clickReply('确认操作', rejectPath + '/reject')
  assert.equal(decision.state, 'REJECTED')
  await btn('查看关联研究').click()
  await btn('读取审批结果').click()
  await linked
    .getByText(/已拒绝 · v1/)
    .last()
    .waitFor()

  const path = await prepare('browser-buy')
  const original = await page.locator('.editor .hash').textContent()
  const other = await context.newPage()
  await other.goto(page.url())
  await other.getByRole('button', { name: '批准此版本', exact: true }).click()
  await page.getByLabel('修改名义金额 (USDT)').fill('60')
  const revised = await clickReply('生成新版本', path + '/revisions')
  assert.equal(revised.version, 2)
  await page.getByText('v2', { exact: true }).waitFor()
  const [stale] = await Promise.all([
    other.waitForResponse((r) => new URL(r.url()).pathname === path + '/approve'),
    other.getByRole('button', { name: '确认操作' }).click(),
  ])
  assert.equal(stale.status(), 409)
  assert.equal((await stale.json()).error, 'PROPOSAL_VERSION_MISMATCH')
  await other.close()
  const hash = await page.locator('.editor .hash').textContent()
  assert.notEqual(original, hash)
  // The browser loses the response only after PostgreSQL has committed it.
  let receipt
  await page.route(
    origin + path + '/approve',
    async (route) => {
      const r = await route.fetch()
      assert.equal(r.status(), 200)
      receipt = await r.json()
      await route.abort('failed')
    },
    { times: 1 },
  )
  await btn('批准此版本').click()
  await btn('确认操作').click()
  await btn('查询回执').waitFor()
  const writesAfterApproval = writes.length
  await page.reload()
  await btn('查询回执').click()
  await page.getByRole('status').filter({ hasText: '意图' }).waitFor()
  assert.equal(writes.length, writesAfterApproval)
  await btn('查看关联研究').click()
  await linked.getByText('SUBMISSION_UNKNOWN', { exact: true }).waitFor()
  assert.equal(receipt.intent.state, 'READY')
  await btn('读取审批结果').click()
  await linked.getByText('已读取决定', { exact: true }).first().waitFor()
  const afterWake = writes.length
  await page.reload()
  await linked.getByText('SUBMISSION_UNKNOWN', { exact: true }).waitFor()
  assert.match(await linked.innerText(), /已批准 · v2/)
  assert.ok((await linked.innerText()).includes(hash))
  assert.ok((await linked.innerText()).includes(original))
  await screenshot('study-unknown')
  await btn('查看订单记录').click()
  await page.getByText(/有订单提交结果待核对/).waitFor()
  assert.equal(writes.length, afterWake)
  console.log(
    JSON.stringify({
      stale_approval: 'PROPOSAL_VERSION_MISMATCH',
      expired_approval: 'PROPOSAL_EXPIRED',
      version: 2,
      receipt_intent: receipt.intent.intent_id,
      resolution: 'APPROVED',
      order_state: 'SUBMISSION_UNKNOWN',
      refresh_writes: 0,
    }),
  )
}
