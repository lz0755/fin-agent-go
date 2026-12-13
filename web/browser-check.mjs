import assert from 'node:assert/strict'
import { existsSync, mkdirSync } from 'node:fs'
import { join } from 'node:path'
import { chromium } from 'playwright-core'

import { checkStudy } from './research-browser-check.mjs'
import { checkControlledDemo } from './controlled-demo-check.mjs'
import { checkPending, checkCancel, checkDenial } from './pending-browser-check.mjs'

const chunks = []
for await (const chunk of process.stdin) chunks.push(chunk)
const { origin, token, screenshotDir, scenario } = JSON.parse(Buffer.concat(chunks))
const executablePath = [
  process.env.FIN_CHROMIUM_PATH,
  '/usr/bin/google-chrome',
  '/usr/bin/google-chrome-stable',
  '/usr/bin/chromium',
  '/opt/google/chrome/chrome',
].find((p) => p && existsSync(p))
assert.ok(executablePath, 'make web-check requires an installed Chrome or Chromium')
const browser = await chromium.launch({
  executablePath,
  headless: true,
  args: ['--disable-background-networking'],
})
const context = await browser.newContext({
  viewport: { width: 1440, height: 960 },
  locale: 'zh-CN',
  timezoneId: 'UTC',
})
const page = await context.newPage()
page.setDefaultTimeout(10000)
const outside = [],
  pageErrors = []
await context.route('**/*', (route) => {
  if (new URL(route.request().url()).origin !== origin) {
    outside.push(route.request().url())
    return route.abort()
  }
  return route.continue()
})
page.on('pageerror', (e) => pageErrors.push(e.message))
const btn = (name) => page.getByRole('button', { name, exact: true })
const nav = (name) =>
  page.getByRole('navigation').getByRole('button', { name, exact: true }).click()
async function clickReply(name, path, status = 200) {
  const [response] = await Promise.all([
    page.waitForResponse(
      (r) => new URL(r.url()).pathname === path && r.request().method() === 'POST',
    ),
    btn(name).click(),
  ])
  const body = await response.json()
  assert.equal(response.status(), status, JSON.stringify(body))
  return body
}
async function screenshot(name) {
  if (screenshotDir) {
    mkdirSync(screenshotDir, { recursive: true })
    await page.screenshot({ path: join(screenshotDir, name + '.png'), fullPage: true })
  }
}
try {
  await page.goto(origin + '/console/')
  await page.getByLabel('操作令牌').fill(token)
  await btn('登录').click()
  await page.getByRole('heading', { name: '账户概览' }).waitFor()
  if (!scenario.startsWith('study-'))
    assert.equal(await page.locator('.nav-value strong').textContent(), '1,000')
  const [cookie] = await context.cookies()
  assert.equal(cookie.name, '__Host-fin_operator')
  assert.ok(cookie.httpOnly && cookie.secure && cookie.sameSite === 'Strict')
  if (scenario === 'study-demo-approve' || scenario === 'study-demo-reject') {
    await checkControlledDemo({ page, scenario, btn, nav, clickReply, screenshot })
  } else if (scenario.startsWith('study-')) {
    await checkStudy({ page, context, origin, scenario, btn, nav, clickReply, screenshot })
  } else if (scenario === 'history') {
    await nav('订单记录')
    await page.getByText(/共 101 笔意图 · 活跃 1 笔/).waitFor()
    assert.equal(await page.getByRole('row').count(), 102)
    await btn('申请撤单').click()
    const result = await clickReply('确认操作', '/api/orders/1/cancel')
    assert.equal(result.cancel.cancel_state, 'REQUESTED')
    await page.getByRole('status').filter({ hasText: '撤单请求' }).waitFor()
  } else if (scenario === 'overdue') {
    await nav('订单记录')
    await page.getByText(/最长已等待 \d+ 秒/).waitFor()
    await page.getByText(/1 笔需人工核对/).waitFor()
    await page.getByRole('row').filter({ hasText: '需人工核对' }).waitFor()
    assert.equal(await btn('申请撤单').count(), 0)
  } else if (scenario === 'drawdown') {
    await page.getByText('日内亏损已触发熔断，新增买入暂停。', { exact: false }).waitFor()
    await nav('提案审批')
    const denial = await clickReply('载入固定提案', '/api/proposals/fixed', 409)
    assert.equal(denial.error, 'DAILY_DRAWDOWN_HALT')
    await page.getByRole('alert').filter({ hasText: '新增买入暂停' }).waitFor()
    await btn('人工限价减仓').click()
    await page.getByLabel('卖出限价 (USDT)').fill('100')
    await page.getByLabel('卖出数量').fill('0.2')
    const manual = await clickReply('生成减仓提案', '/api/proposals/manual-reduction')
    await btn('批准此版本').click()
    const sale = await clickReply('确认操作', '/api/proposals/' + manual.proposal_id + '/approve')
    assert.equal(sale.intent.state, 'READY')
    await nav('风险恢复')
    const review = await clickReply('核对恢复条件', '/api/account/resume/review')
    assert.equal(review.facts.ready_sells, 1)
    assert.match(await page.locator('.risk-panel').innerText(), /950 USDT/)
    assert.equal(await page.locator('.risk-panel .hash').textContent(), review.review_hash)
    await screenshot('risk')
    await btn('恢复增仓资格').click()
    await page.getByRole('dialog').getByRole('heading', { name: '确认恢复本次熔断' }).waitFor()
    const receipt = await clickReply('确认操作', '/api/account/resume')
    assert.equal(receipt.review_hash, review.review_hash)
    assert.equal(receipt.portfolio_version, review.facts.portfolio_version + 1)
    await page.locator('.risk-panel .pill').filter({ hasText: '正常' }).waitFor()
    console.log(
      JSON.stringify({
        engine: await browser.version(),
        blocked_buy: denial.error,
        ready_sells: review.facts.ready_sells,
        resumed: true,
      }),
    )
  } else {
    await screenshot('desktop')
    await nav('提案审批')
    const created = await clickReply('载入固定提案', '/api/proposals/fixed')
    const id = created.proposal_id,
      path = '/api/proposals/' + id
    await page.getByRole('heading', { name: '提案确认卡' }).waitFor()
    assert.match(await page.locator('.editor').innerText(), /25\.025 USDT/)
    const original = await page.locator('.hash').textContent()
    await page.getByLabel('修改名义金额 (USDT)').fill('20')
    const revision = await clickReply('生成新版本', path + '/revisions')
    assert.equal(revision.version, 2)
    await page.locator('.version', { hasText: 'v2' }).waitFor()
    assert.notEqual(await page.locator('.hash').textContent(), original)
    await screenshot('proposal')
    await btn('批准此版本').click()
    await page.getByRole('dialog').waitFor()
    assert.match(await page.getByRole('dialog').innerText(), /ETHUSDT.*0\.2.*v2/)
    await btn('返回').click()
    assert.equal(await page.getByRole('dialog').count(), 0)
    const session = await page.evaluate(async () => (await (await fetch('/api/operator/session')).json()).binding)
    assert.ok(session.account_epoch > 0)
    await checkDenial({ page, origin, btn, path, id, session })
    await btn('批准此版本').click()
    // Commit through the real HTTP server, then drop just its reply to the page.
    let committed
    await page.route(
      origin + path + '/approve',
      async (route) => {
        const response = await route.fetch()
        assert.equal(response.status(), 200)
        committed = await response.json()
        await route.abort('failed')
      },
      { times: 1 },
    )
    await btn('确认操作').click()
    await btn('查询回执').waitFor()
    await checkPending({ page, origin, btn, token, committed })
    const [persisted] = await Promise.all([
      page.waitForResponse(
        (r) => new URL(r.url()).pathname === '/api/operator/receipts/' + committed.request_key,
      ),
      btn('查询回执').click(),
    ])
    assert.equal(persisted.status(), 200)
    const approved = await persisted.json()
    assert.deepEqual(approved, committed)
    assert.ok(approved.intent.intent_id > 0)
    await nav('订单记录')
    const row = page.getByRole('row').filter({ hasText: 'ETHUSDT' })
    await row.getByRole('button', { name: '申请撤单' }).click()
    const canceled = await checkCancel({ page, origin, btn, approved })
    assert.equal(canceled.cancel.cancel_state, 'REQUESTED')
    await row.getByText('撤单已确认', { exact: true }).waitFor()
    assert.match(await row.innerText(), /已撤销/)
    await row.getByText(/核对 #\d+ · 已释放 20\.02 USDT/).waitFor({ timeout: 15000 })
    await nav('账户概览')
    await btn('人工限价减仓').click()
    await page.getByLabel('卖出限价 (USDT)').fill('100')
    await page.getByLabel('卖出数量').fill('0.3')
    const manual = await clickReply('生成减仓提案', '/api/proposals/manual-reduction')
    await page.getByRole('heading', { name: '提案确认卡' }).waitFor()
    assert.match(await page.locator('.editor').innerText(), /卖出/)
    await btn('拒绝此版本').click()
    const reject = await clickReply('确认操作', '/api/proposals/' + manual.proposal_id + '/reject')
    assert.equal(reject.state, 'REJECTED')
    await btn('人工限价减仓').click()
    await page.getByLabel('卖出限价 (USDT)').fill('100')
    await page.getByLabel('卖出数量').fill('0.3')
    const kept = await clickReply('生成减仓提案', '/api/proposals/manual-reduction')
    await btn('批准此版本').click()
    const sale = await clickReply('确认操作', '/api/proposals/' + kept.proposal_id + '/approve')
    assert.ok(sale.intent.intent_id > approved.intent.intent_id)
    await nav('订单记录')
    const sell = page.getByRole('row').filter({ hasText: 'BTCUSDT' })
    await sell.getByRole('button', { name: '申请撤单' }).waitFor()
    assert.match(await sell.innerText(), /0\.3 BTC/)
    await page.setViewportSize({ width: 390, height: 844 })
    await nav('账户概览')
    assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth))
    await screenshot('mobile')
    await nav('风险恢复')
    await page.getByRole('heading', { name: '日内熔断' }).waitFor()
    console.log(
      JSON.stringify({
        engine: await browser.version(),
        revised_version: 2,
        buy_intent: approved.intent.intent_id,
        sell_intent: sale.intent.intent_id,
        cancel_state: 'CONFIRMED',
        rejected: 1,
        mobile_width: 390,
      }),
    )
  }
  await btn('退出登录').click()
  await page.getByRole('heading', { name: '登录操作台' }).waitFor()
  await page.reload()
  await page.getByRole('heading', { name: '登录操作台' }).waitFor()
  assert.deepEqual(outside, [])
  assert.deepEqual(pageErrors, [])
  console.log('external_page_requests=0 page_errors=0')
} catch (e) {
  const message = await page.locator('[role=alert], [role=status], h1, h2').allTextContents()
  console.error('Visible status:', message.join(' | '))
  throw e
} finally {
  await browser.close()
}
