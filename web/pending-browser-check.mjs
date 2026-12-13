import assert from 'node:assert/strict'

const storage = 'fin-pending-action'
const read = (page) => page.evaluate((k) => JSON.parse(sessionStorage.getItem(k)), storage)

// Simulate a final risk denial while an older account or epoch has its own
// unresolved key. The real, persisted negative decision is tested in Go.
export async function checkDenial({ page, origin, btn, path, id, session }) {
  for (const other of [{ account_id: 'another-account' }, { account_epoch: session.account_epoch + 1 }]) {
    const foreign = {
      binding: JSON.stringify({ ...session, ...other }), path: path + '/approve',
      key: 'unrelated', data: { version: 2 },
    }
    await page.evaluate(([k, p]) => sessionStorage.setItem(k, JSON.stringify(p)), [storage, foreign])
    await page.reload()
    await btn('批准此版本').click()
    assert.equal(await btn('查询回执').count(), 0)
    await page.route(origin + path + '/approve', (route) => route.fulfill({
      status: 409, json: {
        request_key: route.request().postDataJSON().request_key, proposal_id: id,
        action: 'approve', version: 2, error: 'DAILY_DRAWDOWN_HALT',
      },
    }), { times: 1 })
    await btn('确认操作').click()
    await page.getByRole('alert').filter({ hasText: 'DAILY_DRAWDOWN_HALT' }).waitFor()
    await page.waitForFunction(() => !document.querySelector('.refresh').disabled)
    assert.equal(await btn('查询回执').count(), 0)
    assert.deepEqual(await read(page), foreign)
    assert.equal(await page.evaluate((k) => Object.keys(sessionStorage).filter((v) => v.startsWith(k)).length, storage), 1)
    await page.evaluate((k) => sessionStorage.removeItem(k), storage)
  }
}

// The real server has committed the approval but the browser lost its reply.
// Re-send only the original request and corrupt the response on the browser side.
export async function checkPending({ page, origin, btn, token, committed }) {
  const pending = await read(page)
  const key = committed.request_key
  const path = '/api/operator/receipts/' + key
  assert.equal(pending.key, key)
  for (const auto of [false, true]) {
    await page.route(origin + '/api/operator/overview',
      (route) => route.fulfill({ status: 503, json: { error: 'TEMPORARY' } }), { times: 1 })
    await page.reload()
    await page.getByRole('alert').filter({ hasText: 'TEMPORARY' }).waitFor()
    await btn('查询回执').waitFor()
    if (!auto) await page.locator('.refresh').click()
    await page.getByRole('heading', { name: '提案列表' }).waitFor()
    assert.deepEqual(await read(page), pending)
  }

  const retained = async () => {
    await page.getByRole('alert').filter({ hasText: '结果待核对' }).waitFor()
    await btn('查询回执').waitFor()
    assert.equal(await page.locator('.message.success').count(), 0)
    assert.deepEqual(await read(page), pending)
  }
  const retry = async () => {
    await btn('使用原键重试').click()
    await btn('确认操作').click()
    await retained()
  }
  // Response headers have arrived but a read from the body fails.
  await page.evaluate((path) => {
    const normal = window.fetch
    window.fetch = async (...args) => {
      if (args[0] !== path) return normal(...args)
      window.fetch = normal
      const response = await normal(...args)
      if (!response.ok) return response
      return new Response(new ReadableStream({
        start(stream) { stream.error(new TypeError('interrupted body')) },
      }), { status: response.status, headers: response.headers })
    }
  }, pending.path)
  await retry()
  const truncated = { status: 200, contentType: 'application/json', body: '{"request_key":' }
  for (const fault of [truncated, ...[
    { request_key: 'other' }, { action: 'reject' }, { proposal_id: 'other' },
    { version: 1 }, { intent: {} }, { intent: null },
  ].map((change) => ({ status: 200, json: { ...committed, ...change } }))]) {
    await page.route(origin + pending.path, async (route) => {
      assert.equal(route.request().postDataJSON().request_key, key)
      const response = await route.fetch()
      assert.deepEqual(await response.json(), committed)
      await route.fulfill(fault)
    }, { times: 1 })
    await retry()
  }
  await page.route(origin + path, (route) => route.fulfill(truncated), { times: 1 })
  await btn('查询回执').click()
  await retained()

  // Two old sessions leave a success and a 401 in flight. An immediate double
  // click must start only one request in each session.
  for (const failure of [false, true]) {
    await page.evaluate(({ path, failure }) => {
      window.delayed ??= []
      window.calls = 0
      const normal = window.fetch
      window.fetch = async (...args) => {
        if (args[0] !== path) return normal(...args)
        window.calls++
        const response = await normal(...args)
        window.fetch = normal
        return new Promise((accept) => window.delayed.push(() => accept(failure
          ? new Response('{}', { status: 401 }) : response)))
      }
    }, { path, failure })
    await btn('查询回执').evaluate((button) => { button.click(); button.click() })
    await page.waitForFunction((n) => window.delayed.length === n, failure ? 2 : 1)
    assert.equal(await page.evaluate(() => window.calls), 1)
    await btn('退出登录').click()
    await page.getByLabel('操作令牌').fill(token)
    if (failure) {
      await page.route(origin + '/api/operator/overview',
        (route) => route.fulfill({ status: 503, json: { error: 'TEMPORARY' } }), { times: 1 })
    }
    await btn('登录').click()
    await btn('查询回执').waitFor()
    assert.deepEqual(await read(page), pending)
  }
}

export async function checkCancel({ page, origin, btn, approved }) {
  const path = '/api/orders/' + approved.intent.intent_id + '/cancel'
  let committed
  await page.route(origin + path, async (route) => {
    const response = await route.fetch()
    assert.equal(response.status(), 200)
    committed = await response.json()
    await route.fulfill({ status: 200, json: { ...committed, cancel: { ...committed.cancel, intent_id: 9999 } } })
  }, { times: 1 })
  await btn('确认操作').click()
  await btn('查询回执').waitFor()
  const pending = await read(page)
  assert.equal(pending.key, committed.request_key)
  assert.notEqual(pending.key, approved.request_key)
  await page.evaluate(async () => {
    for (const release of window.delayed) {
      release()
      await new Promise((done) => setTimeout(done, 20))
    }
  })
  assert.deepEqual(await read(page), pending)
  await page.getByRole('alert').filter({ hasText: '结果待核对' }).waitFor()
  assert.equal(await page.locator('.message.success').count(), 0)
  const [saved] = await Promise.all([
    page.waitForResponse(origin + '/api/operator/receipts/' + pending.key),
    btn('查询回执').click(),
  ])
  assert.deepEqual(await saved.json(), committed)
  await page.waitForFunction((k) => !sessionStorage.getItem(k), storage)
  return committed
}
