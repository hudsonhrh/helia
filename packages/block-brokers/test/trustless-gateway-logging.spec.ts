import { logger } from '@libp2p/logger'
import { expect } from 'aegir/chai'
import { CID } from 'multiformats/cid'
import Sinon from 'sinon'
import { TrustlessGateway } from '../src/trustless-gateway/trustless-gateway.ts'
import type { TransformRequestInit } from '../src/trustless-gateway/trustless-gateway.ts'
import type { Logger } from '@libp2p/interface'
import type { SinonSpy, SinonStubbedFunction } from 'sinon'

describe('TrustlessGateway.getRawBlock', () => {
  const cid = CID.parse('bafkreiefnkxuhnq3536qo2i2w3tazvifek4mbbzb6zlq3ouhprjce5c3aq')
  const url = 'https://gateway.example/'
  const bytes = Uint8Array.from([0, 1, 2, 0])

  function setup (enabled: boolean, transformRequestInit?: TransformRequestInit): {
    gateway: TrustlessGateway
    log: SinonSpy & Logger
    fetch: SinonStubbedFunction<typeof globalThis.fetch>
  } {
    const log = Object.assign(Sinon.spy(), { enabled, error: Sinon.spy(), trace: Sinon.spy(), newScope: logger })
    const gateway = new TrustlessGateway(url, {
      logger: { forComponent: () => log },
      routing: 'test',
      transformRequestInit
    })

    return { gateway, log, fetch: Sinon.stub(globalThis, 'fetch') }
  }

  afterEach(() => {
    Sinon.restore()
  })

  it('skips header enumeration when logging is disabled', async () => {
    const { gateway, fetch, log } = setup(false)
    fetch.resolves(new Response(bytes, { headers: { 'x-test': 'response' } }))
    const entries = Sinon.spy(Headers.prototype, 'entries')

    expect(await gateway.getRawBlock(cid)).to.deep.equal(bytes)
    expect(entries.callCount).to.equal(0)
    expect(log.callCount).to.equal(0)
    expect(fetch.firstCall.args[1]).to.deep.include({
      headers: { Accept: 'application/vnd.ipld.raw' },
      cache: 'force-cache'
    })
    expect(gateway.getStats()).to.include({ attempts: 1, successes: 1, pendingResponses: 0, errors: 0 })
  })

  it('passes transformed headers through without formatting them when logging is disabled', async () => {
    const init = { headers: { 'X-Test': 'request' } }
    const { gateway, fetch } = setup(false, () => init)
    fetch.resolves(new Response(null, { status: 404, statusText: 'Not Found' }))
    const entries = Sinon.spy(Headers.prototype, 'entries')

    await expect(gateway.getRawBlock(cid)).to.be.rejectedWith('received 404 Not Found')
    expect(entries.callCount).to.equal(0)
    expect(fetch.firstCall.args[1]).to.equal(init)
    expect(gateway.getStats().pendingResponses).to.equal(0)
  })

  it('logs normalized headers and sends the original transformed options', async () => {
    const init = { method: 'POST', headers: { 'X-Test': ' request ' } }
    const { gateway, fetch, log } = setup(true, () => init)
    fetch.resolves(new Response(bytes, { statusText: 'OK', headers: { 'X-Test': 'response' } }))

    await gateway.getRawBlock(cid)
    expect(fetch.firstCall.args[1]).to.equal(init)
    expect(log.firstCall.args).to.deep.equal([
      'sending request\n%s %s HTTP/1.1\n%s\n', 'POST', new URL(`${url}ipfs/${cid}?format=raw`), 'x-test: request'
    ])
    expect(log.secondCall.args).to.deep.equal([
      'received response\nHTTP/1.1 %d %s\n%s\n', 200, 'OK', 'x-test: response'
    ])
  })

  it('checks logging again when a failed response arrives', async () => {
    const { gateway, fetch, log } = setup(false)
    fetch.callsFake(async () => {
      log.enabled = true
      return new Response(null, { status: 503, statusText: 'Unavailable' })
    })

    await expect(gateway.getRawBlock(cid)).to.be.rejectedWith('received 503 Unavailable')
    expect(log.callCount).to.equal(1)
    expect(log.firstCall.args.slice(1)).to.deep.equal([503, 'Unavailable', ''])
    expect(gateway.getStats()).to.include({ attempts: 1, successes: 0, pendingResponses: 0 })
  })

  it('rejects invalid transformed headers before connecting even with logging disabled', async () => {
    const { gateway, fetch } = setup(false, () => ({ headers: { 'bad name': 'value' } }))
    const onProgress = Sinon.spy()

    await expect(gateway.getRawBlock(cid, { onProgress })).to.be.rejectedWith('Unable to fetch raw block')
    expect(onProgress.callCount).to.equal(0)
    expect(fetch.callCount).to.equal(0)
    expect(gateway.getStats()).to.include({ errors: 1, pendingResponses: 0 })
  })

  it('forwards cancellation and clears the pending request', async () => {
    const { gateway, fetch } = setup(false)
    const controller = new AbortController()
    fetch.callsFake(async (_, init) => {
      controller.abort()
      init?.signal?.throwIfAborted()
      return new Response(bytes)
    })

    await expect(gateway.getRawBlock(cid, { signal: controller.signal })).to.be.rejectedWith('was aborted')
    expect(gateway.getStats()).to.include({ attempts: 1, errors: 0, successes: 0, pendingResponses: 0 })
  })
})
