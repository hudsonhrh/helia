import { defaultLogger } from '@libp2p/logger'
import { expect } from 'aegir/chai'
import { CID } from 'multiformats/cid'
import Sinon from 'sinon'
import { TrustlessGateway } from '../src/trustless-gateway/trustless-gateway.ts'
import type { TransformRequestInit } from '../src/trustless-gateway/trustless-gateway.ts'

describe('TrustlessGateway pending requests', () => {
  const cid = CID.parse('bafybeic3q4y65yxu3yckr76q63bcvanhklwf6cwxuacnrot6v3gykrgsvq')
  const bytes = Uint8Array.from([1, 2, 3])

  function gateway (transformRequestInit?: TransformRequestInit): TrustlessGateway {
    return new TrustlessGateway('https://gateway.example', {
      logger: defaultLogger(),
      routing: 'test',
      transformRequestInit
    })
  }

  afterEach(() => {
    Sinon.restore()
  })

  it('shares one transformed fetch across CID versions and codecs', async () => {
    const transform = Sinon.spy(async (init: RequestInit) => ({ ...init, headers: { 'x-test': 'value' } }))
    const client = gateway(transform)
    const fetch = Sinon.stub(globalThis, 'fetch').callsFake(async () => new Response(bytes))
    const progress = Sinon.spy()

    const pending = [
      client.getRawBlock(cid, { onProgress: progress }),
      client.getRawBlock(cid.toV0(), { onProgress: progress }),
      client.getRawBlock(CID.createV1(0x55, cid.multihash))
    ]
    expect(client.getStats().pendingResponses).to.equal(1)
    expect(await Promise.all(pending)).to.deep.equal([bytes, bytes, bytes])
    expect(transform.callCount).to.equal(1)
    expect(fetch.callCount).to.equal(1)
    expect(fetch.firstCall.args[1]?.headers).to.deep.equal({ 'x-test': 'value' })
    expect(progress.callCount).to.equal(4)
    expect(client.getStats()).to.include({ attempts: 1, successes: 1, pendingResponses: 0 })
  })

  it('publishes the request before progress callbacks can re-enter', async () => {
    const client = gateway()
    const fetch = Sinon.stub(globalThis, 'fetch').callsFake(async () => new Response(bytes))
    let subscriber: Promise<Uint8Array> | undefined

    await client.getRawBlock(cid, {
      onProgress () {
        subscriber ??= client.getRawBlock(cid)
      }
    })
    expect(await subscriber).to.deep.equal(bytes)
    expect(fetch.callCount).to.equal(1)
  })

  it('keeps different limits independent in either order', async () => {
    const client = gateway()
    const fetch = Sinon.stub(globalThis, 'fetch').callsFake(async () => new Response(bytes))

    for (const limits of [[3, 2], [2, 3]]) {
      const pending = limits.map(maxSize => client.getRawBlock(cid, { maxSize }))
      expect(client.getStats().pendingResponses).to.equal(2)
      await Promise.all([
        expect(pending[limits.indexOf(2)]).to.be.rejectedWith('greater than the limit'),
        expect(pending[limits.indexOf(3)]).to.eventually.deep.equal(bytes)
      ])
      expect(client.getStats().pendingResponses).to.equal(0)
    }
    expect(fetch.callCount).to.equal(4)
  })

  it('lets a subscriber abort without evicting or cancelling the original request', async () => {
    const client = gateway()
    const controller = new AbortController()
    const remove = Sinon.spy(controller.signal, 'removeEventListener')
    let respond!: (response: Response) => void
    const fetch = Sinon.stub(globalThis, 'fetch').returns(new Promise<Response>(resolve => { respond = resolve }))

    const pending = client.getRawBlock(cid)
    const subscriber = client.getRawBlock(cid, { signal: controller.signal })
    controller.abort()
    await expect(subscriber).to.be.rejectedWith('was aborted')
    expect(remove.callCount).to.equal(1)
    expect(fetch.firstCall.args[1]?.signal?.aborted).to.equal(false)
    await expect(client.getRawBlock(cid, { signal: controller.signal })).to.be.rejectedWith('aborted prior to fetch')
    expect(client.getStats().pendingResponses).to.equal(1)
    const next = client.getRawBlock(cid)
    respond(new Response(bytes))
    expect(await Promise.all([pending, next])).to.deep.equal([bytes, bytes])
    expect(fetch.callCount).to.equal(1)
    expect(client.getStats()).to.include({ attempts: 1, errors: 0, successes: 1, pendingResponses: 0 })
  })

  it('stops before fetch if the original caller cancels in a hook', async () => {
    const fetch = Sinon.stub(globalThis, 'fetch').resolves(new Response(bytes))

    for (const abortDuringTransform of [true, false]) {
      const controller = new AbortController()
      const client = gateway(async init => {
        if (abortDuringTransform) {
          controller.abort()
        }
        return init
      })
      const onProgress = Sinon.spy(() => { controller.abort() })
      await expect(client.getRawBlock(cid, { onProgress, signal: controller.signal })).to.be.rejectedWith('was aborted')
      expect(onProgress.callCount).to.equal(abortDuringTransform ? 0 : 1)
      expect(client.getStats()).to.include({ attempts: 1, errors: 0, pendingResponses: 0 })
    }
    expect(fetch.callCount).to.equal(0)
  })

  it('cleans up failed transforms without logging progress or sending requests', async () => {
    let attempt = 0
    const client = gateway(init => {
      if (++attempt === 1) {
        throw new Error('transform failed')
      }
      if (attempt === 2) {
        return { headers: { 'bad name': 'value' } }
      }
      return init
    })
    const progress = Sinon.spy()
    const fetch = Sinon.stub(globalThis, 'fetch').resolves(new Response(bytes))

    for (let i = 0; i < 2; i++) {
      await Promise.all([0, 1].map(async () => {
        await expect(client.getRawBlock(cid, { onProgress: progress })).to.be.rejectedWith('Unable to fetch raw block')
      }))
      expect(client.getStats().pendingResponses).to.equal(0)
    }
    expect(progress.callCount).to.equal(0)
    expect(fetch.callCount).to.equal(0)
    expect(await client.getRawBlock(cid)).to.deep.equal(bytes)
    expect(client.getStats()).to.include({ attempts: 3, successes: 1, pendingResponses: 0 })
  })

  it('cleans up synchronous fetch failures for a later retry', async () => {
    const client = gateway()
    const fetch = Sinon.stub(globalThis, 'fetch').throws(new Error('sync failure'))

    await expect(client.getRawBlock(cid)).to.be.rejectedWith('sync failure')
    expect(client.getStats().pendingResponses).to.equal(0)
    fetch.resolves(new Response(bytes))
    expect(await client.getRawBlock(cid)).to.deep.equal(bytes)
  })
})
