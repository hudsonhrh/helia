import { multiaddr } from '@multiformats/multiaddr'
import { uriToMultiaddr } from '@multiformats/uri-to-multiaddr'
import { expect } from 'aegir/chai'
import { filterNonHTTPMultiaddrs, limitedResponse } from '../src/utils.ts'

describe('trustless-gateway-block-broker-utils', () => {
  it('filterNonHTTPMultiaddrs respects allowInsecure multiaddrs correctly', async function () {
    const nonSecureAddr = uriToMultiaddr('http://mygw.com')
    const secureAddr = uriToMultiaddr('https://mygw.com')

    const filtered = filterNonHTTPMultiaddrs([nonSecureAddr, secureAddr], true, true)

    expect(filtered.length).to.deep.equal(2)
  })

  it('filterNonHTTPMultiaddrs filters local multiaddrs correctly', async function () {
    const localAddr = uriToMultiaddr('http://localhost')

    const filtered = filterNonHTTPMultiaddrs([localAddr], true, true)

    expect(filtered.length).to.deep.equal(1)
  })

  it('filterNonHTTPMultiaddrs filters multiaddrs correctly', async function () {
    const localAddr = uriToMultiaddr('http://localhost')

    const filtered = filterNonHTTPMultiaddrs([localAddr], false, false)

    expect(filtered.length).to.deep.equal(0)
  })

  it('filterNonHTTPMultiaddrs allows 127.0.0.1 when allowInsecure=false', async function () {
    const localAddr = uriToMultiaddr('http://127.0.0.1')

    const filtered = filterNonHTTPMultiaddrs([localAddr], false, true)

    expect(filtered.length).to.deep.equal(1)
  })

  it('filterNonHTTPMultiaddrs allows localhost when allowInsecure=false', async function () {
    const localAddr = uriToMultiaddr('http://localhost')

    const filtered = filterNonHTTPMultiaddrs([localAddr], false, true)

    expect(filtered.length).to.deep.equal(1)
  })

  it('filterNonHTTPMultiaddrs allows *.localhost when allowInsecure=false', async function () {
    const localAddr = uriToMultiaddr('http://example.localhost')

    const filtered = filterNonHTTPMultiaddrs([localAddr], false, true)

    expect(filtered.length).to.deep.equal(1)
  })

  it('filterNonHTTPMultiaddrs filters non-HTTP addresses', async function () {
    const addrs = [
      multiaddr('/ip4/123.123.123.123/tcp/1234/ws'),
      multiaddr('/ip4/123.123.123.123/tcp/1234/wss'),
      multiaddr('/ip4/123.123.123.123/tcp/1234/tls/ws'),
      multiaddr('/ip4/123.123.123.123/tls/ws'),
      multiaddr('/dns/localhost/tcp/1234/ws'),
      multiaddr('/dns/localhost/ws'),
      multiaddr('/dns/localhost/https/ws'),
      multiaddr('/dns/localhost/tls/ws'),
      multiaddr('/dns/localhost/tcp/1234/wss'),
      multiaddr('/dns/localhost/wss'),
      multiaddr('/dns/localhost/quic-v1/webtransport/certhash/uEiDmNOgNuICfKiuNAz90dP2by6ti_0dyTB7FtgDXKDVbyQ'),
      multiaddr('/dns/localhost/udp/1234/quic-v1/webtransport/certhash/uEiDmNOgNuICfKiuNAz90dP2by6ti_0dyTB7FtgDXKDVbyQ')
    ]

    expect(filterNonHTTPMultiaddrs(addrs, true, true)).to.have.lengthOf(0)
    expect(filterNonHTTPMultiaddrs(addrs, false, true)).to.have.lengthOf(0)
  })

  it('limitedResponse skips empty chunks and keeps a single byte view intact', async function () {
    const view = Uint8Array.from([1, 2, 3]).subarray(1, 2)
    const response = new Response(new ReadableStream({
      start (controller) {
        controller.enqueue(new Uint8Array(0))
        controller.enqueue(view)
        controller.enqueue(new Uint8Array(0))
        controller.close()
      }
    }))

    expect(await limitedResponse(response, 1)).to.equal(view)
  })

  it('limitedResponse accepts only empty chunks at a zero limit', async function () {
    const response = new Response(new ReadableStream({
      start (controller) {
        for (let i = 0; i < 500; i++) {
          controller.enqueue(new Uint8Array(0))
        }
        controller.close()
      }
    }))

    expect(await limitedResponse(response, 0)).to.have.lengthOf(0)
  })

  it('limitedResponse preserves fragmented bytes around large chunks at the exact limit', async function () {
    const expected = Uint8Array.from({ length: 8192 }, (_, i) => i % 251)
    const response = new Response(new ReadableStream({
      start (controller) {
        for (let i = 0; i < expected.length;) {
          const size = i === 513 ? 4096 : 1
          controller.enqueue(expected.subarray(i, i + size))
          controller.enqueue(new Uint8Array(0))
          i += size
        }
        controller.close()
      }
    }), { headers: { 'content-length': '1' } })

    expect(await limitedResponse(response, expected.length)).to.deep.equal(expected)
  })

  it('limitedResponse counts pending fragments and cancels on overflow without a length header', async function () {
    let cancelled = false
    const response = new Response(new ReadableStream({
      pull (controller) {
        controller.enqueue(new Uint8Array(1))
      },
      cancel () {
        cancelled = true
      }
    }))

    await expect(limitedResponse(response, 513)).to.eventually.be.rejected
      .with.property('message', 'Response body is greater than the limit (513), received 514 bytes.')
    expect(cancelled).to.equal(true)
    expect(response.body?.locked).to.equal(false)
  })

  it('limitedResponse propagates read failures and releases the reader', async function () {
    const error = new Error('read failed')
    const response = new Response(new ReadableStream({
      start (controller) {
        controller.enqueue(new Uint8Array(1))
      },
      pull (controller) {
        controller.error(error)
      }
    }))

    await expect(limitedResponse(response, 100)).to.eventually.be.rejected
      .that.equals(error)
    expect(response.body?.locked).to.equal(false)
  })

  it('limitedResponse throws an error when the content-length header is greater than the limit', async function () {
    const response = new Response('x'.repeat(1_000_000), {
      headers: {
        'content-length': '1000000'
      }
    })

    await expect(limitedResponse(response, 100)).to.eventually.be.rejected
      .with.property('message', 'Content-Length header (1000000) is greater than the limit (100).')
  })

  it('limitedResponse throws an error when the response body is greater than the limit', async function () {
    const response = new Response('x'.repeat(1_000_000), {
      headers: {
        'content-length': '100'
      }
    })

    await expect(limitedResponse(response, 100)).to.eventually.be.rejected
      .with.property('message', 'Response body is greater than the limit (100), received 1000000 bytes.')
  })

  it('limitedResponse handles aborted signals', async function () {
    const abortController = new AbortController()
    let pullCount = 0
    let cancelled = false

    const responseBody = new ReadableStream({
      start (controller) {
        controller.enqueue(Uint8Array.from([0]))
      },
      pull (controller) {
        pullCount++
        controller.enqueue(Uint8Array.from([0]))
        if (!abortController.signal.aborted && pullCount === 2) {
          abortController.abort()
        }
      },
      cancel () {
        cancelled = true
      }
    })

    await expect(limitedResponse(new Response(responseBody, {
      headers: {
        'content-length': '1000000'
      }
    }), 1_000_000, { signal: abortController.signal })).to.eventually.be.rejected
      .with.property('message', 'Response body read was aborted.')
    expect(cancelled).to.equal(true)
    expect(responseBody.locked).to.equal(false)
  })
})
