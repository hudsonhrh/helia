import { multiaddr } from '@multiformats/multiaddr'
import { uriToMultiaddr } from '@multiformats/uri-to-multiaddr'
import { expect } from 'aegir/chai'
import { defaultLogger } from 'birnam'
import { CID } from 'multiformats/cid'
import { filterNonHTTPMultiaddrs, findHttpGatewayProviders } from '../src/utils.ts'
import type { Routing } from '@helia/interface'
import type { Multiaddr } from '@multiformats/multiaddr'

describe('HTTP gateway provider selection', () => {
  const cid = CID.parse('bafkreiefnkxuhnq3536qo2i2w3tazvifek4mbbzb6zlq3ouhprjce5c3aq')
  const first = uriToMultiaddr('https://first.example')
  const second = uriToMultiaddr('https://second.example')
  const insecure = uriToMultiaddr('http://insecure.example')
  const local = uriToMultiaddr('http://127.0.0.1')

  async function select (providers: Multiaddr[][], allowInsecure = false, allowLocal = false): Promise<string[]> {
    const routing: Pick<Routing, 'findProviders'> = {
      async * findProviders () {
        for (const multiaddrs of providers) {
          yield { id: cid, multiaddrs, router: 'test', fallback: true }
        }
      }
    }

    const urls: string[] = []
    for await (const gateway of findHttpGatewayProviders(cid, routing as Routing, defaultLogger(), allowInsecure, allowLocal)) {
      expect(gateway.router).to.equal('test')
      expect(gateway.fallback).to.equal(true)
      urls.push(gateway.url.href)
    }
    return urls
  }

  it('skips unsuitable providers and uses the first allowed address of each in order', async () => {
    const ws = multiaddr('/ip4/1.2.3.4/tcp/4001/ws')
    const privateAddr = uriToMultiaddr('https://192.168.1.2')
    const providers = [[], [ws, local, insecure], [privateAddr, insecure, first, second], [second]]
    expect(await select(providers)).to.deep.equal(['https://first.example/', 'https://second.example/'])
  })

  it('respects independent permissions for local and insecure addresses', async () => {
    const providers = [[insecure, local, first]]
    expect(await select(providers, true, false)).to.deep.equal(['http://insecure.example/'])
    expect(await select(providers, false, true)).to.deep.equal(['http://127.0.0.1/'])
    expect(await select([[local, first]], true, false)).to.deep.equal(['https://first.example/'])
    expect(await select([[local, first]], true, true)).to.deep.equal(['http://127.0.0.1/'])
  })

  it('stops at the first match in discovery but returns every match from the filter', async () => {
    let reads = 0
    const addrs = [insecure, first, second]
    Object.defineProperty(addrs, 2, {
      get: () => {
        reads++
        return second
      }
    })
    expect(await select([addrs])).to.deep.equal(['https://first.example/'])
    expect(reads).to.equal(0)
    expect(filterNonHTTPMultiaddrs(addrs, false, false)).to.deep.equal([first, second])
    expect(reads).to.equal(1)
  })

  it('rejects addresses with trailing non-HTTP protocols even in local mode', async () => {
    const ws = multiaddr('/dns/localhost/https/ws')
    expect(await select([[ws, first]], false, true)).to.deep.equal(['https://first.example/'])
  })
})
