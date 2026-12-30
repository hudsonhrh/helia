import { getNetConfig, isPrivate } from '@libp2p/utils'
import { DNS, HTTP, HTTPS } from '@multiformats/multiaddr-matcher'
import { multiaddrToUri } from '@multiformats/multiaddr-to-uri'
import { Uint8ArrayList } from 'uint8arraylist'
import { concat as uint8ArrayConcat } from 'uint8arrays/concat'
import { TrustlessGateway } from './trustless-gateway.ts'
import type { TrustlessGatewayGetBlockProgressEvents } from './index.ts'
import type { TransformRequestInit } from './trustless-gateway.ts'
import type { Routing } from '@helia/interface'
import type { ComponentLogger, Logger, AbortOptions } from '@libp2p/interface'
import type { Multiaddr } from '@multiformats/multiaddr'
import type { CID } from 'multiformats/cid'
import type { ProgressOptions } from 'progress-events'

export function filterNonHTTPMultiaddrs (multiaddrs: Multiaddr[], allowInsecure: boolean, allowLocal: boolean): Multiaddr[] {
  return multiaddrs.filter(httpAddressFilter(allowInsecure, allowLocal))
}

function httpAddressFilter (allowInsecure: boolean, allowLocal: boolean): (ma: Multiaddr) => boolean {
  return ma => {
    if (HTTPS.matches(ma) || (allowInsecure && HTTP.matches(ma))) {
      if (allowLocal) {
        return true
      }

      if (DNS.matches(ma)) {
        return true
      }

      return isPrivate(ma) === false
    }

    // When allowInsecure is false and allowLocal is true, allow multiaddrs with
    // "127.0.0.1", "localhost", or any subdomain ending with ".localhost"
    if (!allowInsecure && allowLocal) {
      const { host } = getNetConfig(ma)

      if (host === '127.0.0.1' || host === 'localhost' || host.endsWith('.localhost')) {
        return true
      }
    }

    return false
  }
}

export interface FindHttpGatewayProvidersOptions extends AbortOptions, ProgressOptions<TrustlessGatewayGetBlockProgressEvents> {
  transformRequestInit?: TransformRequestInit
}

export async function * findHttpGatewayProviders (cid: CID, routing: Routing, logger: ComponentLogger, allowInsecure: boolean, allowLocal: boolean, options: FindHttpGatewayProvidersOptions = {}): AsyncGenerator<TrustlessGateway> {
  const accept = httpAddressFilter(allowInsecure, allowLocal)
  for await (const provider of routing.findProviders(cid, options)) {
    // In local-only HTTP mode getNetConfig also validates non-HTTP entries.
    // Keep reporting invalid network addresses even after the first match.
    const address = !allowInsecure && allowLocal
      ? provider.multiaddrs.filter(accept)[0]
      : provider.multiaddrs.find(accept)

    if (address == null) {
      continue
    }

    const uri = new URL(multiaddrToUri(address))

    yield new TrustlessGateway(uri, {
      logger,
      transformRequestInit: options.transformRequestInit,
      routing: provider.routing
    })
  }
}

interface LimitedResponseOptions {
  signal?: AbortSignal
  log?: Logger
}

/**
 * A function that handles ensuring the content-length header and the response body is less than a given byte limit.
 *
 * If the response contains a content-length header greater than the limit or the actual bytes returned are greater than
 * the limit, an error is thrown.
 */
export async function limitedResponse (response: Response, byteLimit: number, options?: LimitedResponseOptions): Promise<Uint8Array> {
  const { signal, log } = options ?? {}
  const contentLength = response.headers.get('content-length')
  if (contentLength != null) {
    const contentLengthNumber = parseInt(contentLength, 10)
    if (contentLengthNumber > byteLimit) {
      log?.error('content-length header (%d) is greater than the limit (%d)', contentLengthNumber, byteLimit)
      if (response.body != null) {
        await response.body.cancel().catch(err => {
          log?.error('error cancelling response body after content-length check - %e', err)
        })
      }
      throw new Error(`Content-Length header (${contentLengthNumber}) is greater than the limit (${byteLimit}).`)
    }
  }

  const reader = response.body?.getReader()
  if (reader == null) {
    // no body to consume if reader is null
    throw new Error('Response body is not readable')
  }

  // A typical block fits in one view or a short array. Only long
  // streams need a list of completed batches.
  const chunks: Uint8Array[] = []
  let completed: Uint8ArrayList | undefined
  let lastBatchAt = 0
  let received = 0

  try {
    while (true) {
      if (signal?.aborted === true) {
        throw new Error('Response body read was aborted.')
      }

      const { done, value } = await reader.read()
      if (done) {
        break
      }

      // Preserve validation of non-byte stream values. Check the limit
      // before flattening any list or copying a batch.
      const list = value instanceof Uint8Array ? undefined : new Uint8ArrayList(value)
      received += value.byteLength
      if (received > byteLimit) {
        throw new Error(`Response body is greater than the limit (${byteLimit}), received ${received} bytes.`)
      }
      if (value.byteLength === 0) {
        continue
      }

      chunks.push(list?.subarray() ?? value)

      // Count bytes across mixed sizes. Alternating tiny and ordinary
      // chunks should not keep thousands of backing buffers alive.
      if (chunks.length === 128) {
        completed = appendBatch(completed, chunks, received - lastBatchAt)
        chunks.length = 0
        lastBatchAt = received
      }
    }
  } finally {
    reader.cancel()
      .catch(err => {
        log?.error('error cancelling reader - %e', err)
      })
      .finally(() => {
        reader.releaseLock()
      })
  }

  if (completed != null) {
    completed.appendAll(chunks)
    return completed.subarray()
  }

  return chunks.length === 1 ? chunks[0] : uint8ArrayConcat(chunks)
}

function appendBatch (completed: Uint8ArrayList | undefined, chunks: Uint8Array[], size: number): Uint8ArrayList {
  const target = completed ?? new Uint8ArrayList()
  if (size <= 32 * 1024) {
    target.append(uint8ArrayConcat(chunks))
  } else {
    target.appendAll(chunks)
  }
  return target
}
