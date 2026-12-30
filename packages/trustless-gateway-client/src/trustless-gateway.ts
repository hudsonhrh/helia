import { NoEvictionError } from '@helia/interface'
import { uriToMultiaddr } from '@multiformats/uri-to-multiaddr'
import { base64 } from 'multiformats/bases/base64'
import { CID } from 'multiformats/cid'
import { identity } from 'multiformats/hashes/identity'
import { CustomProgressEvent } from 'progress-events'
import { fromString as uint8ArrayFromString } from 'uint8arrays/from-string'
import { DEFAULT_MAX_SIZE } from './index.ts'
import { limitedResponse } from './utils.ts'
import type { BlockBrokerConnectedProgressEvent, BlockBrokerConnectProgressEvent, BlockBrokerGetBlockProgressEvents, BlockBrokerReceiveBlockProgressEvent, BlockBrokerRequestBlockProgressEvent } from '@helia/interface'
import type { ComponentLogger, Logger } from 'birnam'
import type { ProgressOptions } from 'progress-events'

const TRANSPORT_IPFS_GATEWAY_HTTP_CODE = 0x0920

export interface TrustlessGatewayStats {
  attempts: number
  errors: number
  invalidBlocks: number
  successes: number
  pendingResponses?: number
}

export interface TransformRequestInit {
  (defaultReqInit: RequestInit): Promise<RequestInit> | RequestInit
}

export interface TrustlessGatewayComponents {
  logger: ComponentLogger
  transformRequestInit?: TransformRequestInit
  router: string
}

export interface GetRawBlockOptions extends ProgressOptions<BlockBrokerGetBlockProgressEvents> {
  signal?: AbortSignal

  /**
   * The maximum number of bytes to allow when fetching a raw block.
   *
   * @default 2_097_152 (2MiB)
   */
  maxSize?: number
}

/**
 * A `TrustlessGateway` keeps track of the number of attempts, errors, and
 * successes for a given gateway url so that we can prioritize gateways that
 * have been more reliable in the past, and ensure that requests are distributed
 * across all gateways within a given `TrustlessGatewayBlockBroker` instance.
 */
export class TrustlessGateway {
  public readonly url: URL
  public readonly fallback: boolean
  private readonly peer: CID

  /**
   * The number of times this gateway has been attempted to be used to fetch a
   * block. This includes successful, errored, and aborted attempts. By counting
   * even aborted attempts, slow gateways that are out-raced by others will be
   * considered less reliable.
   */
  #attempts = 0

  /**
   * The number of times this gateway has errored while attempting to fetch a
   * block. This includes `response.ok === false` and any other errors that
   * throw while attempting to fetch a block. This does not include aborted
   * attempts.
   */
  #errors = 0

  /**
   * The number of times this gateway has returned an invalid block. A gateway
   * that returns the wrong blocks for a CID should be considered for removal
   * from the list of gateways to fetch blocks from.
   */
  #invalidBlocks = 0

  /**
   * The number of times this gateway has successfully fetched a block.
   */
  #successes = 0

  /**
   * A map of pending responses for this gateway. This is used to ensure that
   * concurrent requests for the same multihash and byte limit share a fetch.
   */
  readonly #pendingResponses = new Map<string, Promise<Uint8Array>>()

  private readonly log: Logger
  private readonly transformRequestInit?: TransformRequestInit

  public readonly router: string

  constructor (url: URL | string, fallback: boolean, { logger, transformRequestInit, router }: TrustlessGatewayComponents) {
    this.url = url instanceof URL ? url : new URL(url)
    this.fallback = fallback
    this.transformRequestInit = transformRequestInit
    this.log = logger.forComponent(`helia:trustless-gateway-block-broker:${this.url.host}`)
    this.router = router
    this.peer = CID.createV1(TRANSPORT_IPFS_GATEWAY_HTTP_CODE, identity.digest(uint8ArrayFromString(this.url.toString())))
  }

  /**
   * This function returns a unique string for the multihash.bytes of the CID.
   *
   * Some useful resources for why this is needed can be found using the links below:
   *
   * - https://github.com/ipfs/helia/pull/503#discussion_r1572451331
   * - https://github.com/ipfs/kubo/issues/6815
   * - https://www.notion.so/pl-strflt/Handling-ambiguity-around-CIDs-9d5e14f6516f438980b01ef188efe15d#d9d45cd1ed8b4d349b96285de4aed5ab
   */
  #uniqueBlockId (cid: CID): string {
    const multihashBytes = cid.multihash.bytes
    return base64.encode(multihashBytes)
  }

  /**
   * Fetch a raw block from `this.url` following the specification defined at
   * https://specs.ipfs.tech/http-gateways/trustless-gateway/
   */
  async getRawBlock (cid: CID, options: GetRawBlockOptions = {}): Promise<Uint8Array> {
    const signal = options.signal
    if (signal?.aborted === true) {
      throw new NoEvictionError(`Signal to fetch raw block for CID ${cid} from gateway ${this.url} was aborted prior to fetch`)
    }

    // Share raw bytes across codecs, but never apply another caller's size limit.
    const maxSize = options.maxSize ?? DEFAULT_MAX_SIZE
    const blockId = this.#uniqueBlockId(cid)
    const key = maxSize === DEFAULT_MAX_SIZE ? blockId : `${blockId}:${maxSize}`
    const pending = this.#pendingResponses.get(key)
    let onAbort: (() => void) | undefined

    try {
      if (pending != null) {
        if (signal == null) {
          return await pending
        }

        // A waiting caller can stop waiting without cancelling the shared fetch.
        return await new Promise<Uint8Array>((resolve, reject) => {
          onAbort = () => { reject(signal.reason) }
          signal.addEventListener('abort', onAbort)
          void pending.then(resolve, reject)
        })
      }

      // Workaround for https://github.com/nodejs/node/issues/52635
      const innerController = new AbortController()
      if (signal != null) {
        onAbort = () => { innerController.abort() }
        signal.addEventListener('abort', onAbort)
      }

      this.#attempts++
      const response = this.#fetchRawBlock(cid, options, maxSize, innerController.signal)
      this.#pendingResponses.set(key, response)
      return await response
    } catch (cause: any) {
      // @ts-expect-error - TS thinks signal?.aborted can only be false now
      // because it was checked for true above.
      if (signal?.aborted === true) {
        throw new Error(`Fetching raw block for CID ${cid} from gateway ${this.url} was aborted`)
      }
      // Reliability measures gateway attempts, independent of how many
      // callers were waiting for this request.
      if (pending == null) {
        this.#errors++
      }
      throw new Error(`Unable to fetch raw block for CID ${cid} - ${cause.message}`)
    } finally {
      if (onAbort != null) {
        signal?.removeEventListener('abort', onAbort)
      }
      if (pending == null) {
        this.#pendingResponses.delete(key)
      }
    }
  }

  async #fetchRawBlock (cid: CID, options: GetRawBlockOptions, maxSize: number, signal: AbortSignal): Promise<Uint8Array> {
    const gwUrl = new URL(this.url.toString())
    gwUrl.pathname = `/ipfs/${cid.toString()}`
    gwUrl.search = '?format=raw'

    // Publish the pending promise before user callbacks can start another request.
    if (this.transformRequestInit != null || options.onProgress != null || this.log.enabled) {
      await Promise.resolve()
      signal.throwIfAborted()
    }

    const defaultReqInit: RequestInit = {
      signal,
      headers: {
        Accept: 'application/vnd.ipld.raw'
      },
      referrerPolicy: 'no-referrer',
      credentials: 'omit'
    }

    const reqInit: RequestInit = this.transformRequestInit != null ? await this.transformRequestInit(defaultReqInit) : defaultReqInit

    signal.throwIfAborted()

    // Validate transformed headers before emitting progress, even when logging is off.
    const logRequest = this.log.enabled
    if (logRequest || this.transformRequestInit != null) {
      const headers = new Headers(reqInit.headers)
      if (logRequest) {
        this.log(`sending request
%s %s HTTP/1.1
%s
`, reqInit.method ?? 'GET', gwUrl, [...headers.entries()].map(([key, value]) => `${key}: ${value}`).join('\n'))
      }
    }

    options.onProgress?.(new CustomProgressEvent<BlockBrokerConnectProgressEvent>('helia:block-broker:connect', {
      broker: 'trustless-gateway',
      type: 'connect',
      provider: this.peer,
      cid
    }))

    signal.throwIfAborted()
    const requestUrl = gwUrl.toString()
    const res = await fetch(requestUrl, reqInit)
    if (this.log.enabled) {
      this.log(`received response
HTTP/1.1 %d %s
%s
`, res.status, res.statusText, [...res.headers.entries()].map(([key, value]) => `${key}: ${value}`).join('\n'))
    }

    if (!res.ok) {
      throw new Error(`Unable to fetch raw block for CID ${cid} from gateway ${this.url}, received ${res.status} ${res.statusText}`)
    }

    options.onProgress?.(new CustomProgressEvent<BlockBrokerConnectedProgressEvent>('helia:block-broker:connected', connectedDetail(this.peer, requestUrl, cid)))

    options.onProgress?.(new CustomProgressEvent<BlockBrokerRequestBlockProgressEvent>('helia:block-broker:request-block', {
      broker: 'trustless-gateway',
      type: 'request-block',
      provider: this.peer,
      cid
    }))

    // limited Response ensures the body is less than 2MiB (or configurable maxSize)
    // see https://github.com/ipfs/helia/issues/790
    const body = await limitedResponse(res, maxSize, { signal, log: this.log })

    options.onProgress?.(new CustomProgressEvent<BlockBrokerReceiveBlockProgressEvent>('helia:block-broker:receive-block', {
      broker: 'trustless-gateway',
      type: 'receive-block',
      provider: this.peer,
      cid
    }))

    this.#successes++
    return body
  }

  /**
   * Encapsulate the logic for determining whether a gateway is considered
   * reliable, for prioritization. This is based on the number of successful attempts made
   * and the number of errors encountered.
   *
   * Unused gateways have 100% reliability; They will be prioritized over
   * gateways with a 100% success rate to ensure that we attempt all gateways.
   */
  reliability (): number {
    /**
     * if we have never tried to use this gateway, it is considered the most
     * reliable until we determine otherwise (prioritize unused gateways)
     */
    if (this.#attempts === 0) {
      return 1
    }

    if (this.#invalidBlocks > 0) {
      // this gateway may not be trustworthy..
      return -Infinity
    }

    /**
     * We have attempted the gateway, so we need to calculate the reliability
     * based on the number of attempts, errors, and successes. Gateways that
     * return a single error should drop their reliability score more than a
     * single success increases it.
     *
     * Play around with the below reliability function at https://www.desmos.com/calculator/d6hfhf5ukm
     */
    return this.#successes / (this.#attempts + (this.#errors * 3))
  }

  /**
   * Increment the number of invalid blocks returned by this gateway.
   */
  incrementInvalidBlocks (): void {
    this.#invalidBlocks++
  }

  getStats (): TrustlessGatewayStats {
    return {
      attempts: this.#attempts,
      errors: this.#errors,
      invalidBlocks: this.#invalidBlocks,
      successes: this.#successes,
      pendingResponses: this.#pendingResponses.size
    }
  }

  toString (): string {
    return `TrustlessGateway(${this.url})`
  }
}

// Most listeners only inspect the event type. Keep a per-event snapshot of
// the requested URL and parse its multiaddr only if a listener reads it.
function connectedDetail (provider: BlockBrokerConnectedProgressEvent['provider'], url: string, cid: CID): BlockBrokerConnectedProgressEvent {
  let address: BlockBrokerConnectedProgressEvent['address'] | string = url

  return {
    broker: 'trustless-gateway',
    type: 'connected',
    provider,
    get address () {
      if (typeof address === 'string') {
        address = uriToMultiaddr(address)
      }
      return address
    },
    set address (value) {
      address = value
    },
    cid
  }
}
