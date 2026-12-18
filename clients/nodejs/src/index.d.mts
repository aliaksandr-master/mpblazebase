export const version: '1.0.0'

export type ErrorCode =
  | 'InvalidSchema' | 'ContractMismatch' | 'Unsupported' | 'Corrupt'
  | 'Conflict' | 'Backpressure' | 'OutOfSpace' | 'Sealed'
  | 'StaleOwner' | 'InvalidSnapshot' | 'UnknownOutcome' | 'Io'

export class BridgeError extends Error {
  constructor(code: ErrorCode)
  readonly code: ErrorCode
}

export interface OpenOptions {
  binary: string
  mutable?: boolean
  create?: boolean
  readOnly?: boolean
}

export interface Capabilities {
  readonly coreVersion: string
  readonly registryVersion: number
  readonly profile: 'append' | 'mutable'
  readonly operations: readonly string[]
  readonly functions: readonly string[]
}

export interface Price {
  coefficient: bigint
  scale: 4
}

export interface Trade {
  id: bigint
  price: Price | null
  timestampNs: bigint
  /** Required for mutable files, omitted for append-only files. */
  revision?: bigint
}

export interface Token {
  revision: bigint
  commitSeq: bigint
  opIndex: number
}

type Point = { row: Trade, token: Token | null } | null

export interface ColumnBatch {
  readonly ids: BigUint64Array
  readonly coefficients: Uint8Array
  readonly validity: Uint8Array
  readonly timestampsNs: BigInt64Array | null
  readonly scale: 4
  readonly workerNs: bigint
  price(index: number): Price | null
}

export class Client {
  private constructor()
  static open(path: string, options: OpenOptions): Promise<Client>
  readonly capabilities: Capabilities
  close(): Promise<void>
  [Symbol.asyncDispose](): Promise<void>

  insert(rows: readonly Trade[]): Promise<bigint>
  sync(): Promise<bigint>
  /** Aborting the wait does not revoke the write. Reuse its ticket to check durability. */
  barrier(ticket: bigint, options?: { signal?: AbortSignal }): Promise<bigint>
  get(id: bigint): Promise<Point>
  /** One snapshot, up to 8192 IDs. Each slot contains a hit, null or a per-key error. */
  multiGet(ids: readonly bigint[]): Promise<(Point | BridgeError)[]>
  patch(id: bigint, base: Token, revision: bigint, price: Price): Promise<bigint>
  total(): Promise<{ count: bigint, sum: Price | null }>
  scan(): Promise<Trade[]>
  /** Physically ordered append-only files. Late errors terminate iteration. */
  stream(size?: number): AsyncGenerator<Trade[], void, unknown>
  /** Set timestamps to false to read only IDs and nullable prices. */
  columnBatches(size?: number, timestamps?: boolean): AsyncGenerator<ColumnBatch, void, unknown>
  above(minimum: Price): Promise<Trade[]>
  idsAbove(minimum: Price): Promise<bigint[]>
  /** Use for-await or call return() on early exit to release the snapshot cursor. */
  batches(size?: number): AsyncGenerator<Trade[], void, unknown>
}
