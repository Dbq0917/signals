/**
 * Shared signals with a generation-ordered cross-thread channel.
 *
 * The customer-service workbench keeps one filter object that the main thread
 * and a statistics Worker both read and write. The old setup gave every
 * context its own copy with no ordering metadata, so a late old frame could
 * overwrite a newer value and a restarted Worker always booted from the
 * initial conditions.
 *
 * This module fixes both the signal body (a reactive `Signal` facade) and the
 * channel that carries its writes. The protocol has four rules:
 *
 *  1. One key owns exactly one channel. `SharedChannelRegistry.channel`
 *     returns the same channel for a key within a runtime.
 *  2. Every write carries the writer's `node` id and a monotonically
 *     increasing `generation`, and the latest accepted record is retained as
 *     the channel's record (and serialized into snapshots).
 *  3. Records older than the committed generation are dropped. Out-of-order
 *     arrivals are buffered and flushed in generation order once the gap
 *     closes, so commits are always applied in order.
 *  4. Local writes apply immediately and never wait for a peer
 *     acknowledgement. Remote records are deduplicated by record identity
 *     and generation cursor, so redelivery never runs subscribers/effects
 *     twice.
 *
 * Snapshots are versioned. `parseSharedSnapshot` understands the current v2
 * shape as well as the legacy v1 shapes written before node/generation
 * metadata existed.
 */

import { signal } from "./index";
import type { Signal } from "./index";

export type SharedNodeId = string | number;

/** Current envelope format for a shared write record. */
export const SHARED_RECORD_FORMAT = 2;

/** Current snapshot format version. */
export const SHARED_SNAPSHOT_VERSION = 2;

/**
 * One write carried by a shared channel.
 *
 * `generation` is strictly increasing within the channel that owns `key`.
 * `node` identifies the context that produced the write (main thread, a
 * Worker, a restarted context, ...).
 */
export interface SharedRecord<T = unknown> {
	/** Envelope format. Legacy records are normalized to format `1`. */
	readonly format: number;
	/** The shared key this record belongs to. */
	readonly key: string;
	/** Node number of the writing context. */
	readonly node: SharedNodeId;
	/** Monotonically increasing generation for the key's channel. */
	readonly generation: number;
	/** The value written. */
	readonly value: T;
	/** Wall-clock timestamp of the write, when available. */
	readonly at?: number;
}

/**
 * A snapshot used to bootstrap a freshly started context (for example a
 * restarted Worker).
 */
export interface SharedSnapshot<T = unknown> {
	/** Snapshot format version (`2` current, `1` legacy). */
	readonly version: number;
	readonly key: string;
	/** The latest accepted record at the time the snapshot was taken. */
	readonly record: SharedRecord<T>;
	readonly savedAt?: number;
}

/** Wire messages transported between channels (for example over `postMessage`). */
export type SharedWireMessage<T = unknown> =
	| { readonly type: "write"; readonly record: SharedRecord<T> }
	| { readonly type: "snapshot"; readonly snapshot: SharedSnapshot<T> }
	| {
			readonly type: "snapshot-request";
			readonly key: string;
			readonly node: SharedNodeId;
	  };

/**
 * A minimal bidirectional message transport. Implementations adapt
 * `MessagePort`, a Worker `postMessage` boundary, or an in-memory relay.
 */
export interface SharedTransport<T = unknown> {
	send(message: SharedWireMessage<T>): void;
	onMessage(handler: (message: SharedWireMessage<T>) => void): () => void;
}

/** Persistence for snapshots so a restarted context can fetch the latest one. */
export interface SharedSnapshotStore {
	load(key: string): unknown;
	save(key: string, snapshot: SharedSnapshot): void;
}

export type SharedCommitSource = "local" | "remote" | "snapshot";

/** A record that passed the ordering gate and was committed to the channel. */
export interface SharedChannelCommit<T = unknown> {
	readonly record: SharedRecord<T>;
	readonly source: SharedCommitSource;
}

export type SharedReceiveStatus =
	| { readonly status: "committed"; readonly commit: SharedChannelCommit }
	| { readonly status: "buffered"; readonly generation: number }
	| { readonly status: "duplicate"; readonly generation: number }
	| { readonly status: "stale"; readonly generation: number }
	| { readonly status: "ignored"; readonly reason: string };

export interface SharedChannelOptions<T = unknown> {
	readonly key: string;
	/** This channel's node id. Defaults to a unique generated id. */
	readonly node?: SharedNodeId;
	/** Value used when no snapshot is available. */
	readonly initial?: T;
	/** Cross-thread transport. When omitted the channel is in-process only. */
	readonly transport?: SharedTransport<T>;
	/** Snapshot persistence consulted when the channel starts. */
	readonly store?: SharedSnapshotStore;
	/** Explicit bootstrap snapshot (current or legacy format). */
	readonly snapshot?: unknown;
	/** Clock used for record timestamps. */
	readonly now?: () => number;
	/** Reports errors thrown by transport handlers or listeners. */
	readonly onError?: (error: unknown) => void;
}

export interface SharedSignalOptions<T> {
	readonly node?: SharedNodeId;
	readonly name?: string;
	readonly registry?: SharedChannelRegistry;
	readonly transport?: SharedTransport<T>;
	readonly store?: SharedSnapshotStore;
	readonly snapshot?: unknown;
	readonly now?: () => number;
	readonly onError?: (error: unknown) => void;
}

function isObject(value: unknown): value is Record<string, unknown> {
	return typeof value === "object" && value !== null;
}

function recordIdentity(record: SharedRecord): string {
	return `${record.format}:${record.key}:${String(record.node)}:${record.generation}`;
}

function toNodeId(value: unknown, fallback: SharedNodeId): SharedNodeId {
	return typeof value === "string" || typeof value === "number"
		? value
		: fallback;
}

function toGeneration(value: unknown): number {
	const parsed =
		typeof value === "number"
			? value
			: typeof value === "string"
				? Number(value)
				: NaN;
	return Number.isInteger(parsed) && parsed >= 0 ? parsed : 0;
}

function toTimestamp(value: unknown): number | undefined {
	return typeof value === "number" && Number.isFinite(value)
		? value
		: undefined;
}

function isWireMessage(value: unknown): value is SharedWireMessage<unknown> {
	return (
		isObject(value) &&
		(value.type === "write" ||
			value.type === "snapshot" ||
			value.type === "snapshot-request")
	);
}

/** Generate a process-unique node id for a context that has no explicit one. */
let sharedNodeCounter = 0;
export function createNodeId(prefix = "node"): string {
	sharedNodeCounter += 1;
	return `${prefix}-${sharedNodeCounter}-${Math.random().toString(36).slice(2, 8)}`;
}

/**
 * Normalize a record-like payload into a {@link SharedRecord}. Missing
 * node/generation metadata from legacy payloads gets safe defaults.
 */
export function parseSharedRecord<T = unknown>(
	input: unknown,
	keyFallback?: string
): SharedRecord<T> | null {
	if (!isObject(input) || !("value" in input)) {
		return null;
	}
	const key = typeof input.key === "string" ? input.key : keyFallback;
	if (key === undefined) {
		return null;
	}
	return {
		format:
			typeof input.format === "number" ? input.format : SHARED_RECORD_FORMAT,
		key,
		node: toNodeId(input.node, "legacy"),
		generation: toGeneration(input.generation),
		value: input.value as T,
		at: toTimestamp(input.at ?? input.updatedAt),
	};
}

/**
 * Parse a snapshot in either the current v2 shape or a legacy shape.
 *
 * Recognized legacy forms:
 *  - `{ version: 1, key, value, node?, generation?, updatedAt? }`
 *  - `{ version: 1, key, record: SharedRecord-like }`
 *  - a flat record `{ key, value, node?, generation? }` without a version.
 *
 * Returns `null` when the payload cannot be recognized.
 */
export function parseSharedSnapshot<T = unknown>(
	input: unknown,
	keyFallback?: string
): SharedSnapshot<T> | null {
	if (!isObject(input)) {
		return null;
	}
	const key = typeof input.key === "string" ? input.key : keyFallback;

	if (input.version === SHARED_SNAPSHOT_VERSION && isObject(input.record)) {
		const record = parseSharedRecord<T>(input.record, key);
		if (!record) {
			return null;
		}
		return {
			version: SHARED_SNAPSHOT_VERSION,
			key: record.key,
			record,
			savedAt: toTimestamp(input.savedAt),
		};
	}

	if (input.version === 1) {
		if (isObject(input.record)) {
			const record = parseSharedRecord<T>(input.record, key);
			if (record) {
				return {
					version: 1,
					key: record.key,
					record,
					savedAt: toTimestamp(input.savedAt),
				};
			}
		}
		const record = parseSharedRecord<T>({ ...input, format: 1 }, key);
		if (record) {
			return {
				version: 1,
				key: record.key,
				record,
				savedAt: toTimestamp(input.updatedAt ?? input.savedAt),
			};
		}
		return null;
	}

	if ("value" in input) {
		const record = parseSharedRecord<T>({ ...input, format: 1 }, key);
		if (record) {
			return { version: 1, key: record.key, record };
		}
	}

	return null;
}

/** In-memory snapshot store, useful for tests and single-process restarts. */
export function createMemorySnapshotStore(
	initial?: Record<string, unknown>
): SharedSnapshotStore {
	const snapshots = new Map<string, unknown>(Object.entries(initial ?? {}));
	return {
		load: key => snapshots.get(key),
		save: (key, snapshot) => {
			snapshots.set(key, snapshot);
		},
	};
}

/** Snapshot store backed by `localStorage` (main-thread/browser contexts). */
export function createLocalStorageSnapshotStore(
	storage?: Storage
): SharedSnapshotStore {
	const webStorage =
		storage ?? (globalThis as { localStorage?: Storage }).localStorage;
	if (!webStorage) {
		throw new Error(
			"createLocalStorageSnapshotStore: localStorage is not available"
		);
	}
	const prefix = "preact-signals:shared:";
	return {
		load: key => {
			const raw = webStorage.getItem(prefix + key);
			return raw === null ? undefined : (JSON.parse(raw) as unknown);
		},
		save: (key, snapshot) => {
			webStorage.setItem(prefix + key, JSON.stringify(snapshot));
		},
	};
}

/**
 * An in-memory transport pair. Messages are delivered synchronously by
 * default; pass `{ async: true }` to emulate the task-queued delivery of
 * `postMessage`.
 */
export class MemorySharedTransport<T = unknown> implements SharedTransport<T> {
	private peer: MemorySharedTransport<T> | undefined;
	private handler: ((message: SharedWireMessage<T>) => void) | undefined;
	private readonly asyncDelivery: boolean;

	constructor(options?: { readonly async?: boolean }) {
		this.asyncDelivery = options?.async ?? false;
	}

	connect(peer: MemorySharedTransport<T>): void {
		this.peer = peer;
		peer.peer = this;
	}

	onMessage(handler: (message: SharedWireMessage<T>) => void): () => void {
		this.handler = handler;
		return () => {
			if (this.handler === handler) {
				this.handler = undefined;
			}
		};
	}

	send(message: SharedWireMessage<T>): void {
		const peer = this.peer;
		const handler = peer?.handler;
		if (!peer || !handler) {
			return;
		}
		if (this.asyncDelivery) {
			queueMicrotask(() => handler(message));
		} else {
			handler(message);
		}
	}
}

/** Create a connected pair of in-memory transports. */
export function createMemoryTransportPair<T = unknown>(options?: {
	readonly async?: boolean;
}): readonly [MemorySharedTransport<T>, MemorySharedTransport<T>] {
	const first = new MemorySharedTransport<T>(options);
	const second = new MemorySharedTransport<T>(options);
	first.connect(second);
	return [first, second];
}

/** Structural shape of a `MessagePort`/Worker-like message boundary. */
export interface SharedMessagePortLike {
	postMessage(message: unknown): void;
	addEventListener?(
		type: "message",
		listener: (event: { data: unknown }) => void
	): void;
	removeEventListener?(
		type: "message",
		listener: (event: { data: unknown }) => void
	): void;
	onmessage?: ((event: { data: unknown }) => void) | null;
}

/** Adapt a `MessagePort`, `Worker`, or any `postMessage` boundary to a transport. */
export function createPortTransport<T = unknown>(
	port: SharedMessagePortLike
): SharedTransport<T> {
	return {
		send: message => {
			port.postMessage(message);
		},
		onMessage: handler => {
			const listener = (event: { data: unknown }) => {
				if (isWireMessage(event.data)) {
					handler(event.data as SharedWireMessage<T>);
				}
			};
			if (port.addEventListener) {
				port.addEventListener("message", listener);
				return () => port.removeEventListener?.("message", listener);
			}
			const previous = port.onmessage ?? null;
			port.onmessage = event => {
				previous?.(event);
				listener(event);
			};
			return () => {
				port.onmessage = previous;
			};
		},
	};
}

/**
 * The ordered channel for one key.
 *
 * The channel owns the generation cursor, the retained record, the
 * out-of-order buffer and the deduplication set. It is framework agnostic:
 * {@link SharedSignal} binds a reactive core signal to it, while
 * `subscribe` exposes committed records for any other side effects.
 */
export class SharedChannel<T = unknown> {
	readonly key: string;
	readonly node: SharedNodeId;

	private readonly transport?: SharedTransport<T>;
	private readonly store?: SharedSnapshotStore;
	private readonly now: () => number;
	private readonly onError?: (error: unknown) => void;
	private readonly initial?: T;

	private currentRecord: SharedRecord<T> | null = null;
	private cursor = 0;
	private readonly buffer = new Map<number, SharedRecord<T>>();
	private readonly appliedIdentities = new Set<string>();
	private readonly listeners = new Set<
		(commit: SharedChannelCommit<T>) => void
	>();
	private detachTransport: (() => void) | undefined;
	private closed = false;

	constructor(options: SharedChannelOptions<T>) {
		this.key = options.key;
		this.node = options.node ?? createNodeId();
		this.transport = options.transport;
		this.store = options.store;
		this.now = options.now ?? (() => Date.now());
		this.onError = options.onError;
		this.initial = options.initial;

		if (this.transport) {
			this.detachTransport = this.transport.onMessage(message => {
				try {
					this.handleWire(message);
				} catch (error) {
					this.reportError(error);
				}
			});
		}

		// A freshly started context fetches the latest snapshot before its
		// first read. Explicit injection wins; otherwise consult the store.
		const bootstrap =
			options.snapshot !== undefined
				? options.snapshot
				: this.store?.load(this.key);
		const restored =
			bootstrap === undefined || bootstrap === null
				? null
				: this.restore(bootstrap);

		if (!restored && options.initial !== undefined) {
			// No snapshot to boot from: seed generation 0 with the initial value.
			this.currentRecord = {
				format: SHARED_RECORD_FORMAT,
				key: this.key,
				node: this.node,
				generation: 0,
				value: options.initial,
				at: this.now(),
			};
		}
	}

	/** Highest generation committed in order. */
	get generation(): number {
		return this.cursor;
	}

	/** The single latest retained record ("留一条记录"). */
	get record(): SharedRecord<T> | null {
		return this.currentRecord;
	}

	/** Latest committed value, or `undefined` when nothing has been written. */
	get value(): T | undefined {
		return this.currentRecord?.value;
	}

	/** Generations currently held in the out-of-order buffer, ascending. */
	get bufferedGenerations(): number[] {
		const generations: number[] = [];
		this.buffer.forEach((_record, generation) => {
			generations.push(generation);
		});
		return generations.sort((a, b) => a - b);
	}

	/** Subscribe to records after they pass the ordering gate. */
	subscribe(listener: (commit: SharedChannelCommit<T>) => void): () => void {
		this.listeners.add(listener);
		return () => {
			this.listeners.delete(listener);
		};
	}

	/**
	 * Apply a local write immediately and publish it.
	 *
	 * This never waits for a peer acknowledgement: the local commit happens
	 * synchronously and the record is handed to the transport afterwards.
	 */
	write(
		value: T,
		meta: { node?: SharedNodeId; at?: number } = {}
	): SharedRecord<T> {
		if (this.closed) {
			throw new Error(`SharedChannel "${this.key}" is closed`);
		}
		const record: SharedRecord<T> = {
			format: SHARED_RECORD_FORMAT,
			key: this.key,
			node: meta.node ?? this.node,
			generation: this.cursor + 1,
			value,
			at: meta.at ?? this.now(),
		};
		this.commit(record, "local");
		this.publish({ type: "write", record });
		return record;
	}

	/**
	 * Feed a record or wire message arriving from a peer.
	 *
	 * Returns what happened: committed (and possibly drained buffered records),
	 * buffered for a future generation, duplicate/stale and dropped, or
	 * ignored for an unrelated/unsupported message.
	 */
	receive(input: SharedRecord<T> | SharedWireMessage<T>): SharedReceiveStatus {
		const message: SharedWireMessage<T> = isWireMessage(input)
			? (input as SharedWireMessage<T>)
			: { type: "write", record: input as SharedRecord<T> };
		return this.handleWire(message);
	}

	/** Build a current-format snapshot of the latest record. */
	snapshot(): SharedSnapshot<T> {
		const snapshot = this.buildSnapshot();
		this.store?.save(this.key, snapshot);
		return snapshot;
	}

	/**
	 * Restore a snapshot (current or legacy format).
	 *
	 * A snapshot older than the already committed generation is rejected so a
	 * late snapshot response cannot move the channel backwards. Returns the
	 * normalized snapshot when applied, otherwise `null`.
	 */
	restore(input: unknown): SharedSnapshot<T> | null {
		const snapshot = parseSharedSnapshot<T>(input, this.key);
		if (!snapshot) {
			return null;
		}
		const record = snapshot.record;
		if (this.currentRecord !== null && record.generation <= this.cursor) {
			return null;
		}
		this.commit(record, "snapshot");
		// Canonicalize persisted state to the current format (legacy migration).
		this.store?.save(this.key, this.buildSnapshot());
		return snapshot;
	}

	/** Ask connected peers to send their latest snapshot. */
	requestSnapshot(): void {
		this.publish({ type: "snapshot-request", key: this.key, node: this.node });
	}

	/** Send this channel's latest snapshot to connected peers. */
	sendSnapshot(): void {
		this.publish({ type: "snapshot", snapshot: this.buildSnapshot() });
	}

	/**
	 * Ask connected peers for their latest snapshot and resolve once it has
	 * been applied to this channel.
	 *
	 * A restarted context can await this before its first frame so it boots
	 * from the newest state instead of the initial conditions. Resolves with
	 * `null` when no snapshot arrives before the optional `timeoutMs`.
	 */
	fetchSnapshot(timeoutMs?: number): Promise<SharedSnapshot<T> | null> {
		return new Promise(resolve => {
			let settled = false;
			let timer: ReturnType<typeof setTimeout> | undefined;
			const unsubscribe = this.subscribe(commit => {
				if (commit.source !== "snapshot" || settled) {
					return;
				}
				settled = true;
				unsubscribe();
				if (timer !== undefined) {
					clearTimeout(timer);
				}
				resolve(this.currentRecord ? this.buildSnapshot() : null);
			});
			if (timeoutMs !== undefined) {
				timer = setTimeout(() => {
					if (settled) {
						return;
					}
					settled = true;
					unsubscribe();
					resolve(null);
				}, timeoutMs);
			}
			this.requestSnapshot();
		});
	}

	/** Detach the transport and drop buffered state and listeners. */
	close(): void {
		this.closed = true;
		this.detachTransport?.();
		this.detachTransport = undefined;
		this.buffer.clear();
		this.listeners.clear();
	}

	private buildSnapshot(): SharedSnapshot<T> {
		if (this.currentRecord) {
			return {
				version: SHARED_SNAPSHOT_VERSION,
				key: this.key,
				record: this.currentRecord,
				savedAt: this.now(),
			};
		}
		return {
			version: SHARED_SNAPSHOT_VERSION,
			key: this.key,
			record: {
				format: SHARED_RECORD_FORMAT,
				key: this.key,
				node: this.node,
				generation: this.cursor,
				value: this.initial as T,
				at: this.now(),
			},
			savedAt: this.now(),
		};
	}

	private publish(message: SharedWireMessage<T>): void {
		this.transport?.send(message);
	}

	private reportError(error: unknown): void {
		if (this.onError) {
			this.onError(error);
		} else {
			throw error;
		}
	}

	private handleWire(message: SharedWireMessage<T>): SharedReceiveStatus {
		switch (message.type) {
			case "snapshot-request": {
				if (message.key === this.key) {
					this.sendSnapshot();
				}
				return { status: "ignored", reason: "snapshot-request" };
			}
			case "snapshot": {
				const snapshot = this.restore(message.snapshot);
				if (!snapshot) {
					if (this.currentRecord) {
						return {
							status: "stale",
							generation: message.snapshot.record.generation,
						};
					}
					return { status: "ignored", reason: "unrecognized-snapshot" };
				}
				return {
					status: "committed",
					commit: { record: snapshot.record, source: "snapshot" },
				};
			}
			case "write":
				return this.acceptRecord(message.record);
		}
	}

	private acceptRecord(record: SharedRecord<T>): SharedReceiveStatus {
		if (record.key !== this.key) {
			return { status: "ignored", reason: "key-mismatch" };
		}
		const identity = recordIdentity(record);
		if (this.appliedIdentities.has(identity)) {
			return { status: "duplicate", generation: record.generation };
		}
		// 旧代次直接丢：晚到的旧帧永远不能盖回新值。
		if (record.generation <= this.cursor) {
			return { status: "stale", generation: record.generation };
		}
		if (record.generation === this.cursor + 1) {
			const commit = this.commit(record, "remote");
			this.drainBuffer();
			return { status: "committed", commit };
		}
		// 乱序到达：先收口进缓冲区，等缺口补齐后按代次提交。
		this.buffer.set(record.generation, record);
		return { status: "buffered", generation: record.generation };
	}

	private drainBuffer(): void {
		while (true) {
			const next = this.buffer.get(this.cursor + 1);
			if (!next) {
				return;
			}
			this.buffer.delete(this.cursor + 1);
			if (this.appliedIdentities.has(recordIdentity(next))) {
				continue;
			}
			this.commit(next, "remote");
		}
	}

	private commit(
		record: SharedRecord<T>,
		source: SharedCommitSource
	): SharedChannelCommit<T> {
		this.appliedIdentities.add(recordIdentity(record));
		this.cursor = record.generation;
		this.currentRecord = record;
		const commit: SharedChannelCommit<T> = { record, source };
		for (const listener of this.listeners) {
			listener(commit);
		}
		return commit;
	}
}

/**
 * Registry guaranteeing one channel per key within a runtime.
 *
 * The main thread and each Worker have their own registry/realm; transports
 * bridge the channel instances across the thread boundary. Inside one realm
 * every `sharedSignal(key)` call shares the same channel.
 */
export class SharedChannelRegistry {
	private readonly channels = new Map<string, SharedChannel<unknown>>();

	channel<T>(key: string, options?: SharedChannelOptions<T>): SharedChannel<T> {
		const existing = this.channels.get(key);
		if (existing) {
			return existing as SharedChannel<T>;
		}
		const created = new SharedChannel<T>({ key, ...options });
		this.channels.set(key, created as SharedChannel<unknown>);
		return created;
	}

	has(key: string): boolean {
		return this.channels.has(key);
	}

	delete(key: string): boolean {
		const channel = this.channels.get(key);
		channel?.close();
		return this.channels.delete(key);
	}

	/** Close and drop every channel (mainly for test isolation). */
	clear(): void {
		for (const channel of this.channels.values()) {
			channel.close();
		}
		this.channels.clear();
	}
}

/** Process-wide default registry: the single channel table for this realm. */
export const sharedChannelRegistry = new SharedChannelRegistry();

/** Get (or create) the singleton channel for `key` in the default registry. */
export function getSharedChannel<T = unknown>(
	key: string,
	options?: SharedChannelOptions<T>
): SharedChannel<T> {
	return sharedChannelRegistry.channel<T>(key, options);
}

/** Reset the default registry (test helper). */
export function resetSharedChannelRegistry(): void {
	sharedChannelRegistry.clear();
}

/** Options for binding a reactive signal to an existing channel. */
export interface SharedSignalBindingOptions {
	readonly node?: SharedNodeId;
	readonly name?: string;
}

/**
 * A reactive signal backed by a {@link SharedChannel}.
 *
 * Reads track the underlying core `Signal`, so `effect`, `computed` and
 * framework bindings react to remote commits exactly like a plain signal.
 * Writes update the local signal first (synchronous, no ack) and then stamp
 * and publish a record through the channel.
 */
export class SharedSignal<T> {
	readonly #channel: SharedChannel<T>;
	readonly #node: SharedNodeId;
	readonly #inner: Signal<T>;
	readonly #unsubscribeChannel: () => void;

	constructor(
		channel: SharedChannel<T>,
		initial: T,
		options: SharedSignalBindingOptions = {}
	) {
		this.#channel = channel;
		this.#node = options.node ?? createNodeId();
		this.#inner = signal<T>(channel.value ?? initial, {
			name: options.name ?? `shared:${channel.key}`,
		});
		this.#unsubscribeChannel = channel.subscribe(commit => {
			// Writes from this node already updated the inner signal synchronously;
			// only commit records produced by other nodes/contexts.
			if (commit.record.node === this.#node) {
				return;
			}
			if (!Object.is(this.#inner.peek(), commit.record.value)) {
				this.#inner.value = commit.record.value;
			}
		});
	}

	/** The channel this signal is bound to. */
	get channel(): SharedChannel<T> {
		return this.#channel;
	}

	/** The node id this signal writes as. */
	get node(): SharedNodeId {
		return this.#node;
	}

	get key(): string {
		return this.#channel.key;
	}

	get value(): T {
		return this.#inner.value;
	}

	set value(next: T) {
		// Local write takes effect immediately; no waiting for peer confirmation.
		this.#inner.value = next;
		this.#channel.write(next, { node: this.#node });
	}

	/** Read without tracking (delegates to the underlying signal). */
	peek(): T {
		return this.#inner.peek();
	}

	/** Subscribe to value changes (delegates to the underlying signal). */
	subscribe(fn: (value: T) => void): () => void {
		return this.#inner.subscribe(fn);
	}

	/** Detach from the channel. The underlying signal keeps its last value. */
	dispose(): void {
		this.#unsubscribeChannel();
	}
}

/**
 * Create a {@link SharedSignal} for `key`, using the given registry's
 * singleton channel (the process-wide registry by default).
 */
export function sharedSignal<T>(
	key: string,
	initial: T,
	options: SharedSignalOptions<T> = {}
): SharedSignal<T> {
	const registry = options.registry ?? sharedChannelRegistry;
	const channel = registry.channel<T>(key, {
		key,
		node: options.node,
		initial,
		transport: options.transport,
		store: options.store,
		snapshot: options.snapshot,
		now: options.now,
		onError: options.onError,
	});
	return new SharedSignal<T>(channel, initial, {
		node: options.node,
		name: options.name,
	});
}

/** Alias for {@link sharedSignal} for callers that prefer the `create*` name. */
export const createSharedSignal = sharedSignal;
