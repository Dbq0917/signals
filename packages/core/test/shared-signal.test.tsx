import { beforeEach, describe, expect, it, vi } from "vitest";
import {
	computed,
	effect,
	resetSharedChannelRegistry,
	SharedChannel,
	SharedChannelRegistry,
	SharedSignal,
	sharedSignal,
	createMemorySnapshotStore,
	createMemoryTransportPair,
	MemorySharedTransport,
	parseSharedSnapshot,
} from "@preact/signals-core";
import type { SharedRecord } from "@preact/signals-core";

interface FilterState {
	status: "pending" | "closed";
	dateRange: [string, string];
	keyword: string;
}

const KEY = "workbench.filters";

const initialFilters: FilterState = {
	status: "pending",
	dateRange: ["2026-12-01", "2026-12-02"],
	keyword: "",
};

function workerRecord(
	generation: number,
	patch: Partial<FilterState> = {}
): SharedRecord<FilterState> {
	return {
		format: 2,
		key: KEY,
		node: "worker",
		generation,
		value: { ...initialFilters, ...patch },
	};
}

describe("shared signals", () => {
	beforeEach(() => {
		resetSharedChannelRegistry();
	});

	it("重启接上最新值", () => {
		// 快照存储模拟主线程持有的最新快照 / 持久化状态。
		const store = createMemorySnapshotStore();

		// 旧上下文：主线程与统计 Worker 在同一把键的同一信道上协作。
		const mainRegistry = new SharedChannelRegistry();
		const mainFilters = sharedSignal<FilterState>(KEY, initialFilters, {
			registry: mainRegistry,
			node: "main",
			store,
			name: "workbench-filters",
		});
		const workerFilters = sharedSignal<FilterState>(KEY, initialFilters, {
			registry: mainRegistry,
			node: "worker-1",
			store,
		});

		// 用户先选好了日期区间。
		mainFilters.value = {
			...mainFilters.value,
			dateRange: ["2026-12-03", "2026-12-05"],
		};
		// 统计 Worker 把「待处理」改成「已关闭」。
		workerFilters.value = { ...workerFilters.value, status: "closed" };

		const latest = mainFilters.value;
		expect(latest).toEqual({
			status: "closed",
			dateRange: ["2026-12-03", "2026-12-05"],
			keyword: "",
		});
		// 主线程回到的就是 Worker 写入的新值，而不是旧副本。
		expect(workerFilters.value).toEqual(latest);

		// 旧上下文把最新记录留成快照。
		const snapshot = mainFilters.channel.snapshot();
		expect(snapshot.version).toBe(2);
		expect(snapshot.record.generation).toBe(2);

		// Worker 重启：全新上下文，手里只有最初的兜底条件和共享快照。
		const restartedRegistry = new SharedChannelRegistry();
		const restartedWorker = sharedSignal<FilterState>(KEY, initialFilters, {
			registry: restartedRegistry,
			node: "worker-restarted",
			store,
			name: "worker-filters-restarted",
		});

		// 重启后的第一帧就必须读到最新条件：状态是「已关闭」，日期还在。
		expect(restartedWorker.value).toEqual(latest);
		expect(restartedWorker.value.status).toBe("closed");
		expect(restartedWorker.value.dateRange).toEqual([
			"2026-12-03",
			"2026-12-05",
		]);
		expect(restartedWorker.channel.generation).toBe(2);

		// 接上最新代次之后，重启上下文的新写入继续递增而不是从初始值重来。
		restartedWorker.value = { ...restartedWorker.value, keyword: "发票" };
		expect(restartedWorker.channel.record?.generation).toBe(3);
		expect(restartedWorker.value.keyword).toBe("发票");
	});

	it("乱序更新不倒退", () => {
		const registry = new SharedChannelRegistry();
		const ordered = sharedSignal<number>("order", 0, {
			registry,
			node: "main",
		});
		const channel = ordered.channel;

		const observedValues: number[] = [];
		ordered.subscribe(value => {
			observedValues.push(value);
		});
		const committedGenerations: number[] = [];
		const unsubscribeChannel = channel.subscribe(commit => {
			committedGenerations.push(commit.record.generation);
		});

		const orderRecord = (generation: number): SharedRecord<number> => ({
			format: 2,
			key: "order",
			node: "worker",
			generation,
			value: generation * 10,
		});

		// 到达顺序故意打乱：5, 3, 1, 4, 2。
		expect(channel.receive(orderRecord(5))).toMatchObject({
			status: "buffered",
			generation: 5,
		});
		expect(channel.receive(orderRecord(3))).toMatchObject({
			status: "buffered",
			generation: 3,
		});
		// 缺口未补齐时，未来代次只在缓冲区里按代次有序等待，信号保持初始值。
		expect(channel.bufferedGenerations).toEqual([3, 5]);
		expect(ordered.value).toBe(0);

		const committedFirst = channel.receive(orderRecord(1));
		expect(committedFirst).toMatchObject({ status: "committed" });
		if (committedFirst.status === "committed") {
			expect(committedFirst.commit.record.generation).toBe(1);
		}
		// gen 1 收口后缺口 gen 2 仍在，gen 3/gen 5 继续等待，绝不提前盖值。
		expect(channel.bufferedGenerations).toEqual([3, 5]);
		expect(ordered.value).toBe(10);

		expect(channel.receive(orderRecord(4))).toMatchObject({
			status: "buffered",
			generation: 4,
		});
		expect(channel.bufferedGenerations).toEqual([3, 4, 5]);

		// 最后 gen 2 到达：按序收口 2 → 3 → 4 → 5。
		expect(channel.receive(orderRecord(2))).toMatchObject({
			status: "committed",
		});

		// 全部收口后：最终值是最高代次，提交顺序严格按代次。
		expect(ordered.value).toBe(50);
		expect(committedGenerations).toEqual([1, 2, 3, 4, 5]);
		// subscribe 会先回放初始值 0，之后每次提交都按 1→5 到达。
		expect(observedValues).toEqual([0, 10, 20, 30, 40, 50]);
		for (let index = 1; index < observedValues.length; index += 1) {
			expect(observedValues[index]).toBeGreaterThan(observedValues[index - 1]);
		}
		expect(channel.generation).toBe(5);
		expect(channel.bufferedGenerations).toEqual([]);

		unsubscribeChannel();
	});

	it("旧代次直接丢弃，重复远端帧不会让副作用跑两遍", () => {
		const registry = new SharedChannelRegistry();
		const filters = sharedSignal<FilterState>(KEY, initialFilters, {
			registry,
			node: "main",
		});
		// 用 computed 对齐 UI 的读法：只有 status 真正变化时副作用才应重跑。
		const status = computed(() => filters.value.status);
		const statusRuns = vi.fn();
		const disposeEffect = effect(() => {
			statusRuns(status.value);
		});
		const commitSpy = vi.fn();
		const unsubscribe = filters.channel.subscribe(commitSpy);

		// gen 2 先到，缺口 gen 1 未补齐，先缓冲。
		expect(
			filters.channel.receive(workerRecord(2, { status: "closed" })).status
		).toBe("buffered");
		expect(statusRuns).toHaveBeenCalledTimes(1);

		// gen 1 到达后按序收口 gen 1、gen 2。
		const first = filters.channel.receive(
			workerRecord(1, { dateRange: ["2026-12-03", "2026-12-05"] })
		);
		expect(first.status).toBe("committed");
		expect(filters.value.status).toBe("closed");
		expect(statusRuns.mock.calls.map(call => call[0])).toEqual([
			"pending",
			"closed",
		]);
		expect(commitSpy.mock.calls.map(call => call[0].record.generation)).toEqual(
			[1, 2]
		);

		// 传输层重放同一帧（at-least-once）：去重，不再提交、不再触发副作用。
		const duplicate = filters.channel.receive(
			workerRecord(2, { status: "closed" })
		);
		expect(duplicate.status).toBe("duplicate");

		// 另一个滞后节点的旧代次帧晚到：代次落后于游标，直接丢弃。
		const stale = filters.channel.receive({
			...workerRecord(1, { dateRange: ["2026-12-03", "2026-12-05"] }),
			node: "stale-worker",
		});
		expect(stale.status).toBe("stale");

		expect(statusRuns).toHaveBeenCalledTimes(2);
		expect(commitSpy).toHaveBeenCalledTimes(2);
		expect(filters.value.status).toBe("closed");

		unsubscribe();
		disposeEffect();
	});

	it("同一把键在注册表里只有一个信道，不同节点写入互相可见", () => {
		const registry = new SharedChannelRegistry();
		const main = sharedSignal<FilterState>(KEY, initialFilters, {
			registry,
			node: "main",
		});
		const worker = sharedSignal<FilterState>(KEY, initialFilters, {
			registry,
			node: "worker",
		});

		expect(registry.has(KEY)).toBe(true);
		expect(main.channel).toBe(worker.channel);
		expect(registry.channel(KEY)).toBe(main.channel);

		main.value = { ...main.value, keyword: "工单" };
		expect(worker.value.keyword).toBe("工单");

		worker.value = { ...worker.value, status: "closed" };
		expect(main.value.status).toBe("closed");
		expect(main.channel.record?.node).toBe("worker");
		expect(main.channel.record?.generation).toBe(2);
	});

	it("未显式指定节点号时，每个信号使用独立节点且同信道写入互相同步", () => {
		const registry = new SharedChannelRegistry();
		const first = sharedSignal<number>("implicit-node", 0, { registry });
		const second = sharedSignal<number>("implicit-node", 0, { registry });

		expect(first.channel).toBe(second.channel);
		expect(first.node).not.toBe(second.node);

		first.value = 11;
		expect(second.value).toBe(11);
		second.value = 22;
		expect(first.value).toBe(22);
	});

	it("主线程与 Worker 经跨线程传输连接时，本地写入即时同步且不等待确认", () => {
		const [mainTransport, workerTransport] =
			createMemoryTransportPair<FilterState>();
		const mainChannel = new SharedChannel<FilterState>({
			key: KEY,
			node: "main",
			transport: mainTransport,
			initial: initialFilters,
		});
		const workerChannel = new SharedChannel<FilterState>({
			key: KEY,
			node: "worker",
			transport: workerTransport,
			initial: initialFilters,
		});
		const main = new SharedSignal(mainChannel, initialFilters, {
			name: "main-filters",
		});
		const worker = new SharedSignal(workerChannel, initialFilters, {
			name: "worker-filters",
		});

		// Worker 把「待处理」改成「已关闭」，主线程立刻可见。
		worker.value = { ...worker.value, status: "closed" };
		expect(main.value.status).toBe("closed");
		expect(mainChannel.generation).toBe(1);
		expect(workerChannel.generation).toBe(1);

		// 主线程改日期，Worker 侧同样收敛。
		main.value = { ...main.value, dateRange: ["2026-12-20", "2026-12-21"] };
		expect(worker.value.dateRange).toEqual(["2026-12-20", "2026-12-21"]);
		expect(mainChannel.generation).toBe(2);
		expect(workerChannel.generation).toBe(2);
	});

	it("重启的新上下文通过 snapshot-request 先取最新快照", async () => {
		const [mainTransport] = createMemoryTransportPair<FilterState>({
			async: true,
		});
		const mainChannel = new SharedChannel<FilterState>({
			key: KEY,
			node: "main",
			transport: mainTransport,
			initial: initialFilters,
		});
		const main = new SharedSignal(mainChannel, initialFilters, {
			name: "main",
		});
		main.value = {
			...main.value,
			status: "closed",
			dateRange: ["2026-12-11", "2026-12-12"],
		};

		// Worker 重启：新建传输端点并接到仍持有最新记录的主线程信道。
		const restartedTransport = new MemorySharedTransport<FilterState>({
			async: true,
		});
		mainTransport.connect(restartedTransport);
		const restartedChannel = new SharedChannel<FilterState>({
			key: KEY,
			node: "worker-restarted",
			transport: restartedTransport,
			initial: initialFilters,
		});
		const restartedWorker = new SharedSignal(restartedChannel, initialFilters, {
			name: "worker-restarted",
		});

		// 新上下文起来先取最新快照，并在首帧前等待收口。
		const fetched = await restartedChannel.fetchSnapshot(1000);
		expect(fetched?.record.generation).toBe(1);

		expect(restartedWorker.value).toEqual(main.value);
		expect(restartedWorker.value.status).toBe("closed");
		expect(restartedWorker.value.dateRange).toEqual([
			"2026-12-11",
			"2026-12-12",
		]);
		expect(restartedChannel.generation).toBe(1);
	});

	it("新上下文启动时能认出旧格式快照", () => {
		const legacySnapshot = {
			version: 1,
			key: KEY,
			value: {
				status: "pending",
				dateRange: ["2026-11-01", "2026-11-30"],
				keyword: "历史筛选",
			},
			updatedAt: 1733000000000,
		};
		const registry = new SharedChannelRegistry();
		const restored = sharedSignal<FilterState>(KEY, initialFilters, {
			registry,
			node: "legacy-worker",
			snapshot: legacySnapshot,
		});

		// 旧格式里选过的日期必须被认出来并成为第一帧的值。
		expect(restored.value).toEqual(legacySnapshot.value);
		expect(restored.value.dateRange).toEqual(["2026-11-01", "2026-11-30"]);
		// 旧快照没有代次元数据，归一化为基准代次 0，后续写入从 1 递增。
		expect(restored.channel.generation).toBe(0);
		restored.value = { ...restored.value, status: "closed" };
		expect(restored.channel.record?.generation).toBe(1);

		// 解析器同时接受裸旧记录并拒绝无法识别的载荷。
		const flatLegacy = parseSharedSnapshot<FilterState>({
			key: KEY,
			value: initialFilters,
			node: "old-node",
		});
		expect(flatLegacy?.version).toBe(1);
		expect(flatLegacy?.record.node).toBe("old-node");
		expect(parseSharedSnapshot({ notASnapshot: true })).toBeNull();
	});

	it("默认注册表在同一运行时内复用信道，重置后相互隔离", () => {
		const first = sharedSignal<number>("global-shared", 1, { node: "a" });
		const second = sharedSignal<number>("global-shared", 1, { node: "b" });
		expect(first.channel).toBe(second.channel);

		first.value = 2;
		expect(second.value).toBe(2);

		resetSharedChannelRegistry();
		const restarted = sharedSignal<number>("global-shared", 1, { node: "c" });
		expect(restarted.channel).not.toBe(first.channel);
		expect(restarted.value).toBe(1);
	});
});
