最近 K 条消息回放的 SPSC 无锁环形队列
业务背景

在流式日志/监控告警等实时系统中，存在单生产者单消费者（SPSC）的消息通道。要求在不阻塞生产的前提下，消费者或侧路读者能回放“最近 K 条消息”用于故障排查、状态追踪或快速预热。
环形队列容量固定，超过容量时允许覆盖最旧数据（覆盖策略），确保“最近 K 条”可被回放。
目标
设计并实现一个泛型 SPSC 无锁环形队列，支持：
单生产者入队（覆盖写策略，永不阻塞）
单消费者出队（尽快可见，顺序读取）
在不干扰生产/消费的情况下，回放最近 K 条消息（从旧到新）
达到指定正确性与性能目标，跑通提供的单元测试与基准测试。

包名：spscreplay
类型与构造
type Ring[T any] struct {
	cap uint64

	slots []slot[T]

	head        atomic.Uint64 
	tail        atomic.Uint64 
	consumedCnt atomic.Uint64
	overwCnt    atomic.Uint64
}

func NewRing[T any](cap uint64) *Ring[T]
创建容量为 cap 的环形缓冲区；cap<1 时视为 1。
容量固定不可变；允许 cap 非 2 的幂（实现可选择优化 2 的幂）。

基本能力
func (r *Ring[T]) Capacity() uint64
func (r *Ring[T]) Produced() uint64
func (r *Ring[T]) Consumed() uint64
func (r *Ring[T]) Overwritten() uint64

入队/出队（SPSC）
func (r *Ring[T]) Enqueue(v T)
单生产者调用；永不阻塞。
当队列满时覆盖最旧数据，并更新覆盖计数。
内存可见性：写入 payload 后再发布可见（release），消费者可 acquire 看到。
func (r *Ring[T]) TryDequeue(out *T) bool
单消费者调用；若有可用元素则写入 out 并返回 true，否则返回 false。
要求单调消费；当发现自己落后且已被覆盖时，应安全地跳过到当前槽的最近可用序列，避免读取脏数据。（可选：前移 head 并允许调用者统计精确丢失数）

回放能力（只读，不改变状态）
func (r *Ring[T]) ReplayLast(k uint64, visit func(T)) uint64
回放最近 k 条（不超过容量与现存元素数），从旧到新，对每条调用 visit。
允许“有洞”：如果窗口中某些序号已被覆盖或尚未可见，跳过这些条目。
返回实际回放条数。

并发模型与内存语义要求

固定一个生产者 goroutine 与一个消费者 goroutine 使用 Enqueue/TryDequeue；任何时候只有这两个角色调用各自方法。
回放方法可由消费者或第三方只读 goroutine 调用，但不得与入队/出队的角色冲突；回放不修改 ring 状态。
使用 sync/atomic 实现 release/acquire：生产者在写入 payload 后发布序号与 tail（release）；消费者/回放在读取 payload 之前通过读取序号或 tail（acquire）建立可见性。


面试官将提供一套测试与基准（与你的环境输出一致），面试者将被要求：
运行 go test ./... 与 go test -bench=. -benchmem
给出结果并分析是否达到目标
如未达标，定位瓶颈并优化（例如索引取模、无效内存屏障、回放回调成本）
评分要点

正确性：测试全通过，无数据竞争导致的错误（-race 可选）。
性能：达到或接近目标；能解释不同机器上的差异。
代码质量：清晰的内存语义、注释、无多余分配，边界处理得当。
工程性：API 易用、文档完善；可扩展性（加分项）与权衡取舍说明。