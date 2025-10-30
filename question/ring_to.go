package spscreplay

import (
	"sync/atomic"
)

type Ring[T any] struct {
	cap uint64

	slots []slot[T]

	head        atomic.Uint64 // next to consume (logical seq)
	tail        atomic.Uint64 // next to produce (logical seq)
	consumedCnt atomic.Uint64
	overwCnt    atomic.Uint64
}

type slot[T any] struct {
	seq     atomic.Uint64 // logical sequence this slot currently holds
	payload T
}

const emptySeq = ^uint64(0) // MaxUint64 as empty marker

func NewRing[T any](cap uint64) *Ring[T] {
	return nil
}

func (r *Ring[T]) Capacity() uint64 { return r.cap }

func (r *Ring[T]) Produced() uint64 { return r.tail.Load() }

func (r *Ring[T]) Consumed() uint64 { return r.consumedCnt.Load() }

func (r *Ring[T]) Overwritten() uint64 { return r.overwCnt.Load() }

func (r *Ring[T]) Enqueue(v T) {

}

func (r *Ring[T]) TryDequeue(out *T) bool {
	return false
}

func (r *Ring[T]) ReplayLast(k uint64, visit func(T)) uint64 {
	return 0
}
