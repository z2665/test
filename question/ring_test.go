package spscreplay

import (
	"math/rand"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBasicEnqueueDequeue(t *testing.T) {
	r := NewRing[int](8)
	for i := 0; i < 8; i++ {
		r.Enqueue(i)
	}
	// dequeue 8
	for i := 0; i < 8; i++ {
		var x int
		if !r.TryDequeue(&x) {
			t.Fatalf("expected dequeue true at %d", i)
		}
		if x != i {
			t.Fatalf("got %d, want %d", x, i)
		}
	}
	// now empty
	var x int
	if r.TryDequeue(&x) {
		t.Fatalf("expected empty queue")
	}
}

func TestOverwriteOnFull(t *testing.T) {
	r := NewRing[int](4)
	for i := 0; i < 8; i++ {
		r.Enqueue(i)
	}
	// replay last 4 should be 4,5,6,7
	var got []int
	n := r.ReplayLast(10, func(v int) { got = append(got, v) })
	if n != 4 {
		t.Fatalf("replay count=%d, want 4", n)
	}
	want := []int{4, 5, 6, 7}
	if len(got) != len(want) {
		t.Fatalf("got len=%d want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("replay[%d]=%d want %d", i, got[i], want[i])
		}
	}
	if r.Produced() != 8 {
		t.Fatalf("produced=%d want 8", r.Produced())
	}
	if r.Overwritten() == 0 {
		t.Fatalf("expected some overwritten count > 0")
	}
}

func TestReplayWindowBounds(t *testing.T) {
	r := NewRing[int](5)
	for i := 1; i <= 3; i++ {
		r.Enqueue(i)
	}
	// replay last 10 -> only 3 available
	var got []int
	n := r.ReplayLast(10, func(v int) { got = append(got, v) })
	if n != 3 {
		t.Fatalf("replay count=%d want 3", n)
	}
	want := []int{1, 2, 3}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("replay[%d]=%d want %d", i, got[i], want[i])
		}
	}
}

func TestSPSCConcurConsumeAll(t *testing.T) {
	r := NewRing[int](200_000)
	var N = 100_000

	var wg sync.WaitGroup
	wg.Add(2)

	done := make(chan struct{})
	var actuallyDequeued atomic.Int64

	go func() {
		defer wg.Done()
		for i := 0; i < N; i++ {
			r.Enqueue(i)
		}
		close(done)
	}()

	go func() {
		defer wg.Done()
		var x int
		for {
			if r.TryDequeue(&x) {
				actuallyDequeued.Add(1)
				if actuallyDequeued.Load() >= int64(N) {
					break
				}
			} else {
				select {
				case <-done:

					for r.TryDequeue(&x) {
						actuallyDequeued.Add(1)
					}
					return
				default:
					runtime.Gosched()
				}
			}
		}
	}()

	wg.Wait()

	finalActuallyDequeued := actuallyDequeued.Load()
	finalProduced := r.Produced()
	overwritten := r.Overwritten()

	if overwritten != 0 {
		t.Fatalf("unexpected overwrite with large buffer: overwritten=%d", overwritten)
	}

	if finalActuallyDequeued != int64(N) {
		t.Fatalf("actually dequeued=%d want %d, produced=%d",
			finalActuallyDequeued, N, finalProduced)
	}

	t.Logf("Test passed: produced=%d, actually_dequeued=%d, overwritten=%d",
		finalProduced, finalActuallyDequeued, overwritten)
}

func TestConsumerLagWithOverwrite(t *testing.T) {
	r := NewRing[int](64)
	var N = 50_000

	var wg sync.WaitGroup
	wg.Add(2)

	var producerDone atomic.Bool

	// slow consumer to trigger overwrite
	go func() {
		defer wg.Done()
		for i := 0; i < N; i++ {
			r.Enqueue(i)
		}
		producerDone.Store(true)
	}()

	// slow consumer
	var consumed, gaps uint64
	go func() {
		defer wg.Done()
		var last int = -1
		var x int
		var noProgressCount int

		for {
			if r.TryDequeue(&x) {
				if last >= 0 && x != last+1 {
					gaps++
				}
				last = x
				atomic.AddUint64(&consumed, 1)
				noProgressCount = 0
				// artificial slowness
				if (x & 255) == 0 {
					time.Sleep(50 * time.Microsecond)
				}
			} else {

				if producerDone.Load() {
					noProgressCount++
					if noProgressCount > 1000 {
						break
					}
				}
				runtime.Gosched()
			}
		}
	}()

	wg.Wait()
	if r.Overwritten() == 0 {
		t.Fatalf("expected overwrite > 0 when consumer lags")
	}

	t.Logf("Test passed: consumed=%d, overwritten=%d, gaps=%d",
		consumed, r.Overwritten(), gaps)
}

func TestReplayConsistencyUnderConcurrentIO(t *testing.T) {
	r := NewRing[int](256)
	const N = 20_000

	var wg sync.WaitGroup
	wg.Add(3)

	// producer
	go func() {
		defer wg.Done()
		for i := 0; i < N; i++ {
			r.Enqueue(i)
		}
	}()

	// consumer
	go func() {
		defer wg.Done()
		var x int
		for {
			if r.TryDequeue(&x) {
				if x >= N-1 {
					return
				}
			} else {
				runtime.Gosched()
			}
		}
	}()

	// concurrent replayer
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			var last = -1
			var count int
			r.ReplayLast(128, func(v int) {
				// ensure non-decreasing and within plausible range
				if last != -1 && v < last {
					t.Errorf("replay not non-decreasing: %d -> %d", last, v)
				}
				last = v
				count++
			})
			if count > 128 {
				t.Errorf("replay count too large: %d", count)
			}
			time.Sleep(500 * time.Microsecond)
		}
	}()

	wg.Wait()
}

func TestEdgeCases(t *testing.T) {
	// capacity 1
	r := NewRing[int](1)
	r.Enqueue(42)
	r.Enqueue(43) // overwrite 42
	var got []int
	n := r.ReplayLast(10, func(v int) { got = append(got, v) })
	if n != 1 || got[0] != 43 {
		t.Fatalf("cap1 replay got=%v", got)
	}

	// k=0
	n = r.ReplayLast(0, func(v int) {})
	if n != 0 {
		t.Fatalf("k=0 replay should be 0, got %d", n)
	}
}

func TestRandomizedReplay(t *testing.T) {
	r := NewRing[int](128)
	rnd := rand.New(rand.NewSource(1))
	var produced int
	var consumed int
	var x int

	for step := 0; step < 5000; step++ {
		roll := rnd.Intn(100)
		switch {
		case roll < 60: // produce
			r.Enqueue(produced)
			produced++
		case roll < 85: // consume
			if r.TryDequeue(&x) {
				consumed++
			}
		default: // replay
			k := uint64(rnd.Intn(256))
			var prev = -1
			r.ReplayLast(k, func(v int) {
				if prev != -1 && v < prev {
					t.Fatalf("non-monotonic replay: %d -> %d", prev, v)
				}
				prev = v
			})
		}
	}

	if r.Produced() != uint64(produced) {
		t.Fatalf("Produced mismatch")
	}
}

func BenchmarkEnqueue(b *testing.B) {
	r := NewRing[int](1 << 16)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r.Enqueue(i)
	}
}

func BenchmarkTryDequeue(b *testing.B) {
	capacity := uint64(b.N)
	if capacity < 1024 {
		capacity = 1024
	}
	r := NewRing[int](capacity)
	// prefill
	for i := 0; i < b.N; i++ {
		r.Enqueue(i)
	}

	if r.Overwritten() > 0 {
		b.Fatalf("unexpected overwrite during prefill: overwritten=%d, capacity=%d, produced=%d",
			r.Overwritten(), r.Capacity(), r.Produced())
	}

	var x int
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !r.TryDequeue(&x) {
			b.Fatalf("failed to dequeue at iteration %d, capacity=%d, produced=%d, consumed=%d",
				i, r.Capacity(), r.Produced(), r.Consumed())
		}
	}
}

func BenchmarkSPSCThroughput(b *testing.B) {
	r := NewRing[int](1 << 16)
	b.ReportAllocs()
	b.ResetTimer()

	var stop atomic.Bool
	var produced atomic.Int64
	var consumed atomic.Int64
	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		i := 0
		for !stop.Load() {
			r.Enqueue(i)
			i++
		}
		produced.Add(int64(i))
	}()

	go func() {
		defer wg.Done()
		var x int
		c := 0
		for !stop.Load() {
			if r.TryDequeue(&x) {
				c++
			}
		}
		consumed.Add(int64(c))
	}()

	// run for benchmark duration
	b.StartTimer()
	time.Sleep(time.Duration(b.N) * time.Nanosecond) // scale to N to integrate with bench harness
	b.StopTimer()
	stop.Store(true)
	wg.Wait()

	b.SetBytes(consumed.Load() * int64(8)) // approx bytes per op for int
	b.ReportMetric(float64(produced.Load())/b.Elapsed().Seconds(), "enqueue/s")
	b.ReportMetric(float64(consumed.Load())/b.Elapsed().Seconds(), "dequeue/s")
}

func BenchmarkReplayLast(b *testing.B) {
	r := NewRing[int](1 << 14) // 16384
	// fill with increasing ints
	for i := 0; i < 1<<14; i++ {
		r.Enqueue(i)
	}
	b.ReportAllocs()
	b.ResetTimer()

	var sum int
	for i := 0; i < b.N; i++ {
		// Alternate replay sizes to simulate workloads
		k := uint64(64 + (i & 1023)) // 64..1087
		r.ReplayLast(k, func(v int) { sum += v })
	}
	_ = sum
}
