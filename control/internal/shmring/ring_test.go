package shmring

import (
	"encoding/binary"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"unsafe"
)

func mmapFile(path string) ([]byte, error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	return syscall.Mmap(int(f.Fd()), 0, int(fi.Size()), syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
}

func unmap(b []byte) { _ = syscall.Munmap(b) }

// createRingFile builds a fresh ring file the way the C++ engine's create()
// does, so the Go producer + a Go consumer can be tested without the daemon.
func createRingFile(t *testing.T, path string, capacity uint64) {
	t.Helper()
	size := int64(dataOffset + capacity*slotSize)
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(size); err != nil {
		t.Fatal(err)
	}
	f.Close()
	b, err := mmapFile(path)
	if err != nil {
		t.Fatal(err)
	}
	binary.LittleEndian.PutUint32(b[offMagic:], magic)
	binary.LittleEndian.PutUint32(b[offVersion:], version)
	binary.LittleEndian.PutUint64(b[offCapacity:], capacity)
	binary.LittleEndian.PutUint64(b[offSlotSize:], slotSize)
	unmap(b)
}

// consumer is a Go mirror of the C++ consumer, for tests only.
type consumer struct {
	data    []byte
	mask    uint64
	headPtr *uint64
	tailPtr *uint64
	tail    uint64
}

func openConsumer(t *testing.T, path string) *consumer {
	t.Helper()
	b, err := mmapFile(path)
	if err != nil {
		t.Fatal(err)
	}
	cap := binary.LittleEndian.Uint64(b[offCapacity:])
	return &consumer{
		data:    b,
		mask:    cap - 1,
		headPtr: (*uint64)(unsafe.Pointer(&b[offHead])),
		tailPtr: (*uint64)(unsafe.Pointer(&b[offTail])),
	}
}

func (c *consumer) poll(max int, fn func(Record)) int {
	n := 0
	for n < max {
		head := atomic.LoadUint64(c.headPtr) // acquire
		if c.tail == head {
			break
		}
		off := dataOffset + (c.tail&c.mask)*slotSize
		fn(Record{
			SeriesID: binary.LittleEndian.Uint64(c.data[off:]),
			TsMs:     int64(binary.LittleEndian.Uint64(c.data[off+8:])),
			Value:    math.Float64frombits(binary.LittleEndian.Uint64(c.data[off+16:])),
		})
		c.tail++
		atomic.StoreUint64(c.tailPtr, c.tail) // release
		n++
	}
	return n
}

func TestRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rt.ring")
	createRingFile(t, path, 16)
	p, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	for i := 0; i < 10; i++ {
		if !p.Push(Record{SeriesID: uint64(i), TsMs: int64(1000 + i), Value: float64(i) * 2}) {
			t.Fatalf("push %d failed", i)
		}
	}
	c := openConsumer(t, path)
	var got []Record
	n := c.poll(100, func(r Record) { got = append(got, r) })
	if n != 10 || len(got) != 10 {
		t.Fatalf("want 10, got %d", n)
	}
	for i, r := range got {
		if r.SeriesID != uint64(i) || r.TsMs != int64(1000+i) || r.Value != float64(i)*2 {
			t.Fatalf("slot %d mismatch: %+v", i, r)
		}
	}
}

func TestFullAndDropPolicy(t *testing.T) {
	path := filepath.Join(t.TempDir(), "full.ring")
	createRingFile(t, path, 4)
	p, _ := Open(path)
	defer p.Close()
	ok, full := 0, 0
	for i := 0; i < 6; i++ {
		if p.Push(Record{SeriesID: 1, TsMs: int64(i)}) {
			ok++
		} else {
			full++
			p.RecordDrop(1)
		}
	}
	if ok != 4 || full != 2 {
		t.Fatalf("want 4 ok / 2 full, got %d / %d", ok, full)
	}
	if p.Dropped() != 2 {
		t.Fatalf("want dropped 2, got %d", p.Dropped())
	}
}

func TestPushBatchRespectsCapacity(t *testing.T) {
	path := filepath.Join(t.TempDir(), "batch.ring")
	createRingFile(t, path, 8)
	p, _ := Open(path)
	defer p.Close()
	recs := make([]Record, 10)
	for i := range recs {
		recs[i] = Record{SeriesID: 1, TsMs: int64(i)}
	}
	n := p.PushBatch(recs)
	if n != 8 {
		t.Fatalf("want 8 pushed (capacity), got %d", n)
	}
}

func TestConcurrentSPSC(t *testing.T) {
	path := filepath.Join(t.TempDir(), "spsc.ring")
	createRingFile(t, path, 1024)
	p, _ := Open(path)
	defer p.Close()
	c := openConsumer(t, path)

	const N = 100000
	var sum int64
	var received int
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < N; i++ {
			for !p.Push(Record{SeriesID: uint64(i % 8), TsMs: int64(i), Value: float64(i)}) {
				// ring full; let consumer catch up
			}
		}
	}()
	go func() {
		defer wg.Done()
		for received < N {
			received += c.poll(256, func(r Record) { sum += int64(r.Value) })
		}
	}()
	wg.Wait()

	if received != N {
		t.Fatalf("received %d != %d", received, N)
	}
	want := int64(N) * (N - 1) / 2
	if sum != want {
		t.Fatalf("sum %d != %d", sum, want)
	}
	if p.Dropped() != 0 {
		t.Fatalf("producer retried; dropped should be 0, got %d", p.Dropped())
	}
}
