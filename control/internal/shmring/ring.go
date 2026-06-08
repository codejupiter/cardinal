// Package shmring is the producer side of the lock-free SPSC ingest ring that
// the C++ engine consumes (see engine/include/carde/shmring.h for the layout
// and the cross-process memory-ordering rationale). It lets the control plane
// hand samples to a co-located engine with no socket syscall or serialization
// per sample.
//
// Only valid for an engine on the SAME host (shared memory). In a cluster this
// is the fast path for the local node; remote replicas still use the socket.
package shmring

import (
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"sync/atomic"
	"syscall"
	"unsafe"
)

// Layout constants — must match engine/include/carde/shmring.h exactly.
const (
	magic      = 0x44524143 // 'CARD'
	version    = 1
	dataOffset = 4096
	slotSize   = 24 // u64 series_id + i64 ts + f64 value

	offMagic    = 0
	offVersion  = 4
	offCapacity = 8
	offSlotSize = 16
	offHead     = 64
	offTail     = 128
	offDropped  = 192
)

// Record is one sample handed off through the ring.
type Record struct {
	SeriesID uint64
	TsMs     int64
	Value    float64
}

// Ring is the producer handle to a memory-mapped ring created by the engine.
type Ring struct {
	data     []byte
	capacity uint64
	mask     uint64

	headPtr    *uint64
	tailPtr    *uint64
	droppedPtr *uint64

	head uint64 // cached producer index (only we write head)
}

// Open maps an existing ring file (the engine creates it with --shm).
func Open(path string) (*Ring, error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if fi.Size() < dataOffset {
		return nil, fmt.Errorf("shmring: file too small (%d)", fi.Size())
	}
	b, err := syscall.Mmap(int(f.Fd()), 0, int(fi.Size()), syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	if err != nil {
		return nil, fmt.Errorf("shmring: mmap: %w", err)
	}
	if got := binary.LittleEndian.Uint32(b[offMagic:]); got != magic {
		syscall.Munmap(b)
		return nil, fmt.Errorf("shmring: bad magic 0x%08x (engine not started with --shm?)", got)
	}
	if got := binary.LittleEndian.Uint32(b[offVersion:]); got != version {
		syscall.Munmap(b)
		return nil, fmt.Errorf("shmring: version mismatch %d != %d", got, version)
	}
	capacity := binary.LittleEndian.Uint64(b[offCapacity:])
	if capacity == 0 || capacity&(capacity-1) != 0 {
		syscall.Munmap(b)
		return nil, fmt.Errorf("shmring: capacity %d not a power of two", capacity)
	}
	r := &Ring{
		data:       b,
		capacity:   capacity,
		mask:       capacity - 1,
		headPtr:    (*uint64)(unsafe.Pointer(&b[offHead])),
		tailPtr:    (*uint64)(unsafe.Pointer(&b[offTail])),
		droppedPtr: (*uint64)(unsafe.Pointer(&b[offDropped])),
	}
	r.head = atomic.LoadUint64(r.headPtr)
	return r, nil
}

func (r *Ring) Capacity() uint64 { return r.capacity }

// Close unmaps the ring.
func (r *Ring) Close() error {
	b := r.data
	r.data = nil
	return syscall.Munmap(b)
}

func (r *Ring) writeSlot(idx uint64, rec Record) {
	off := dataOffset + (idx&r.mask)*slotSize
	binary.LittleEndian.PutUint64(r.data[off:], rec.SeriesID)
	binary.LittleEndian.PutUint64(r.data[off+8:], uint64(rec.TsMs))
	binary.LittleEndian.PutUint64(r.data[off+16:], math.Float64bits(rec.Value))
}

// Push enqueues one record. Returns false if the ring is full (the caller's
// policy decides whether to retry or RecordDrop).
func (r *Ring) Push(rec Record) bool {
	tail := atomic.LoadUint64(r.tailPtr) // acquire: see consumer progress
	if r.head-tail >= r.capacity {
		return false
	}
	r.writeSlot(r.head, rec)
	atomic.StoreUint64(r.headPtr, r.head+1) // release: publish the slot
	r.head++
	return true
}

// PushBatch enqueues as many records as fit, publishing the head once at the
// end (one release store amortized over the batch). Returns the count written.
func (r *Ring) PushBatch(recs []Record) int {
	tail := atomic.LoadUint64(r.tailPtr)
	space := r.capacity - (r.head - tail)
	n := uint64(len(recs))
	if n > space {
		n = space
	}
	for i := uint64(0); i < n; i++ {
		r.writeSlot(r.head+i, recs[i])
	}
	if n > 0 {
		atomic.StoreUint64(r.headPtr, r.head+n) // single release publishes all
		r.head += n
	}
	return int(n)
}

// RecordDrop bumps the shared dropped counter (telemetry for the consumer).
func (r *Ring) RecordDrop(n uint64) {
	atomic.AddUint64(r.droppedPtr, n)
}

// Dropped returns the shared dropped counter.
func (r *Ring) Dropped() uint64 { return atomic.LoadUint64(r.droppedPtr) }
