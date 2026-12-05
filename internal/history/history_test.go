package history

import (
	"testing"
	"time"
)

func addAfterInterval(r *HistoryRing, value float64) {
	r.mu.Lock()
	r.lastAdded = time.Now().Add(-minSampleInterval)
	r.mu.Unlock()
	r.Add(value)
}

func TestHistoryRingSkipsTooFrequentSamples(t *testing.T) {
	r := NewHistoryRing(10)

	r.Add(1)
	r.Add(2)

	if got := r.Count(); got != 1 {
		t.Fatalf("Count() = %d, want 1 (second sample should be skipped)", got)
	}

	addAfterInterval(r, 3)
	if got := r.Count(); got != 2 {
		t.Fatalf("Count() = %d, want 2", got)
	}

	avg, ok := r.GetAverage(time.Hour)
	if !ok {
		t.Fatal("GetAverage() returned no value")
	}
	if avg != 2 {
		t.Fatalf("GetAverage() = %v, want 2", avg)
	}
}

func TestHistoryRingWrapAndCleanup(t *testing.T) {
	r := NewHistoryRing(3)

	addAfterInterval(r, 1)
	addAfterInterval(r, 2)
	addAfterInterval(r, 3)
	addAfterInterval(r, 4)

	if got := r.Count(); got != 3 {
		t.Fatalf("Count() = %d, want 3", got)
	}

	// После перезаписи в кольце должны остаться 2, 3, 4.
	avg, ok := r.GetAverage(time.Hour)
	if !ok {
		t.Fatal("GetAverage() returned no value")
	}
	if avg != 3 {
		t.Fatalf("GetAverage() = %v, want 3", avg)
	}

	r.Cleanup(time.Now().Add(time.Hour))
	if got := r.Count(); got != 0 {
		t.Fatalf("Count() after cleanup = %d, want 0", got)
	}

	if _, ok := r.GetAverage(time.Hour); ok {
		t.Fatal("GetAverage() returned a value after cleanup")
	}

	addAfterInterval(r, 5)
	if avg, ok := r.GetAverage(time.Hour); !ok || avg != 5 {
		t.Fatalf("GetAverage() after refill = (%v, %v), want (5, true)", avg, ok)
	}
}
