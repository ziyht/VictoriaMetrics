package storage

import (
	"fmt"
	"math"
	"os"
	"sort"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/decimal"
)

// newWriteOrderRows returns rows for the metricGroup, where every value is written
// at the timestamp ts+offsets[i].
func newWriteOrderRows(metricGroup string, ts int64, offsets []int64, values []float64) []MetricRow {
	mn := GetMetricName()
	defer PutMetricName(mn)
	mn.MetricGroup = append(mn.MetricGroup, metricGroup...)

	mrs := make([]MetricRow, len(values))
	for i, v := range values {
		mr := &mrs[i]
		mr.MetricNameRaw = mn.marshalRaw(nil)
		mr.Timestamp = ts + offsets[i]
		mr.Value = v
	}
	return mrs
}

// searchWriteOrderSamples returns the samples for the given metricGroup from s on the time range tr.
//
// The samples are de-duplicated the same way as vmselect does this, if dedup is true.
func searchWriteOrderSamples(t *testing.T, s *Storage, metricGroup string, tr TimeRange, dedup bool) ([]int64, []float64) {
	t.Helper()

	tfs := NewTagFilters()
	// Match all the metrics with the regexp, since the storage contains a single metric per test.
	if err := tfs.Add([]byte("__name__"), []byte(".*"), false, true); err != nil {
		t.Fatalf("unexpected error in TagFilters.Add: %v", err)
	}
	var sr Search
	sr.Init(noDeadlineContext, nil, s, []*TagFilters{tfs}, tr, 1e5)
	defer sr.MustClose()
	var timestamps []int64
	var values []float64
	var seqs []uint64
	for sr.NextMetricBlock(noDeadlineContext) {
		var b Block
		sr.MetricBlockRef.BlockRef.MustReadBlock(&b)
		if err := b.UnmarshalData(); err != nil {
			t.Fatalf("cannot unmarshal block: %s", err)
		}
		timestamps, values, seqs = b.AppendRowsWithTimeRangeFilterSeq(timestamps, values, seqs, tr)
	}
	if err := sr.Error(); err != nil {
		t.Fatalf("unexpected error when searching for the samples: %s", err)
	}
	// The samples from distinct blocks aren't sorted, since the blocks may overlap in time.
	sortWriteOrderSamples(timestamps, values, seqs)
	if dedup {
		timestamps, values = DeduplicateSamplesWithSeq(timestamps, values, seqs, GetDedupInterval())
	}
	return timestamps, values
}

// sortWriteOrderSamples sorts the samples by (timestamp, write sequence number).
func sortWriteOrderSamples(timestamps []int64, values []float64, seqs []uint64) {
	// The number of samples is small in tests, so a simple insertion sort is enough.
	for i := 1; i < len(timestamps); i++ {
		for j := i; j > 0 && (timestamps[j] < timestamps[j-1] || (timestamps[j] == timestamps[j-1] && seqs[j] < seqs[j-1])); j-- {
			timestamps[j], timestamps[j-1] = timestamps[j-1], timestamps[j]
			values[j], values[j-1] = values[j-1], values[j]
			seqs[j], seqs[j-1] = seqs[j-1], seqs[j]
		}
	}
}

func assertWriteOrderSamples(t *testing.T, s *Storage, metricGroup string, tr TimeRange, dedup bool, timestampsExpected []int64, valuesExpected []float64) {
	t.Helper()
	timestamps, values := searchWriteOrderSamples(t, s, metricGroup, tr, dedup)
	if len(timestamps) != len(timestampsExpected) || len(values) != len(valuesExpected) {
		t.Fatalf("unexpected number of samples; got %d (timestamps=%v, values=%v); want %d (timestamps=%v, values=%v)",
			len(timestamps), timestamps, values, len(timestampsExpected), timestampsExpected, valuesExpected)
	}
	if !dedup {
		// The order of the samples with the same timestamp isn't defined,
		// when the de-duplication is disabled and the blocks are merged.
		sort.Float64s(values)
		sort.Float64s(valuesExpected)
	}
	for i := range timestamps {
		if timestamps[i] != timestampsExpected[i] || values[i] != valuesExpected[i] &&
			!(decimal.IsStaleNaN(values[i]) && decimal.IsStaleNaN(valuesExpected[i])) {
			t.Fatalf("unexpected samples;\ngot\n%v %v\nwant\n%v %v", timestamps, values, timestampsExpected, valuesExpected)
		}
	}
}

// TestStorageDedupKeepsLastWrittenSample verifies that the write order of the samples
// is preserved in the storage (in memory, in files, after merges and after re-opening the storage),
// so the last written sample can be selected among the samples with the same timestamp.
func TestStorageDedupKeepsLastWrittenSample(t *testing.T) {
	defer SetDedupInterval(0)
	defer os.RemoveAll(t.Name())

	// The samples are located in the past.
	ts := time.Now().Add(-10 * time.Minute).UnixMilli()
	const metric = "writeorder"
	// The time range with the samples at ts, ts+20s, ts+40s and ts+60s.
	tr := TimeRange{MinTimestamp: ts - 1, MaxTimestamp: ts + 60_000}
	sameTs := []int64{0, 0, 0, 0}
	ownTs := []int64{0, 20_000, 40_000, 60_000}

	// Every case uses its own directory, so the data from the previous cases don't interfere.
	caseNum := 0

	f := func(t *testing.T, offsets1 []int64, values1 []float64, offsets2 []int64, values2 []float64, reopenBetween bool, dedup bool,
		offsetsExpected []int64, valuesExpected []float64) {
		t.Helper()
		caseNum++
		if dedup {
			SetDedupInterval(time.Second)
		} else {
			SetDedupInterval(0)
		}
		path := fmt.Sprintf("%s/%d", t.Name(), caseNum)
		defer os.RemoveAll(path)
		timestampsExpected := make([]int64, len(offsetsExpected))
		for i, offset := range offsetsExpected {
			timestampsExpected[i] = ts + offset
		}
		opts := OpenOptions{
			Retention:       time.Hour,
			FutureRetention: time.Duration(math.MaxInt64),
		}
		s := MustOpenStorage(path, opts)

		// The first write.
		s.AddRows(newWriteOrderRows(metric, ts, offsets1, values1), defaultPrecisionBits)
		s.DebugFlush()
		if err := s.ForceMergePartitions(""); err != nil {
			t.Fatalf("ForceMergePartitions() failed unexpectedly: %s", err)
		}

		if reopenBetween {
			// Re-open the storage between the writes.
			s.MustClose()
			s = MustOpenStorage(path, opts)
		}

		// The second write.
		s.AddRows(newWriteOrderRows(metric, ts, offsets2, values2), defaultPrecisionBits)
		s.DebugFlush()

		// The samples from the first and the second writes are in distinct parts until they are merged.
		assertWriteOrderSamples(t, s, metric, tr, dedup, timestampsExpected, valuesExpected)

		// The parts are merged.
		if err := s.ForceMergePartitions(""); err != nil {
			t.Fatalf("ForceMergePartitions() failed unexpectedly: %s", err)
		}
		assertWriteOrderSamples(t, s, metric, tr, dedup, timestampsExpected, valuesExpected)

		// The storage is re-opened, so the samples are read from the files.
		s.MustClose()
		s = MustOpenStorage(path, opts)
		defer s.MustClose()
		assertWriteOrderSamples(t, s, metric, tr, dedup, timestampsExpected, valuesExpected)
	}

	// The first write contains samples with a single timestamp.
	single := func(v float64) []float64 { return []float64{v} }
	singleTs := []int64{0}

	// 5 is written, then 2 is written for the same timestamp: 2 wins.
	f(t, singleTs, single(5), singleTs, single(2), false, true, singleTs, single(2))
	f(t, singleTs, single(5), singleTs, single(2), true, true, singleTs, single(2))
	// 2 is written, then 5 is written for the same timestamp: 5 wins.
	f(t, singleTs, single(2), singleTs, single(5), false, true, singleTs, single(5))
	f(t, singleTs, single(2), singleTs, single(5), true, true, singleTs, single(5))

	// The samples from the first write are merged with the samples with other timestamps
	// before the second write, so the write order must be tracked per sample.
	f(t, ownTs, []float64{5, 7, 9, 11}, []int64{40_000}, single(2), false, true,
		ownTs, []float64{5, 7, 2, 11})

	// The second write contains samples with a smaller value for some timestamps
	// and with a bigger value for other timestamps.
	f(t, ownTs, []float64{5, 5, 5, 5}, ownTs, []float64{2, 9, 2, 9}, false, true,
		ownTs, []float64{2, 9, 2, 9})

	// Multiple samples with the same timestamp in a single write: the last one wins.
	f(t, sameTs, []float64{5, 2}, nil, nil, false, true, singleTs, single(2))
	f(t, sameTs, []float64{2, 5}, nil, nil, false, true, singleTs, single(5))

	// A stale NaN marker isn't preferred over a non-stale value with the same timestamp,
	// see https://github.com/VictoriaMetrics/VictoriaMetrics/issues/10196 .
	f(t, singleTs, []float64{2}, singleTs, []float64{decimal.StaleNaN}, false, true, singleTs, single(2))
	f(t, singleTs, []float64{decimal.StaleNaN}, singleTs, []float64{2}, false, true, singleTs, single(2))
	f(t, singleTs, []float64{decimal.StaleNaN}, singleTs, []float64{decimal.StaleNaN}, false, true, singleTs, single(decimal.StaleNaN))

	// The de-duplication is disabled: all the samples are kept in the write order.
	f(t, singleTs, single(5), singleTs, single(2), false, false, []int64{0, 0}, []float64{5, 2})
	f(t, singleTs, single(2), singleTs, single(5), false, false, []int64{0, 0}, []float64{2, 5})
}
