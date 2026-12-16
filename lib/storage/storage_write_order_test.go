package storage

import (
	"bytes"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/decimal"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/encoding"
)

// newWriteOrderDir returns a new unique directory for a storage.
//
// The directory is unique per call and absolute, so the concurrently running test processes
// (for example, in the same working directory) cannot interfere with the storage files.
func newWriteOrderDir(t *testing.T) string {
	t.Helper()
	path, err := os.MkdirTemp("", "vm-write-order-")
	if err != nil {
		t.Fatalf("cannot create a temporary directory: %s", err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(path); err != nil {
			t.Fatalf("cannot remove the temporary directory %q: %s", path, err)
		}
	})
	return path
}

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
	root := newWriteOrderDir(t)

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
		path := fmt.Sprintf("%s/%d", root, caseNum)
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

// TestStorageReadsWriteOrderFromManyBlocks verifies that the write sequence numbers are read
// from the seqs file for the blocks with any ordinal number in a part (with several index blocks),
// after the data are persisted to disk and after the merge.
func TestStorageReadsWriteOrderFromManyBlocks(t *testing.T) {
	defer SetDedupInterval(0)
	SetDedupInterval(time.Second)

	ts := time.Now().Add(-10 * time.Minute).UnixMilli()
	tr := TimeRange{MinTimestamp: ts - 1, MaxTimestamp: ts + 60_000}
	opts := OpenOptions{
		Retention:       time.Hour,
		FutureRetention: time.Duration(math.MaxInt64),
	}
	path := newWriteOrderDir(t)
	const series = 300

	// Every series has its own block with 3 samples: two samples at the same timestamp
	// and one sample at the next timestamp. The constant values are used on purpose,
	// since such blocks have empty values data.
	var mrs []MetricRow
	for i := 0; i < series; i++ {
		metric := fmt.Sprintf("writeorder_%d", i)
		mrs = append(mrs, newWriteOrderRows(metric, ts, []int64{0, 0, 20_000}, []float64{5, 2, 1})...)
	}
	s := MustOpenStorage(path, opts)
	s.AddRows(mrs, defaultPrecisionBits)
	s.DebugFlush()
	s.MustClose()

	f := func() {
		t.Helper()
		tfs := NewTagFilters()
		if err := tfs.Add([]byte("__name__"), []byte(".*"), false, true); err != nil {
			t.Fatalf("unexpected error in TagFilters.Add: %v", err)
		}
		var sr Search
		sr.Init(noDeadlineContext, nil, s, []*TagFilters{tfs}, tr, 1e5)
		defer sr.MustClose()
		namesSeen := 0
		for sr.NextMetricBlock(noDeadlineContext) {
			var b Block
			sr.MetricBlockRef.BlockRef.MustReadBlock(&b)
			if err := b.UnmarshalData(); err != nil {
				t.Fatalf("cannot unmarshal block for %s: %s", sr.MetricBlockRef.MetricName, err)
			}
			if len(b.seqs) != len(b.values) {
				t.Fatalf("unexpected number of seqs for %s; got %d; want %d", sr.MetricBlockRef.MetricName, len(b.seqs), len(b.values))
			}
			for i, seq := range b.seqs {
				if seq == 0 {
					t.Fatalf("missing write sequence number for the sample #%d in the block for %s", i, sr.MetricBlockRef.MetricName)
				}
			}
			// The last written sample (2) must win over the first written sample (5) at the same timestamp.
			timestamps, values, seqs := b.AppendRowsWithTimeRangeFilterSeq(nil, nil, nil, tr)
			timestamps, values = DeduplicateSamplesWithSeq(timestamps, values, seqs, time.Second.Milliseconds())
			if len(values) != 2 || values[0] != 2 || values[1] != 1 {
				t.Fatalf("unexpected samples for %s; got timestamps=%d, values=%v; want 2 values: [2 1]", sr.MetricBlockRef.MetricName, timestamps, values)
			}
			namesSeen++
		}
		if err := sr.Error(); err != nil {
			t.Fatalf("unexpected error when searching for the samples: %s", err)
		}
		if namesSeen != series {
			t.Fatalf("unexpected number of the metrics found; got %d; want %d", namesSeen, series)
		}
	}

	// The data are read from the persisted parts with several index blocks.
	s = MustOpenStorage(path, opts)
	f()
	// The data are read from the merged part.
	if err := s.ForceMergePartitions(""); err != nil {
		t.Fatalf("ForceMergePartitions() failed unexpectedly: %s", err)
	}
	f()
	s.MustClose()
}

// TestStorageReadsPartsWithoutWriteSeqs verifies that the parts without the write sequence numbers
// (they are written by the binaries without this feature) are read, merged and closed properly,
// and that the samples in them are treated as the oldest ones.
func TestStorageReadsPartsWithoutWriteSeqs(t *testing.T) {
	defer SetDedupInterval(0)
	SetDedupInterval(time.Second)

	ts := time.Now().Add(-10 * time.Minute).UnixMilli()
	tr := TimeRange{MinTimestamp: ts - 1, MaxTimestamp: ts + 60_000}
	opts := OpenOptions{
		Retention:       time.Hour,
		FutureRetention: time.Duration(math.MaxInt64),
	}
	path := newWriteOrderDir(t)

	// Write the sample 5 and persist it to disk.
	s := MustOpenStorage(path, opts)
	s.AddRows(newWriteOrderRows("first", ts, []int64{0}, []float64{5}), defaultPrecisionBits)
	s.DebugFlush()
	s.MustClose()

	// Remove the write sequence numbers from all the parts, so they look like the parts
	// written by the binaries without the write sequence numbers.
	metadataPath := filepath.Join(path, "data")
	err := filepath.Walk(metadataPath, func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() || info.Name() != "metadata.json" {
			return nil
		}
		if strings.Contains(path, "indexdb") {
			// The parts of the indexdb have no write sequence numbers.
			return nil
		}
		if err := os.Remove(filepath.Join(filepath.Dir(path), "seqs.bin")); err != nil {
			return fmt.Errorf("cannot remove seqs.bin: %w", err)
		}
		metadata, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("cannot read metadata: %w", err)
		}
		metadata = bytes.ReplaceAll(metadata, []byte(`,"hasWriteSeqs":true`), nil)
		if err := os.WriteFile(path, metadata, 0o644); err != nil {
			return fmt.Errorf("cannot write metadata: %w", err)
		}
		return nil
	})
	if err != nil {
		// Dump the persisted parts, so the origin of the part without the write sequence numbers
		// can be found from the test log.
		var sb strings.Builder
		_ = filepath.Walk(metadataPath, func(path string, info os.FileInfo, err error) error {
			if err != nil || info.IsDir() {
				return nil
			}
			fmt.Fprintf(&sb, "\n  %s (%d bytes)", path, info.Size())
			if info.Name() == "metadata.json" {
				metadata, _ := os.ReadFile(path)
				sb.WriteString(": " + string(metadata))
			}
			return nil
		})
		t.Fatalf("cannot remove the write sequence numbers from the parts: %s\nparts on disk:%s", err, sb.String())
	}

	// The sample without the write sequence number is the oldest one, so any other sample
	// written later at the same timestamp wins.
	s = MustOpenStorage(path, opts)
	s.AddRows(newWriteOrderRows("first", ts, []int64{0}, []float64{2}), defaultPrecisionBits)
	s.DebugFlush()
	_, values := searchWriteOrderSamples(t, s, "first", tr, true)
	if len(values) != 1 {
		t.Fatalf("unexpected number of samples; got %d; want 1", len(values))
	}
	if value := values[0]; value != 2 {
		t.Fatalf("unexpected value for the sample without write sequence numbers; got %v; want 2", value)
	}
	// The merged part gets the write sequence numbers and must be closed without errors.
	if err := s.ForceMergePartitions(""); err != nil {
		t.Fatalf("ForceMergePartitions() failed unexpectedly: %s", err)
	}
	s.MustClose()

	s = MustOpenStorage(path, opts)
	defer s.MustClose()
	_, values = searchWriteOrderSamples(t, s, "first", tr, true)
	if len(values) != 1 {
		t.Fatalf("unexpected number of samples after the merge; got %d; want 1", len(values))
	}
	if value := values[0]; value != 2 {
		t.Fatalf("unexpected value after the merge; got %v; want 2", value)
	}

}

// assertPartsContainWriteSeqs verifies that every part on disk contains the write sequence numbers:
// the part header has the HasWriteSeqs flag, the seqs file exists and its directory matches
// the number of the blocks in the part.
func assertPartsContainWriteSeqs(t *testing.T, path string) {
	t.Helper()
	parts := 0
	metadataPath := filepath.Join(path, "data")
	err := filepath.Walk(metadataPath, func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return nil
		}
		if info.Name() != "metadata.json" || strings.Contains(path, "indexdb") {
			return nil
		}
		parts++
		partPath := filepath.Dir(path)
		metadata, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if !strings.Contains(string(metadata), `"hasWriteSeqs":true`) {
			return fmt.Errorf("part %q has no write sequence numbers flag in %s", partPath, metadata)
		}
		var ph partHeader
		ph.MustReadMetadata(partPath)
		seqs, err := os.ReadFile(filepath.Join(partPath, seqsFilename))
		if err != nil {
			return fmt.Errorf("cannot read the seqs file in %q: %w", partPath, err)
		}
		if len(seqs) < seqsFooterSize {
			return fmt.Errorf("the seqs file in %q is too small: %d bytes", partPath, len(seqs))
		}
		footer := seqs[len(seqs)-seqsFooterSize:]
		if magic := encoding.UnmarshalUint32(footer[12:]); magic != seqsMagic {
			return fmt.Errorf("unexpected magic in the seqs file in %q: got %x; want %x", partPath, magic, seqsMagic)
		}
		blocksCount := encoding.UnmarshalUint32(footer[8:])
		if uint64(blocksCount) != ph.BlocksCount {
			return fmt.Errorf("unexpected blocks count in the seqs file in %q: got %d; want %d", partPath, blocksCount, ph.BlocksCount)
		}
		directoryOffset := encoding.UnmarshalUint64(footer)
		if uint64(blocksCount)*seqsDirEntrySize != uint64(len(seqs))-seqsFooterSize-directoryOffset {
			return fmt.Errorf("unexpected directory size in the seqs file in %q", partPath)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("the parts on disk must contain the write sequence numbers: %s", err)
	}
	if parts == 0 {
		t.Fatalf("no parts found in %q", metadataPath)
	}
	t.Logf("%d part(s) on disk contain the write sequence numbers", parts)
}

// TestStorageWritePathsKeepWriteSeqs verifies that the write sequence numbers are stored
// by all the paths, which persist the samples to disk: the flush of a single in-memory part
// to disk (it is used when the de-duplication is disabled), the merge of the in-memory parts
// to a file part (it is used when the de-duplication is enabled) and the merge
// of the file parts and the merge with the retention filter.
func TestStorageWritePathsKeepWriteSeqs(t *testing.T) {
	defer SetDedupInterval(0)
	f := func(dedup bool) {
		if dedup {
			SetDedupInterval(time.Second)
		} else {
			SetDedupInterval(0)
		}
		path := newWriteOrderDir(t)
		opts := OpenOptions{
			Retention:       time.Hour,
			FutureRetention: time.Duration(math.MaxInt64),
		}
		ts := time.Now().Add(-10 * time.Minute).UnixMilli()
		tr := TimeRange{MinTimestamp: ts - 1, MaxTimestamp: ts + 60_000}
		mrs := newWriteOrderRows("writeorder", ts, []int64{0, 0, 20_000}, []float64{5, 2, 1})

		// The in-memory parts are persisted to disk on the storage close.
		s := MustOpenStorage(path, opts)
		s.AddRows(mrs, defaultPrecisionBits)
		s.DebugFlush()
		s.MustClose()
		assertPartsContainWriteSeqs(t, path)

		// More samples create one more file part, so the file parts are merged
		// by the forced merge below.
		s = MustOpenStorage(path, opts)
		s.AddRows(newWriteOrderRows("writeorder", ts, []int64{40_000}, []float64{9}), defaultPrecisionBits)
		s.DebugFlush()
		s.MustClose()
		assertPartsContainWriteSeqs(t, path)

		s = MustOpenStorage(path, opts)
		if err := s.ForceMergePartitions(""); err != nil {
			t.Fatalf("cannot merge the partitions: %s", err)
		}
		s.MustClose()
		assertPartsContainWriteSeqs(t, path)

		// A sample outside the retention is stored with the longer retention, and then it is dropped
		// by the merge with the retention filter after re-opening the storage with the shorter retention.
		optsLongRetention := opts
		optsLongRetention.Retention = 100 * 365 * 24 * time.Hour
		s = MustOpenStorage(path, optsLongRetention)
		s.AddRows(newWriteOrderRows("writeorder", ts-2*60*60_000, []int64{0}, []float64{4}), defaultPrecisionBits)
		s.DebugFlush()
		s.MustClose()
		assertPartsContainWriteSeqs(t, path)
		s = MustOpenStorage(path, opts)
		if err := s.ForceMergePartitions(""); err != nil {
			t.Fatalf("cannot merge the partitions with the retention filter: %s", err)
		}
		s.MustClose()
		assertPartsContainWriteSeqs(t, path)

		// The last written samples are selected after re-opening the storage.
		s = MustOpenStorage(path, opts)
		defer s.MustClose()
		_, values := searchWriteOrderSamples(t, s, "writeorder", tr, dedup)
		valuesExpected := []float64{5, 2, 1, 9}
		if dedup {
			valuesExpected = []float64{2, 1, 9}
		}
		// The samples at the same timestamp can be returned in any order, so compare the sorted values.
		sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
		sort.Slice(valuesExpected, func(i, j int) bool { return valuesExpected[i] < valuesExpected[j] })
		if len(values) != len(valuesExpected) {
			t.Fatalf("unexpected samples after the merge; got %v; want %v", values, valuesExpected)
		}
		for i := range values {
			if values[i] != valuesExpected[i] {
				t.Fatalf("unexpected samples after the merge; got %v; want %v", values, valuesExpected)
			}
		}
		// The sample outside the retention is dropped by the merge with the retention filter.
		trOld := TimeRange{MinTimestamp: ts - 2*60*60_000 - 1, MaxTimestamp: ts - 60*60_000}
		if _, values := searchWriteOrderSamples(t, s, "writeorder", trOld, dedup); len(values) != 0 {
			t.Fatalf("unexpected samples outside the retention; got %v", values)
		}
	}
	f(false)
	f(true)
}

// TestBlockStreamReaderReusedWithoutWriteSeqs verifies that the block stream reader can be re-used
// for a part without the write sequence numbers after it has read a part with them.
func TestBlockStreamReaderReusedWithoutWriteSeqs(t *testing.T) {
	path := newWriteOrderDir(t)
	opts := OpenOptions{
		Retention:       time.Hour,
		FutureRetention: time.Duration(math.MaxInt64),
	}
	ts := time.Now().Add(-10 * time.Minute).UnixMilli()
	s := MustOpenStorage(path, opts)
	s.AddRows(newWriteOrderRows("writeorder", ts, []int64{0}, []float64{1}), defaultPrecisionBits)
	s.DebugFlush()
	s.MustClose()

	// Find the part with the write sequence numbers on disk.
	var partPath string
	err := filepath.Walk(filepath.Join(path, "data"), func(path string, info os.FileInfo, err error) error {
		if err == nil && info.Name() == "metadata.json" && !strings.Contains(path, "indexdb") {
			partPath = filepath.Dir(path)
		}
		return err
	})
	if err != nil || partPath == "" {
		t.Fatalf("cannot find the part on disk: path=%q, err=%v", partPath, err)
	}

	// A single reader is used for both parts, so it isn't returned to the pool
	// (putBlockStreamReader closes it).
	bsr := getBlockStreamReader()

	// Read the part with the write sequence numbers.
	bsr.MustInitFromFilePart(partPath)
	if bsr.seqsReader == nil {
		t.Fatalf("the seqs file must be opened for the part %q", partPath)
	}
	bsr.MustClose()

	// The same reader is used for an in-memory part without the write sequence numbers.
	mp := getInmemoryPart()
	defer putInmemoryPart(mp)
	mp.InitFromRows([]rawRow{{Timestamp: ts, Value: 1, PrecisionBits: 64}})
	// Emulate a part without the write sequence numbers (for example, written by the original binary).
	mp.ph.HasWriteSeqs = false
	bsr.MustInitFromInmemoryPart(mp)
	if bsr.seqsReader != nil {
		t.Fatalf("the seqs reader must not be set for the part without the write sequence numbers")
	}
	bsr.MustClose()
}
