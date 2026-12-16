package storage

import (
	"reflect"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/decimal"
)

func TestDeduplicateSamplesWithSeq(t *testing.T) {
	f := func(timestamps, seqs []int64, values []float64, timestampsExpected, seqsExpected []int64, valuesExpected []float64) {
		t.Helper()
		timestampsCopy := append([]int64{}, timestamps...)
		seqsCopy := make([]uint64, len(seqs))
		for i, seq := range seqs {
			seqsCopy[i] = uint64(seq)
		}
		dedupInterval := int64(time.Second / time.Millisecond)

		timestampsCopy, values, seqsCopy = deduplicateSamples(timestampsCopy, values, seqsCopy, dedupInterval)
		if !reflect.DeepEqual(timestampsCopy, timestampsExpected) {
			t.Fatalf("invalid deduplicateSamples(%v, %v, %v) timestamps;\ngot\n%v\nwant\n%v", timestamps, seqs, values, timestampsCopy, timestampsExpected)
		}
		if !equalWithNans(values, valuesExpected) {
			t.Fatalf("invalid deduplicateSamples(%v, %v, %v) values;\ngot\n%v\nwant\n%v", timestamps, seqs, values, values, valuesExpected)
		}
		seqsResult := make([]int64, len(seqsCopy))
		for i, seq := range seqsCopy {
			seqsResult[i] = int64(seq)
		}
		if !reflect.DeepEqual(seqsResult, seqsExpected) {
			t.Fatalf("invalid deduplicateSamples(%v, %v, %v) seqs;\ngot\n%v\nwant\n%v", timestamps, values, seqs, seqsResult, seqsExpected)

		}
	}

	// The last written sample wins, regardless of the value and of the order in the input.
	f([]int64{1000, 1000}, []int64{1, 2}, []float64{5, 2}, []int64{1000}, []int64{2}, []float64{2})
	f([]int64{1000, 1000}, []int64{2, 1}, []float64{5, 2}, []int64{1000}, []int64{2}, []float64{5})
	f([]int64{1000, 1000}, []int64{1, 2}, []float64{2, 5}, []int64{1000}, []int64{2}, []float64{5})
	f([]int64{1000, 1000}, []int64{2, 1}, []float64{2, 5}, []int64{1000}, []int64{2}, []float64{2})
	f([]int64{1000, 1000, 1000}, []int64{3, 1, 2}, []float64{7, 9, 8}, []int64{1000}, []int64{3}, []float64{7})
	f([]int64{1000, 1000, 1000}, []int64{2, 3, 1}, []float64{7, 9, 8}, []int64{1000}, []int64{3}, []float64{9})

	// The last sample in the dedup interval is kept, as before.
	f([]int64{1000, 1001, 1001, 1001, 2001}, []int64{1, 2, 3, 4, 5}, []float64{1, 2, 5, 3, 0}, []int64{1000, 1001, 2001}, []int64{1, 4, 5}, []float64{1, 3, 0})
	f([]int64{1000, 1001, 1001, 1001, 2001}, []int64{5, 4, 3, 2, 1}, []float64{1, 2, 5, 3, 0}, []int64{1000, 1001, 2001}, []int64{5, 4, 1}, []float64{1, 2, 0})

	// Samples with the unknown write order (zero seq) are older than the samples with the known write order.
	f([]int64{1000, 1000}, []int64{0, 1}, []float64{5, 2}, []int64{1000}, []int64{1}, []float64{2})
	f([]int64{1000, 1000}, []int64{1, 0}, []float64{5, 2}, []int64{1000}, []int64{1}, []float64{5})
	f([]int64{1000, 1000}, []int64{0, 1}, []float64{2, 5}, []int64{1000}, []int64{1}, []float64{5})
	f([]int64{1000, 1000}, []int64{1, 0}, []float64{2, 5}, []int64{1000}, []int64{1}, []float64{2})
	f([]int64{1000, 1000}, []int64{1, 1}, []float64{2, 5}, []int64{1000}, []int64{1}, []float64{5})

	// A stale NaN marker isn't preferred over a non-stale value with the same timestamp,
	// see https://github.com/VictoriaMetrics/VictoriaMetrics/issues/10196 .
	// This rule has priority over the write order.
	f([]int64{1000, 1000}, []int64{1, 2}, []float64{2, decimal.StaleNaN}, []int64{1000}, []int64{1}, []float64{2})
	f([]int64{1000, 1000}, []int64{2, 1}, []float64{2, decimal.StaleNaN}, []int64{1000}, []int64{2}, []float64{2})
	f([]int64{1000, 1000}, []int64{1, 2}, []float64{decimal.StaleNaN, 2}, []int64{1000}, []int64{2}, []float64{2})
	f([]int64{1000, 1000}, []int64{2, 1}, []float64{decimal.StaleNaN, 2}, []int64{1000}, []int64{1}, []float64{2})
	f([]int64{1000, 1000}, []int64{1, 2}, []float64{decimal.StaleNaN, decimal.StaleNaN}, []int64{1000}, []int64{2}, []float64{decimal.StaleNaN})
	f([]int64{1000, 1000, 2000, 2000}, []int64{1, 2, 3, 4}, []float64{decimal.StaleNaN, decimal.StaleNaN, 2, decimal.StaleNaN}, []int64{1000, 2000}, []int64{2, 3}, []float64{decimal.StaleNaN, 2})

	// Nothing to deduplicate.
	f([]int64{1000, 2000}, []int64{2, 1}, []float64{1, 2}, []int64{1000, 2000}, []int64{2, 1}, []float64{1, 2})
}

func TestDeduplicateSamplesDuringMergeWithSeq(t *testing.T) {
	f := func(timestamps, seqs, values, timestampsExpected, seqsExpected, valuesExpected []int64) {
		t.Helper()
		timestampsCopy := append([]int64{}, timestamps...)
		valuesCopy := append([]int64{}, values...)
		seqsCopy := make([]uint64, len(seqs))
		for i, seq := range seqs {
			seqsCopy[i] = uint64(seq)
		}
		dedupInterval := int64(time.Second / time.Millisecond)

		timestampsCopy, valuesCopy, seqsCopy = deduplicateSamplesDuringMerge(timestampsCopy, valuesCopy, seqsCopy, dedupInterval)
		if !reflect.DeepEqual(timestampsCopy, timestampsExpected) {
			t.Fatalf("invalid deduplicateSamplesDuringMerge(%v, %v, %v) timestamps;\ngot\n%v\nwant\n%v", timestamps, seqs, values, timestampsCopy, timestampsExpected)
		}
		if !reflect.DeepEqual(valuesCopy, valuesExpected) {
			t.Fatalf("invalid deduplicateSamplesDuringMerge(%v, %v, %v) values;\ngot\n%v\nwant\n%v", timestamps, seqs, values, valuesCopy, valuesExpected)
		}
		seqsResult := make([]int64, len(seqsCopy))
		for i, seq := range seqsCopy {
			seqsResult[i] = int64(seq)
		}
		if !reflect.DeepEqual(seqsResult, seqsExpected) {
			t.Fatalf("invalid deduplicateSamplesDuringMerge(%v, %v, %v) seqs;\ngot\n%v\nwant\n%v", timestamps, seqs, values, seqsResult, seqsExpected)
		}

		// Verify that the second call doesn't modify samples.
		timestampsCopy, valuesCopy, seqsCopy = deduplicateSamplesDuringMerge(timestampsCopy, valuesCopy, seqsCopy, dedupInterval)
		if !reflect.DeepEqual(timestampsCopy, timestampsExpected) || !reflect.DeepEqual(valuesCopy, valuesExpected) || !reflect.DeepEqual(seqsResult, seqsExpected) {
			t.Fatalf("the second call to deduplicateSamplesDuringMerge modified the samples")
		}
	}

	// The last written sample wins, regardless of the value and of the order in the input.
	f([]int64{1000, 1000}, []int64{1, 2}, []int64{5, 2}, []int64{1000}, []int64{2}, []int64{2})
	f([]int64{1000, 1000}, []int64{2, 1}, []int64{5, 2}, []int64{1000}, []int64{2}, []int64{5})
	f([]int64{1000, 1000}, []int64{1, 2}, []int64{2, 5}, []int64{1000}, []int64{2}, []int64{5})
	f([]int64{1000, 1000}, []int64{2, 1}, []int64{2, 5}, []int64{1000}, []int64{2}, []int64{2})
	f([]int64{1000, 1000, 1000}, []int64{3, 1, 2}, []int64{7, 9, 8}, []int64{1000}, []int64{3}, []int64{7})

	// Samples with the unknown write order (zero seq) are older than the samples with the known write order.
	f([]int64{1000, 1000}, []int64{0, 1}, []int64{5, 2}, []int64{1000}, []int64{1}, []int64{2})
	f([]int64{1000, 1000}, []int64{1, 0}, []int64{5, 2}, []int64{1000}, []int64{1}, []int64{5})

	// A stale NaN marker isn't preferred over a non-stale value with the same timestamp,
	// see https://github.com/VictoriaMetrics/VictoriaMetrics/issues/10196 .
	staleNaN, _ := decimal.FromFloat(decimal.StaleNaN)
	f([]int64{1000, 1000}, []int64{1, 2}, []int64{2, staleNaN}, []int64{1000}, []int64{1}, []int64{2})
	f([]int64{1000, 1000}, []int64{2, 1}, []int64{2, staleNaN}, []int64{1000}, []int64{2}, []int64{2})
	f([]int64{1000, 1000}, []int64{1, 2}, []int64{staleNaN, staleNaN}, []int64{1000}, []int64{2}, []int64{staleNaN})
}

// Unknown write order: the maximum value is kept, as before.
func TestDeduplicateSamplesWithUnknownWriteOrder(t *testing.T) {
	f := func(timestamps []int64, values []float64, valuesExpected []float64) {
		t.Helper()
		dedupInterval := int64(time.Second / time.Millisecond)
		seqs := make([]uint64, len(values))
		timestampsCopy := append([]int64{}, timestamps...)
		_, valuesGot := DeduplicateSamplesWithSeq(timestampsCopy, values, nil, dedupInterval)
		if !equalWithNans(valuesGot, valuesExpected) {
			t.Fatalf("invalid DeduplicateSamplesWithSeq(%v, %v) values;\ngot\n%v\nwant\n%v", timestamps, values, valuesGot, valuesExpected)
		}
		_, valuesGot = DeduplicateSamplesWithSeq(append([]int64{}, timestamps...), values, seqs, dedupInterval)
		if !equalWithNans(valuesGot, valuesExpected) {
			t.Fatalf("invalid DeduplicateSamplesWithSeq(%v, %v) values for zero seqs;\ngot\n%v\nwant\n%v", timestamps, values, valuesGot, valuesExpected)
		}
	}
	f([]int64{1000, 1000}, []float64{2, 1}, []float64{2})
	f([]int64{1000, 1000}, []float64{1, 2}, []float64{2})
	f([]int64{1000, 1001, 1001, 1001, 2001}, []float64{1, 2, 5, 3, 0}, []float64{1, 5, 0})
}

func TestMarshalUnmarshalSeqs(t *testing.T) {
	f := func(seqs []uint64) {
		t.Helper()
		data := marshalSeqs(make([]byte, 0, 4096), make([]byte, 0, 4096), seqs)
		hasNonZeroSeq := false
		for _, seq := range seqs {
			if seq != 0 {
				hasNonZeroSeq = true
			}
		}
		if !hasNonZeroSeq {
			if len(data) != 0 {
				t.Fatalf("expecting empty data for empty seqs; got %d bytes", len(data))
			}
			return
		}
		seqsGot, err := unmarshalSeqs(nil, data, len(seqs))
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if !reflect.DeepEqual(seqsGot, seqs) {
			t.Fatalf("unexpected seqs for %v;\ngot\n%v\nwant\n%v", seqs, seqsGot, seqs)
		}
	}
	f(nil)
	// Unknown write order isn't marshaled.
	f([]uint64{0, 0, 0})
	f([]uint64{1})
	f([]uint64{1, 2, 3})
	f([]uint64{1750000000000000000, 1750000000000000500, 1749999999999000000})
	f([]uint64{^uint64(0), 0, 1, ^uint64(0) - 1})

	data := marshalSeqs(nil, nil, []uint64{1, 2, 3})
	if _, err := unmarshalSeqs(nil, data, 4); err == nil {
		t.Fatalf("expecting error when unmarshaling more seqs than marshaled")
	}
	if _, err := unmarshalSeqs(nil, data, 2); err == nil {
		t.Fatalf("expecting error when unmarshaling fewer seqs than marshaled")
	}
	if _, err := unmarshalSeqs(nil, []byte{1, 2, 3}, 2); err == nil {
		t.Fatalf("expecting error when unmarshaling invalid data")
	}
}

func TestRawRowsSortByWriteOrder(t *testing.T) {
	var rows []rawRow
	addRow := func(metricID, timestamp uint64, value float64, seq uint64) {
		rows = append(rows, rawRow{
			TSID:          TSID{MetricID: metricID},
			Timestamp:     int64(timestamp),
			Value:         value,
			PrecisionBits: 64,
			Seq:           seq,
		})
	}
	// Rows are added in the arbitrary order.
	addRow(1, 1000, 5, 10)
	addRow(2, 1000, 1, 1)
	addRow(1, 1000, 2, 20)
	addRow(1, 900, 3, 30)
	addRow(1, 1000, 4, 40)

	f := func(dedupEnabled bool, valuesExpected, seqsExpected []int64) {
		t.Helper()
		if dedupEnabled {
			SetDedupInterval(time.Second)
			defer SetDedupInterval(0)
		}
		rrm := getRawRowsMarshaler()
		mp := getInmemoryPart()
		rrm.marshalToInmemoryPart(mp, rows)
		putRawRowsMarshaler(rrm)

		bsr := getBlockStreamReader()
		bsr.MustInitFromInmemoryPart(mp)
		n := 0
		for bsr.NextBlock() {
			n++
			b := &bsr.Block
			if err := b.UnmarshalData(); err != nil {
				t.Fatalf("cannot unmarshal block: %s", err)
			}
			if b.bh.TSID.MetricID != 1 {
				continue
			}
			seqs := make([]int64, len(b.seqs))
			for i, seq := range b.seqs {
				seqs[i] = int64(seq / 10)
			}
			timestampsExpected := []int64{1000}
			if len(valuesExpected) == 4 {
				timestampsExpected = []int64{900, 1000, 1000, 1000}
			}
			// Rows for the same metric and timestamp are ordered by the write order.
			if b.bh.Scale != 0 || !reflect.DeepEqual(b.timestamps, timestampsExpected) ||
				!reflect.DeepEqual(b.values, valuesExpected) || !reflect.DeepEqual(seqs, seqsExpected) {
				t.Fatalf("unexpected block for dedupEnabled=%v; scale=%d;\ngot\n%v %v %v\nwant\n%v %v %v",
					dedupEnabled, b.bh.Scale, b.timestamps, b.values, seqs, timestampsExpected, valuesExpected, seqsExpected)
			}
		}
		putBlockStreamReader(bsr)
		putInmemoryPart(mp)
		if n != 2 {
			t.Fatalf("unexpected number of blocks; got %d; want 2", n)
		}
	}

	// De-duplication is disabled: all the rows are stored, sorted by (timestamp, write order).
	f(false, []int64{3, 5, 2, 4}, []int64{3, 1, 2, 4})
	// De-duplication is enabled: the timestamps 900 and 1000 belong to different dedup intervals,
	// so only the row with the timestamp 1000 is left. The last written row with this timestamp wins.
	f(true, []int64{4}, []int64{4})
}

func TestSeqsDirectory(t *testing.T) {
	f := func(blocksCount int) {
		t.Helper()
		var seqsDir []byte
		var seqsOffset uint64
		for i := 0; i < blocksCount; i++ {
			seqsSize := uint32(i%7 + 1)
			seqsDir = appendSeqsDirEntry(seqsDir, seqsOffset, seqsSize)
			seqsOffset += uint64(seqsSize) + 4
		}
		if len(seqsDir) != blocksCount*seqsDirEntrySize {
			t.Fatalf("unexpected directory size; got %d; want %d", len(seqsDir), blocksCount*seqsDirEntrySize)
		}
		seqsOffset = 0
		for i := 0; i < blocksCount; i++ {
			wantSize := uint32(i%7 + 1)
			gotOffset, gotSize := findSeqsRecord(seqsDir, uint32(i))
			if gotOffset != seqsOffset || gotSize != wantSize {
				t.Fatalf("unexpected record for the block #%d; got offset=%d, size=%d; want offset=%d, size=%d",
					i, gotOffset, gotSize, seqsOffset, wantSize)
			}
			seqsOffset += uint64(wantSize) + 4
		}
	}
	f(1)
	f(2)
	f(17)
}

// TestMarshalBlockWithSeqs verifies that the write sequence numbers are stored in the block
// when it is passed from the storage to the query side, and that the blocks without them
// are marshaled and unmarshaled like before.
func TestMarshalBlockWithSeqs(t *testing.T) {
	for _, tc := range []struct {
		name    string
		seqs    []uint64
		unknown bool
	}{
		{name: "with seqs", seqs: []uint64{1, 3, 2}},
		{name: "without seqs", seqs: []uint64{0, 0, 0}, unknown: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var tsid TSID
			tsid.MetricID = 1
			var b Block
			b.init(&tsid, []int64{1, 2, 3}, []int64{5, 6, 7}, tc.seqs, 0, 64)
			b.MarshalData(0, 0)
			src := MarshalBlock(nil, &b)

			var dst Block
			tail, err := UnmarshalBlock(&dst, src)
			if err != nil {
				t.Fatalf("UnmarshalBlock() failed unexpectedly: %s", err)
			}
			if len(tail) != 0 {
				t.Fatalf("unexpected tail after UnmarshalBlock(); got %d bytes; want 0", len(tail))
			}
			if err := dst.UnmarshalData(); err != nil {
				t.Fatalf("UnmarshalData() failed unexpectedly: %s", err)
			}
			// The write sequence numbers are not stored when they are unknown (all zeros).
			wantSeqs := tc.seqs
			if tc.unknown {
				wantSeqs = nil
			}
			if len(dst.seqs) != len(wantSeqs) {
				t.Fatalf("unexpected number of seqs after UnmarshalBlock(); got %d; want %d", len(dst.seqs), len(wantSeqs))
			}
			for i, seq := range wantSeqs {
				if dst.seqs[i] != seq {
					t.Fatalf("unexpected seq for the sample #%d; got %d; want %d", i, dst.seqs[i], seq)
				}
			}
		})
	}
}
