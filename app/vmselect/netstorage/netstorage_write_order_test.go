package netstorage

import (
	"reflect"
	"testing"
)

// TestMergeSortBlocksWithSeq verifies that the last written sample is kept among the samples
// with the same timestamp, when the de-duplication is enabled.
func TestMergeSortBlocksWithSeq(t *testing.T) {
	f := func(dedupInterval int64, blocks []*sortBlock, valuesExpected []float64) {
		t.Helper()
		var result Result
		sbh := getSortBlocksHeap()
		sbh.sbs = append(sbh.sbs[:0], blocks...)
		mergeSortBlocks(&result, sbh, dedupInterval)
		putSortBlocksHeap(sbh)
		if !reflect.DeepEqual(result.Values, valuesExpected) {
			t.Fatalf("unexpected values for dedupInterval=%d;\ngot\n%v\nwant\n%v", dedupInterval, result.Values, valuesExpected)
		}
		if len(result.Timestamps) != len(valuesExpected) {
			t.Fatalf("unexpected number of samples; got %d; want %d", len(result.Timestamps), len(valuesExpected))
		}
	}
	newBlock := func(timestamps []int64, values []float64, seqs []uint64) *sortBlock {
		return &sortBlock{Timestamps: timestamps, Values: values, Seqs: seqs}
	}

	// The samples with the same timestamp are located in distinct blocks (parts).
	// The last written sample wins, regardless of the value and of the block order.
	f(1, []*sortBlock{
		newBlock([]int64{100}, []float64{5}, []uint64{1}),
		newBlock([]int64{100}, []float64{2}, []uint64{2}),
	}, []float64{2})
	f(1, []*sortBlock{
		newBlock([]int64{100}, []float64{2}, []uint64{2}),
		newBlock([]int64{100}, []float64{5}, []uint64{1}),
	}, []float64{2})
	f(1, []*sortBlock{
		newBlock([]int64{100}, []float64{2}, []uint64{1}),
		newBlock([]int64{100}, []float64{5}, []uint64{2}),
	}, []float64{5})
	f(1, []*sortBlock{
		newBlock([]int64{100}, []float64{5}, []uint64{3}),
		newBlock([]int64{100}, []float64{5}, []uint64{1}),
		newBlock([]int64{100}, []float64{2}, []uint64{2}),
	}, []float64{5})
	// The replicated samples with the biggest write sequence number must be kept
	// when the identical samples are skipped.
	f(1, []*sortBlock{
		newBlock([]int64{100}, []float64{5}, []uint64{1}),
		newBlock([]int64{100}, []float64{5}, []uint64{3}),
		newBlock([]int64{100}, []float64{2}, []uint64{2}),
	}, []float64{5})
	f(1, []*sortBlock{
		newBlock([]int64{100}, []float64{2}, []uint64{2}),
		newBlock([]int64{100}, []float64{5}, []uint64{3}),
		newBlock([]int64{100}, []float64{5}, []uint64{1}),
	}, []float64{5})

	// The samples with the same timestamp are located in a single block.
	f(1, []*sortBlock{
		newBlock([]int64{100, 100}, []float64{5, 2}, []uint64{1, 2}),
	}, []float64{2})
	f(1, []*sortBlock{
		newBlock([]int64{100, 100}, []float64{2, 5}, []uint64{1, 2}),
	}, []float64{5})

	// The samples with an unknown write order (zero seq) are older than the other samples.
	f(1, []*sortBlock{
		newBlock([]int64{100}, []float64{5}, nil),
		newBlock([]int64{100}, []float64{2}, []uint64{1}),
	}, []float64{2})
	f(1, []*sortBlock{
		newBlock([]int64{100}, []float64{5}, []uint64{1}),
		newBlock([]int64{100}, []float64{2}, nil),
	}, []float64{5})
	// The maximum value is kept if the write order is unknown for all the samples.
	f(1, []*sortBlock{
		newBlock([]int64{100}, []float64{2}, nil),
		newBlock([]int64{100}, []float64{5}, nil),
	}, []float64{5})

	// Samples with distinct timestamps aren't affected.
	f(1, []*sortBlock{
		newBlock([]int64{100, 300}, []float64{5, 7}, []uint64{1, 1}),
		newBlock([]int64{200, 400}, []float64{2, 4}, []uint64{2, 2}),
	}, []float64{5, 2, 7, 4})

	// The de-duplication is disabled: all the samples are returned.
	f(0, []*sortBlock{
		newBlock([]int64{100}, []float64{5}, []uint64{1}),
		newBlock([]int64{100}, []float64{2}, []uint64{2}),
	}, []float64{5, 2})
}
