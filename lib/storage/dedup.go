package storage

import (
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/decimal"
)

// SetDedupInterval sets the deduplication interval, which is applied to raw samples during data ingestion and querying.
//
// De-duplication is disabled if dedupInterval is 0.
//
// This function must be called before initializing the storage.
func SetDedupInterval(dedupInterval time.Duration) {
	globalDedupInterval = dedupInterval.Milliseconds()
}

// GetDedupInterval returns the dedup interval in milliseconds, which has been set via SetDedupInterval.
func GetDedupInterval() int64 {
	return globalDedupInterval
}

var globalDedupInterval int64

func isDedupEnabled() bool {
	return globalDedupInterval > 0
}

// DeduplicateSamples removes samples from src* if they are closer to each other than dedupInterval in milliseconds.
//
// The write order of the samples with identical timestamps is unknown, so the maximum value
// is kept among them. Use DeduplicateSamplesWithSeq if the write order is known.
func DeduplicateSamples(srcTimestamps []int64, srcValues []float64, dedupInterval int64) ([]int64, []float64) {
	timestamps, values, _ := deduplicateSamples(srcTimestamps, srcValues, nil, dedupInterval)
	return timestamps, values
}

// DeduplicateSamplesWithSeq removes samples from src* if they are closer to each other than dedupInterval in milliseconds.
//
// srcSeqs contains the write sequence numbers for srcValues: a sample with a bigger sequence number
// is written later. If multiple samples have the same timestamp, then the last written sample is kept.
// A zero sequence number means an unknown write order, i.e. the oldest sample; the maximum value
// is kept among samples with the unknown write order.
//
// A stale NaN marker is always preferred over the other samples with the same timestamp.
func DeduplicateSamplesWithSeq(srcTimestamps []int64, srcValues []float64, srcSeqs []uint64, dedupInterval int64) ([]int64, []float64) {
	timestamps, values, _ := deduplicateSamples(srcTimestamps, srcValues, srcSeqs, dedupInterval)
	return timestamps, values
}

func deduplicateSamples(srcTimestamps []int64, srcValues []float64, srcSeqs []uint64, dedupInterval int64) ([]int64, []float64, []uint64) {
	if !needsDedup(srcTimestamps, dedupInterval) {
		// Fast path - nothing to deduplicate
		return srcTimestamps, srcValues, srcSeqs
	}
	tsNext := srcTimestamps[0] + dedupInterval - 1
	tsNext -= tsNext % dedupInterval
	dstTimestamps := srcTimestamps[:0]
	dstValues := srcValues[:0]
	dstSeqs := srcSeqs[:0]
	for i, ts := range srcTimestamps[1:] {
		if ts <= tsNext {
			continue
		}
		// Choose the value with the timestamp equal to tsPrev.
		// See https://github.com/VictoriaMetrics/VictoriaMetrics/issues/3333
		vPrev, seqPrev := chooseLastWrittenSampleFloat(srcTimestamps, srcValues, srcSeqs, i)
		dstTimestamps = append(dstTimestamps, srcTimestamps[i])
		dstValues = append(dstValues, vPrev)
		dstSeqs = append(dstSeqs, seqPrev)
		tsNext += dedupInterval
		if tsNext < ts {
			tsNext = ts + dedupInterval - 1
			tsNext -= tsNext % dedupInterval
		}
	}
	j := len(srcTimestamps) - 1
	vPrev, seqPrev := chooseLastWrittenSampleFloat(srcTimestamps, srcValues, srcSeqs, j)
	dstTimestamps = append(dstTimestamps, srcTimestamps[j])
	dstValues = append(dstValues, vPrev)
	dstSeqs = append(dstSeqs, seqPrev)
	return dstTimestamps, dstValues, dstSeqs
}

// chooseLastWrittenSampleFloat returns the value and the write sequence number to keep among
// srcValues[j-k:] with the timestamps equal to srcTimestamps[j], where k>=0.
func chooseLastWrittenSampleFloat(srcTimestamps []int64, srcValues []float64, srcSeqs []uint64, j int) (float64, uint64) {
	tsPrev := srcTimestamps[j]
	vPrev := srcValues[j]
	seqPrev := seqAt(srcSeqs, j)
	for j > 0 && srcTimestamps[j-1] == tsPrev {
		j--
		// always prefer a non-decimal.StaleNaN value, see https://github.com/VictoriaMetrics/VictoriaMetrics/issues/10196
		if decimal.IsStaleNaN(srcValues[j]) {
			continue
		}
		if decimal.IsStaleNaN(vPrev) {
			vPrev, seqPrev = srcValues[j], seqAt(srcSeqs, j)
			continue
		}
		vPrev, seqPrev = lastWrittenValue(srcValues[j], seqAt(srcSeqs, j), vPrev, seqPrev)
	}
	return vPrev, seqPrev
}

func deduplicateSamplesDuringMerge(srcTimestamps, srcValues []int64, srcSeqs []uint64, dedupInterval int64) ([]int64, []int64, []uint64) {
	if !needsDedup(srcTimestamps, dedupInterval) {
		// Fast path - nothing to deduplicate
		return srcTimestamps, srcValues, srcSeqs
	}
	tsNext := srcTimestamps[0] + dedupInterval - 1
	tsNext -= tsNext % dedupInterval
	dstTimestamps := srcTimestamps[:0]
	dstValues := srcValues[:0]
	dstSeqs := srcSeqs[:0]
	for i, ts := range srcTimestamps[1:] {
		if ts <= tsNext {
			continue
		}
		// Choose the value with the timestamp equal to tsPrev.
		// See https://github.com/VictoriaMetrics/VictoriaMetrics/issues/3333
		vPrev, seqPrev := chooseLastWrittenSampleInt64(srcTimestamps, srcValues, srcSeqs, i)
		dstTimestamps = append(dstTimestamps, srcTimestamps[i])
		dstValues = append(dstValues, vPrev)
		dstSeqs = append(dstSeqs, seqPrev)
		tsNext += dedupInterval
		if tsNext < ts {
			tsNext = ts + dedupInterval - 1
			tsNext -= tsNext % dedupInterval
		}
	}
	j := len(srcTimestamps) - 1
	vPrev, seqPrev := chooseLastWrittenSampleInt64(srcTimestamps, srcValues, srcSeqs, j)
	dstTimestamps = append(dstTimestamps, srcTimestamps[j])
	dstValues = append(dstValues, vPrev)
	dstSeqs = append(dstSeqs, seqPrev)
	return dstTimestamps, dstValues, dstSeqs
}

// chooseLastWrittenSampleInt64 returns the value and the write sequence number to keep among
// srcValues[j-k:] with the timestamps equal to srcTimestamps[j], where k>=0.
func chooseLastWrittenSampleInt64(srcTimestamps []int64, srcValues []int64, srcSeqs []uint64, j int) (int64, uint64) {
	tsPrev := srcTimestamps[j]
	vPrev := srcValues[j]
	seqPrev := seqAt(srcSeqs, j)
	for j > 0 && srcTimestamps[j-1] == tsPrev {
		j--
		// always prefer a non-decimal.StaleNaN value, see https://github.com/VictoriaMetrics/VictoriaMetrics/issues/10196
		if decimal.IsStaleNaNInt64(srcValues[j]) {
			continue
		}
		if decimal.IsStaleNaNInt64(vPrev) {
			vPrev, seqPrev = srcValues[j], seqAt(srcSeqs, j)
			continue
		}
		vPrev, seqPrev = lastWrittenValue(srcValues[j], seqAt(srcSeqs, j), vPrev, seqPrev)
	}
	return vPrev, seqPrev
}

// lastWrittenValue returns the value to keep between two non-stale samples with the same timestamp:
// the last written one, i.e. the sample with a bigger write sequence number.
// The maximum value is kept if the write sequence numbers are the same
// (usually this means that the write order is unknown, i.e. both are zero).
func lastWrittenValue[V float64 | int64](v V, seq uint64, vPrev V, seqPrev uint64) (V, uint64) {
	switch {
	case seq > seqPrev:
		return v, seq
	case seq < seqPrev:
		return vPrev, seqPrev
	case v > vPrev:
		return v, seq
	default:
		return vPrev, seqPrev
	}
}

// seqAt returns the write sequence number for the sample i. Zero is returned if the write order isn't known.
func seqAt(seqs []uint64, i int) uint64 {
	if len(seqs) == 0 {
		return 0
	}
	return seqs[i]
}

func needsDedup(timestamps []int64, dedupInterval int64) bool {
	if len(timestamps) < 2 || dedupInterval <= 0 {
		return false
	}
	tsNext := timestamps[0] + dedupInterval - 1
	tsNext -= tsNext % dedupInterval
	for _, ts := range timestamps[1:] {
		if ts <= tsNext {
			return true
		}
		tsNext += dedupInterval
		if tsNext < ts {
			tsNext = ts + dedupInterval - 1
			tsNext -= tsNext % dedupInterval
		}
	}
	return false
}
