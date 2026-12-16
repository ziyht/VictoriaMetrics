package storage

import (
	"encoding/binary"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/logger"
)

// The write sequence numbers of the samples (see rawRow.Seq) are stored in a separate
// file named seqsFilename in the part directory, so values.bin, timestamps.bin, index.bin
// and metaindex.bin keep the original format: VictoriaMetrics without the write order
// tracking can read and merge such parts, since it ignores the unknown file.
//
// The file contains a record per block in the order of the blocks in index.bin:
//
//	[uint32 seqsSize][seqsData]
//
// followed by a directory, which allows reading the record of any block by the ordinal number
// of the block in the part (the blocks are numbered in the order of their headers in index.bin),
// and by a footer:
//
//	[directory: seqsDirEntrySize bytes per block][uint64 directoryOffset][uint32 blocksCount][uint32 seqsMagic]
//
// seqsData is empty for blocks without the write order (for example, for the data written
// by VictoriaMetrics without the write order tracking).

const (
	seqsMagic = 0x56575351 // "VWSQ"

	// seqsDirEntrySize is the size of a directory entry in the seqs file.
	// The entry contains seqsOffset (uint64) and seqsSize (uint32) of a block.
	seqsDirEntrySize = 8 + 4

	// seqsFooterSize is the size of the footer in the seqs file.
	// The footer contains the offset of the directory (uint64), the number of the directory
	// entries (uint32) and seqsMagic (uint32).
	seqsFooterSize = 8 + 4 + 4
)

// appendSeqsDirEntry appends the directory entry for the next block to dst and returns the result.
func appendSeqsDirEntry(dst []byte, seqsOffset uint64, seqsSize uint32) []byte {
	dst = binary.BigEndian.AppendUint64(dst, seqsOffset)
	return binary.BigEndian.AppendUint32(dst, seqsSize)
}

// findSeqsRecord returns the offset and the size of the seqs record for the block
// with the given ordinal number in the part.
func findSeqsRecord(seqsDir []byte, blockIdx uint32) (seqsOffset uint64, seqsSize uint32) {
	if uint64(blockIdx)*seqsDirEntrySize >= uint64(len(seqsDir)) {
		logger.Panicf("FATAL: cannot find the write sequence numbers for the block #%d in the seqs file; the directory contains %d entries",
			blockIdx, len(seqsDir)/seqsDirEntrySize)
		return 0, 0
	}
	entry := seqsDir[uint64(blockIdx)*seqsDirEntrySize:]
	return binary.BigEndian.Uint64(entry), binary.BigEndian.Uint32(entry[8:])
}

// getSeqsDir returns the directory of the seqs file for p. The directory is read
// from the seqs file on the first call and is cached afterwards.
//
// p must have the seqs file (see partHeader.HasWriteSeqs).
func (p *part) getSeqsDir() []byte {
	if d := p.seqsDir.Load(); d != nil {
		return *d
	}
	if p.seqsFile == nil {
		logger.Panicf("FATAL: the part %q has no file %q, while its header has hasWriteSeqs set to true", p.path, seqsFilename)
	}
	footer := make([]byte, seqsFooterSize)
	p.seqsFile.MustReadAt(footer, int64(p.seqsSize-seqsFooterSize))
	if binary.BigEndian.Uint32(footer[12:]) != seqsMagic {
		logger.Panicf("FATAL: invalid footer in %q in the part %q", seqsFilename, p.path)
	}
	directoryOffset := binary.BigEndian.Uint64(footer)
	blocksCount := binary.BigEndian.Uint32(footer[8:])
	if directoryOffset > p.seqsSize-seqsFooterSize || uint64(blocksCount)*seqsDirEntrySize != p.seqsSize-seqsFooterSize-directoryOffset {
		logger.Panicf("FATAL: invalid directory in %q in the part %q; directoryOffset=%d, blocksCount=%d, fileSize=%d",
			seqsFilename, p.path, directoryOffset, blocksCount, p.seqsSize)
	}
	seqsDir := make([]byte, uint64(blocksCount)*seqsDirEntrySize)
	p.seqsFile.MustReadAt(seqsDir, int64(directoryOffset))
	p.seqsDir.Store(&seqsDir)
	return seqsDir
}

// marshalSeqsFooter appends the footer of the seqs file to dst and returns the result.
func marshalSeqsFooter(dst []byte, directoryOffset uint64, blocksCount uint32) []byte {
	dst = binary.BigEndian.AppendUint64(dst, directoryOffset)
	dst = binary.BigEndian.AppendUint32(dst, blocksCount)
	return binary.BigEndian.AppendUint32(dst, seqsMagic)
}
