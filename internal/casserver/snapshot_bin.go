package casserver

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"time"

	"github.com/guilt/xet-server/internal/merklehash"
	"github.com/guilt/xet-server/internal/shardformat"
	"github.com/guilt/xet-server/internal/xorbformat"
)

const (
	// binarySnapshotMagic identifies the gzipped compact binary CAS snapshot
	// format (v3). Legacy v2 JSON snapshots remain readable via LoadSnapshot.
	binarySnapshotMagic   = "XETS"
	binarySnapshotVersion = 3

	secFileRecon        byte = 1
	secXorbFooters      byte = 2
	secXorbRawLength    byte = 3
	secXorbLastAccess   byte = 4
	secSHA256ToXet      byte = 5
	secChunkHashToShard byte = 6
	secShardBodies      byte = 7
	secEnd              byte = 0

	// Preallocation caps guard against panics/OOM on corrupt or truncated
	// varints during snapshot decode; maps and slices grow normally beyond
	// these hints if a legitimate snapshot is larger.
	maxSnapshotMapPrealloc   = 1 << 20
	maxSnapshotSlicePrealloc = 1 << 16
)

func preallocHint(count uint64, limit int) int {
	if count > uint64(limit) {
		return limit
	}
	return int(count)
}

// compactFooter drops per-chunk hashes, which are never read by casserver,
// proxycas, or reconwire (only offsets and NumChunks are needed). Dropping
// them cuts footer RAM by ~60 MB per 90 GiB cache and removes ~124 MB of
// hex-string churn during snapshot serialization.
func compactFooter(f xorbformat.FooterV1) xorbformat.FooterV1 {
	f.ChunkHashes = nil
	return f
}

func writeBinarySnapshot(s *Server, tmp *os.File) error {
	bw := bufio.NewWriterSize(tmp, 256*1024)
	gz, err := gzip.NewWriterLevel(bw, gzip.BestSpeed)
	if err != nil {
		return err
	}
	header := make([]byte, 8)
	copy(header[:4], binarySnapshotMagic)
	binary.BigEndian.PutUint32(header[4:], binarySnapshotVersion)
	if _, err := gz.Write(header); err != nil {
		gz.Close()
		return err
	}

	writeJSONSection := func(tag byte, v any) error {
		var buf bytes.Buffer
		if err := json.NewEncoder(&buf).Encode(v); err != nil {
			return err
		}
		if _, err := gz.Write([]byte{tag}); err != nil {
			return err
		}
		var lenBuf [binary.MaxVarintLen64]byte
		n := binary.PutUvarint(lenBuf[:], uint64(buf.Len()))
		if _, err := gz.Write(lenBuf[:n]); err != nil {
			return err
		}
		_, err := gz.Write(buf.Bytes())
		return err
	}

	s.fileReconMu.RLock()
	err = writeJSONSection(secFileRecon, s.fileRecon)
	s.fileReconMu.RUnlock()
	if err != nil {
		gz.Close()
		return err
	}

	s.xorbMu.RLock()
	err = writeXorbFootersBinary(gz, s.xorbFooters)
	if err == nil {
		err = writeXorbRawLengthsBinary(gz, s.xorbRawLength)
	}
	if err == nil && len(s.xorbLastAccess) > 0 {
		err = writeXorbLastAccessBinary(gz, s.xorbLastAccess)
	}
	s.xorbMu.RUnlock()
	if err != nil {
		gz.Close()
		return err
	}

	s.sha256Mu.RLock()
	err = writeJSONSection(secSHA256ToXet, s.sha256ToXet)
	s.sha256Mu.RUnlock()
	if err != nil {
		gz.Close()
		return err
	}

	s.chunkDedupMu.RLock()
	err = writeHashMapBinary(gz, secChunkHashToShard, s.chunkHashToShard)
	if err == nil {
		err = writeByteMapBinary(gz, secShardBodies, s.shardBodies)
	}
	s.chunkDedupMu.RUnlock()
	if err != nil {
		gz.Close()
		return err
	}

	if _, err := gz.Write([]byte{secEnd}); err != nil {
		gz.Close()
		return err
	}
	if err := gz.Close(); err != nil {
		return err
	}
	return bw.Flush()
}

func writeHashMapBinary(w io.Writer, tag byte, m map[merklehash.Hash]merklehash.Hash) error {
	var tmp [binary.MaxVarintLen64]byte
	if _, err := w.Write([]byte{tag}); err != nil {
		return err
	}
	n := binary.PutUvarint(tmp[:], uint64(len(m)))
	if _, err := w.Write(tmp[:n]); err != nil {
		return err
	}
	for k, v := range m {
		if _, err := w.Write(k[:]); err != nil {
			return err
		}
		if _, err := w.Write(v[:]); err != nil {
			return err
		}
	}
	return nil
}

func readHashMapBinary(r *bufio.Reader) (map[merklehash.Hash]merklehash.Hash, error) {
	count, err := binary.ReadUvarint(r)
	if err != nil {
		return nil, err
	}
	out := make(map[merklehash.Hash]merklehash.Hash, preallocHint(count, maxSnapshotMapPrealloc))
	for i := uint64(0); i < count; i++ {
		var k, v merklehash.Hash
		if _, err := io.ReadFull(r, k[:]); err != nil {
			return nil, err
		}
		if _, err := io.ReadFull(r, v[:]); err != nil {
			return nil, err
		}
		out[k] = v
	}
	return out, nil
}

func writeByteMapBinary(w io.Writer, tag byte, m map[merklehash.Hash][]byte) error {
	var tmp [binary.MaxVarintLen64]byte
	if _, err := w.Write([]byte{tag}); err != nil {
		return err
	}
	n := binary.PutUvarint(tmp[:], uint64(len(m)))
	if _, err := w.Write(tmp[:n]); err != nil {
		return err
	}
	for k, v := range m {
		if _, err := w.Write(k[:]); err != nil {
			return err
		}
		n = binary.PutUvarint(tmp[:], uint64(len(v)))
		if _, err := w.Write(tmp[:n]); err != nil {
			return err
		}
		if _, err := w.Write(v); err != nil {
			return err
		}
	}
	return nil
}

func readByteMapBinary(r *bufio.Reader) (map[merklehash.Hash][]byte, error) {
	count, err := binary.ReadUvarint(r)
	if err != nil {
		return nil, err
	}
	out := make(map[merklehash.Hash][]byte, preallocHint(count, maxSnapshotMapPrealloc))
	for i := uint64(0); i < count; i++ {
		var k merklehash.Hash
		if _, err := io.ReadFull(r, k[:]); err != nil {
			return nil, err
		}
		size, err := binary.ReadUvarint(r)
		if err != nil {
			return nil, err
		}
		if size > math.MaxInt64 {
			return nil, fmt.Errorf("byte section value too large: %d", size)
		}
		buf := bytes.NewBuffer(make([]byte, 0, preallocHint(size, maxSnapshotSlicePrealloc)))
		copied, err := io.CopyN(buf, r, int64(size))
		if err != nil {
			return nil, err
		}
		if uint64(copied) != size {
			return nil, io.ErrUnexpectedEOF
		}
		out[k] = buf.Bytes()
	}
	return out, nil
}

func writeXorbFootersBinary(w io.Writer, footers map[merklehash.Hash]xorbformat.FooterV1) error {
	var tmp [binary.MaxVarintLen64]byte
	if _, err := w.Write([]byte{secXorbFooters}); err != nil {
		return err
	}
	n := binary.PutUvarint(tmp[:], uint64(len(footers)))
	if _, err := w.Write(tmp[:n]); err != nil {
		return err
	}
	for hash, f := range footers {
		if _, err := w.Write(hash[:]); err != nil {
			return err
		}
		n = binary.PutUvarint(tmp[:], uint64(f.NumChunks))
		if _, err := w.Write(tmp[:n]); err != nil {
			return err
		}
		if err := writeDeltaUint32s(w, f.ChunkBoundaryOffsets, tmp[:]); err != nil {
			return err
		}
		if err := writeDeltaUint32s(w, f.UnpackedChunkOffsets, tmp[:]); err != nil {
			return err
		}
	}
	return nil
}

func writeDeltaUint32s(w io.Writer, vals []uint32, tmp []byte) error {
	n := binary.PutUvarint(tmp, uint64(len(vals)))
	if _, err := w.Write(tmp[:n]); err != nil {
		return err
	}
	var prev int64
	for _, v := range vals {
		cur := int64(v)
		n = binary.PutVarint(tmp, cur-prev)
		if _, err := w.Write(tmp[:n]); err != nil {
			return err
		}
		prev = cur
	}
	return nil
}

func readDeltaUint32s(r *bufio.Reader) ([]uint32, error) {
	count, err := binary.ReadUvarint(r)
	if err != nil {
		return nil, err
	}
	if count == 0 {
		return nil, nil
	}
	if count > math.MaxUint32 {
		return nil, fmt.Errorf("delta slice count out of uint32 range: %d", count)
	}
	out := make([]uint32, 0, preallocHint(count, maxSnapshotSlicePrealloc))
	var prev int64
	for i := uint64(0); i < count; i++ {
		delta, err := binary.ReadVarint(r)
		if err != nil {
			return nil, err
		}
		cur := prev + delta
		if cur < 0 || cur > math.MaxUint32 {
			return nil, fmt.Errorf("delta offset out of uint32 range: %d", cur)
		}
		out = append(out, uint32(cur))
		prev = cur
	}
	return out, nil
}

func writeXorbRawLengthsBinary(w io.Writer, lengths map[merklehash.Hash]int64) error {
	var tmp [binary.MaxVarintLen64]byte
	if _, err := w.Write([]byte{secXorbRawLength}); err != nil {
		return err
	}
	n := binary.PutUvarint(tmp[:], uint64(len(lengths)))
	if _, err := w.Write(tmp[:n]); err != nil {
		return err
	}
	for hash, size := range lengths {
		if _, err := w.Write(hash[:]); err != nil {
			return err
		}
		n = binary.PutVarint(tmp[:], size)
		if _, err := w.Write(tmp[:n]); err != nil {
			return err
		}
	}
	return nil
}

func writeXorbLastAccessBinary(w io.Writer, lastAccess map[merklehash.Hash]time.Time) error {
	var nonZero int
	for _, t := range lastAccess {
		if !t.IsZero() {
			nonZero++
		}
	}
	if nonZero == 0 {
		return nil
	}
	var tmp [binary.MaxVarintLen64]byte
	if _, err := w.Write([]byte{secXorbLastAccess}); err != nil {
		return err
	}
	n := binary.PutUvarint(tmp[:], uint64(nonZero))
	if _, err := w.Write(tmp[:n]); err != nil {
		return err
	}
	for hash, t := range lastAccess {
		if t.IsZero() {
			continue
		}
		if _, err := w.Write(hash[:]); err != nil {
			return err
		}
		n = binary.PutVarint(tmp[:], t.UnixNano())
		if _, err := w.Write(tmp[:n]); err != nil {
			return err
		}
	}
	return nil
}

func loadBinarySnapshot(s *Server, r *bufio.Reader, path string, strict bool) error {
	header := make([]byte, 8)
	if _, err := io.ReadFull(r, header); err != nil {
		return fmt.Errorf("casserver: read binary snapshot header: %w", err)
	}
	ver := int(binary.BigEndian.Uint32(header[4:]))
	if ver != binarySnapshotVersion {
		if strict {
			return fmt.Errorf("unsupported CAS snapshot version %d", ver)
		}
		slog.Warn("casserver: snapshot version mismatch; starting fresh (xorbs on disk remain, indices will rebuild on next upload)",
			"snapshotVersion", ver, "expectedVersion", binarySnapshotVersion, "path", path)
		return nil
	}

	readJSONSection := func(dst any) error {
		size, err := binary.ReadUvarint(r)
		if err != nil {
			return err
		}
		if size > math.MaxInt64 {
			return fmt.Errorf("json section size too large: %d", size)
		}
		return json.NewDecoder(io.LimitReader(r, int64(size))).Decode(dst)
	}

	var fileRecon map[merklehash.Hash][]shardformat.FileDataSequenceEntry
	var footers map[merklehash.Hash]xorbformat.FooterV1
	var rawLengths map[merklehash.Hash]int64
	lastAccess := make(map[merklehash.Hash]time.Time)
	var sha256ToXet map[string]merklehash.Hash
	var chunkHashToShard map[merklehash.Hash]merklehash.Hash
	var shardBodies map[merklehash.Hash][]byte

	for {
		tag, err := r.ReadByte()
		if err != nil {
			return fmt.Errorf("casserver: read binary snapshot section tag: %w", err)
		}
		if tag == secEnd {
			break
		}
		switch tag {
		case secFileRecon:
			if err := readJSONSection(&fileRecon); err != nil {
				return fmt.Errorf("casserver: parse file_recon: %w", err)
			}
		case secXorbFooters:
			count, err := binary.ReadUvarint(r)
			if err != nil {
				return fmt.Errorf("casserver: parse xorb_footers count: %w", err)
			}
			footers = make(map[merklehash.Hash]xorbformat.FooterV1, preallocHint(count, maxSnapshotMapPrealloc))
			for i := uint64(0); i < count; i++ {
				var hash merklehash.Hash
				if _, err := io.ReadFull(r, hash[:]); err != nil {
					return fmt.Errorf("casserver: parse xorb_footers hash: %w", err)
				}
				numChunks, err := binary.ReadUvarint(r)
				if err != nil {
					return fmt.Errorf("casserver: parse xorb_footers numChunks: %w", err)
				}
				if numChunks > math.MaxUint32 {
					return fmt.Errorf("casserver: parse xorb_footers numChunks out of uint32 range: %d", numChunks)
				}
				bounds, err := readDeltaUint32s(r)
				if err != nil {
					return fmt.Errorf("casserver: parse xorb_footers boundary offsets: %w", err)
				}
				unpacked, err := readDeltaUint32s(r)
				if err != nil {
					return fmt.Errorf("casserver: parse xorb_footers unpacked offsets: %w", err)
				}
				if uint64(len(bounds)) != numChunks || uint64(len(unpacked)) != numChunks {
					return fmt.Errorf("casserver: parse xorb_footers length mismatch for %s: numChunks=%d bounds=%d unpacked=%d",
						hash.Hex(), numChunks, len(bounds), len(unpacked))
				}
				footers[hash] = xorbformat.FooterV1{
					XorbHash:             hash,
					ChunkBoundaryOffsets: bounds,
					UnpackedChunkOffsets: unpacked,
					NumChunks:            uint32(numChunks),
				}
			}
		case secXorbRawLength:
			count, err := binary.ReadUvarint(r)
			if err != nil {
				return fmt.Errorf("casserver: parse xorb_raw_length count: %w", err)
			}
			rawLengths = make(map[merklehash.Hash]int64, preallocHint(count, maxSnapshotMapPrealloc))
			for i := uint64(0); i < count; i++ {
				var hash merklehash.Hash
				if _, err := io.ReadFull(r, hash[:]); err != nil {
					return fmt.Errorf("casserver: parse xorb_raw_length hash: %w", err)
				}
				size, err := binary.ReadVarint(r)
				if err != nil {
					return fmt.Errorf("casserver: parse xorb_raw_length size: %w", err)
				}
				rawLengths[hash] = size
			}
		case secXorbLastAccess:
			count, err := binary.ReadUvarint(r)
			if err != nil {
				return fmt.Errorf("casserver: parse xorb_last_access count: %w", err)
			}
			lastAccess = make(map[merklehash.Hash]time.Time, preallocHint(count, maxSnapshotMapPrealloc))
			for i := uint64(0); i < count; i++ {
				var hash merklehash.Hash
				if _, err := io.ReadFull(r, hash[:]); err != nil {
					return fmt.Errorf("casserver: parse xorb_last_access hash: %w", err)
				}
				ns, err := binary.ReadVarint(r)
				if err != nil {
					return fmt.Errorf("casserver: parse xorb_last_access time: %w", err)
				}
				lastAccess[hash] = time.Unix(0, ns).UTC()
			}
		case secSHA256ToXet:
			if err := readJSONSection(&sha256ToXet); err != nil {
				return fmt.Errorf("casserver: parse sha256_to_xet: %w", err)
			}
		case secChunkHashToShard:
			chunkHashToShard, err = readHashMapBinary(r)
			if err != nil {
				return fmt.Errorf("casserver: parse chunk_hash_to_shard: %w", err)
			}
		case secShardBodies:
			shardBodies, err = readByteMapBinary(r)
			if err != nil {
				return fmt.Errorf("casserver: parse shard_bodies: %w", err)
			}
		default:
			return fmt.Errorf("casserver: unknown binary snapshot section tag %d", tag)
		}
	}

	applyRestoredSnapshot(s, fileRecon, footers, rawLengths, lastAccess, sha256ToXet, chunkHashToShard, shardBodies)
	return nil
}

func applyRestoredSnapshot(
	s *Server,
	fileRecon map[merklehash.Hash][]shardformat.FileDataSequenceEntry,
	footers map[merklehash.Hash]xorbformat.FooterV1,
	rawLengths map[merklehash.Hash]int64,
	lastAccess map[merklehash.Hash]time.Time,
	sha256ToXet map[string]merklehash.Hash,
	chunkHashToShard map[merklehash.Hash]merklehash.Hash,
	shardBodies map[merklehash.Hash][]byte,
) {
	if fileRecon != nil {
		s.fileRecon = fileRecon
	}
	if footers != nil {
		for h, ft := range footers {
			if ft.ChunkHashes != nil {
				footers[h] = compactFooter(ft)
			}
		}
		s.xorbFooters = footers
	}
	if rawLengths != nil {
		s.xorbRawLength = rawLengths
		for hash := range rawLengths {
			if _, ok := s.xorbLastAccess[hash]; !ok {
				s.xorbLastAccess[hash] = lastAccess[hash]
			}
		}
	}
	if sha256ToXet != nil {
		s.sha256ToXet = sha256ToXet
	}
	if chunkHashToShard != nil {
		s.chunkHashToShard = chunkHashToShard
	}
	if shardBodies != nil {
		for hash, body := range shardBodies {
			shard, err := shardformat.ReadShard(bytes.NewReader(body))
			if err != nil {
				continue
			}
			for _, x := range shard.Xorbs {
				if _, exists := s.xorbToShard[x.Header.XorbHash]; !exists {
					s.xorbToShard[x.Header.XorbHash] = hash
				}
			}
		}
		s.shardBodies = shardBodies
	}
}
