package proxyhub

import "sync/atomic"

// DownloadSource identifies the endpoint/protocol a file download used.
type DownloadSource uint8

const (
	DownloadSourceResolveGet DownloadSource = iota
	DownloadSourceResolveHead
	DownloadSourceLFSObject
	DownloadSourceLFSDirect
	downloadSourceCount
)

var DownloadSourceLabels = [downloadSourceCount]string{
	DownloadSourceResolveGet:  "resolve_get",
	DownloadSourceResolveHead: "resolve_head",
	DownloadSourceLFSObject:   "lfs_object",
	DownloadSourceLFSDirect:   "lfs_direct",
}

// DownloadMode identifies how bytes were delivered to the client.
type DownloadMode uint8

const (
	DownloadModeStream DownloadMode = iota
	DownloadModePresign
	downloadModeCount
)

var DownloadModeLabels = [downloadModeCount]string{
	DownloadModeStream:  "stream",
	DownloadModePresign: "presign",
}

// DownloadOutcome identifies the cache/upstream result of a download request.
type DownloadOutcome uint8

const (
	DownloadOutcomeHit DownloadOutcome = iota
	DownloadOutcomeRevalidated
	DownloadOutcomeDedup
	DownloadOutcomeStale
	DownloadOutcomeMiss
	DownloadOutcomePassthrough
	DownloadOutcomeRangeInvalid
	DownloadOutcomeError
	downloadOutcomeCount
)

var DownloadOutcomeLabels = [downloadOutcomeCount]string{
	DownloadOutcomeHit:          "hit",
	DownloadOutcomeRevalidated:  "revalidated",
	DownloadOutcomeDedup:        "dedup",
	DownloadOutcomeStale:        "stale",
	DownloadOutcomeMiss:         "miss",
	DownloadOutcomePassthrough:  "passthrough",
	DownloadOutcomeRangeInvalid: "range_invalid",
	DownloadOutcomeError:        "error",
}

// SaveResult identifies the outcome of persisting a downloaded object.
type SaveResult uint8

const (
	SaveResultOKLink SaveResult = iota
	SaveResultOKPut
	SaveResultOKS3Stream
	SaveResultSizeMismatch
	SaveResultContentMismatch
	SaveResultError
	saveResultCount
)

var SaveResultLabels = [saveResultCount]string{
	SaveResultOKLink:          "ok_link",
	SaveResultOKPut:           "ok_put",
	SaveResultOKS3Stream:      "ok_s3_stream",
	SaveResultSizeMismatch:    "size_mismatch",
	SaveResultContentMismatch: "content_mismatch",
	SaveResultError:           "error",
}

// GitKind identifies the Git/LFS HTTP endpoint class.
type GitKind uint8

const (
	GitKindDiscovery GitKind = iota
	GitKindFetch
	GitKindLFSBatchDownload
	GitKindLFSBatchUpload
	GitKindLFSDirect
	GitKindLFSOther
	gitKindCount
)

var GitKindLabels = [gitKindCount]string{
	GitKindDiscovery:        "discovery",
	GitKindFetch:            "fetch",
	GitKindLFSBatchDownload: "lfs_batch_download",
	GitKindLFSBatchUpload:   "lfs_batch_upload",
	GitKindLFSDirect:        "lfs_direct",
	GitKindLFSOther:         "lfs_other",
}

// GitOutcome identifies the result of a Git/LFS request.
type GitOutcome uint8

const (
	GitOutcomeOK GitOutcome = iota
	GitOutcomeOffline
	GitOutcomeError
	gitOutcomeCount
)

var GitOutcomeLabels = [gitOutcomeCount]string{
	GitOutcomeOK:      "ok",
	GitOutcomeOffline: "offline",
	GitOutcomeError:   "error",
}

// LFSBatchAction identifies how an object in an LFS download batch was answered.
type LFSBatchAction uint8

const (
	LFSBatchActionPresign LFSBatchAction = iota
	LFSBatchActionProxyAction
	LFSBatchActionOfflineMiss
	LFSBatchActionError
	lfsBatchActionCount
)

var LFSBatchActionLabels = [lfsBatchActionCount]string{
	LFSBatchActionPresign:     "presign",
	LFSBatchActionProxyAction: "proxy_action",
	LFSBatchActionOfflineMiss: "offline_miss",
	LFSBatchActionError:       "error",
}

// ExplorerOutcome identifies the result of an explorer web request.
type ExplorerOutcome uint8

const (
	ExplorerOutcomeRoot ExplorerOutcome = iota
	ExplorerOutcomeHit
	ExplorerOutcomeMiss
	ExplorerOutcomeStale
	ExplorerOutcomeError
	explorerOutcomeCount
)

var ExplorerOutcomeLabels = [explorerOutcomeCount]string{
	ExplorerOutcomeRoot:  "root",
	ExplorerOutcomeHit:   "hit",
	ExplorerOutcomeMiss:  "miss",
	ExplorerOutcomeStale: "stale",
	ExplorerOutcomeError: "error",
}

type downloadMetrics struct {
	requests      [downloadSourceCount][downloadModeCount][downloadOutcomeCount]atomic.Uint64
	rangeRequests [downloadSourceCount][downloadModeCount]atomic.Uint64
	invalidations [downloadSourceCount + 1]atomic.Uint64 // last slot: lfs_batch

	bytesCacheRead           atomic.Uint64
	bytesUpstreamCached      atomic.Uint64
	bytesUpstreamPassthrough atomic.Uint64
	bytesPresignLogical      atomic.Uint64

	saves [saveResultCount]atomic.Uint64

	gitRequests     [gitKindCount][gitOutcomeCount]atomic.Uint64
	lfsBatchActions [lfsBatchActionCount]atomic.Uint64
	explorer        [explorerOutcomeCount]atomic.Uint64
}

// DownloadStats is a point-in-time snapshot of download, Git/LFS, and explorer counters.
type DownloadStats struct {
	Requests      [downloadSourceCount][downloadModeCount][downloadOutcomeCount]uint64
	RangeRequests [downloadSourceCount][downloadModeCount]uint64
	Invalidations [downloadSourceCount + 1]uint64

	BytesCacheRead           uint64
	BytesUpstreamCached      uint64
	BytesUpstreamPassthrough uint64
	BytesPresignLogical      uint64

	Saves [saveResultCount]uint64

	GitRequests     [gitKindCount][gitOutcomeCount]uint64
	LFSBatchActions [lfsBatchActionCount]uint64
	Explorer        [explorerOutcomeCount]uint64
}

const lfsBatchInvalidationIdx = downloadSourceCount

// DownloadStats returns a point-in-time snapshot of download, Git/LFS, and explorer metrics.
func (s *Server) DownloadStats() DownloadStats {
	var st DownloadStats
	for src := range downloadSourceCount {
		for mode := range downloadModeCount {
			st.RangeRequests[src][mode] = s.dlMetrics.rangeRequests[src][mode].Load()
			for out := range downloadOutcomeCount {
				st.Requests[src][mode][out] = s.dlMetrics.requests[src][mode][out].Load()
			}
		}
	}
	for i := range st.Invalidations {
		st.Invalidations[i] = s.dlMetrics.invalidations[i].Load()
	}
	st.BytesCacheRead = s.dlMetrics.bytesCacheRead.Load()
	st.BytesUpstreamCached = s.dlMetrics.bytesUpstreamCached.Load()
	st.BytesUpstreamPassthrough = s.dlMetrics.bytesUpstreamPassthrough.Load()
	st.BytesPresignLogical = s.dlMetrics.bytesPresignLogical.Load()
	for i := range saveResultCount {
		st.Saves[i] = s.dlMetrics.saves[i].Load()
	}
	for k := range gitKindCount {
		for o := range gitOutcomeCount {
			st.GitRequests[k][o] = s.dlMetrics.gitRequests[k][o].Load()
		}
	}
	for i := range lfsBatchActionCount {
		st.LFSBatchActions[i] = s.dlMetrics.lfsBatchActions[i].Load()
	}
	for i := range explorerOutcomeCount {
		st.Explorer[i] = s.dlMetrics.explorer[i].Load()
	}
	return st
}
