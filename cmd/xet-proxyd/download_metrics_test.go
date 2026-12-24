package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/guilt/xet-server/internal/proxycas"
	"github.com/guilt/xet-server/internal/proxyhub"
)

func TestMetricsHandlerExposesDownloadGitExplorerAndXorbServeMetrics(t *testing.T) {
	origCAS := proxyMetrics.casStats
	origDL := proxyMetrics.hubDownloadStats
	defer func() {
		proxyMetrics.casStats = origCAS
		proxyMetrics.hubDownloadStats = origDL
	}()

	proxyMetrics.casStats = func() proxycas.CacheStats {
		return proxycas.CacheStats{
			XorbServesStream:     10,
			XorbServesPresign:    25,
			XorbServesPresignErr: 2,
		}
	}
	proxyMetrics.hubDownloadStats = func() proxyhub.DownloadStats {
		var ds proxyhub.DownloadStats
		ds.Requests[proxyhub.DownloadSourceResolveGet][proxyhub.DownloadModeStream][proxyhub.DownloadOutcomeMiss] = 3
		ds.Requests[proxyhub.DownloadSourceResolveGet][proxyhub.DownloadModePresign][proxyhub.DownloadOutcomeDedup] = 4
		ds.Requests[proxyhub.DownloadSourceLFSObject][proxyhub.DownloadModeStream][proxyhub.DownloadOutcomeHit] = 5
		ds.RangeRequests[proxyhub.DownloadSourceResolveGet][proxyhub.DownloadModePresign] = 2
		ds.BytesCacheRead = 1024
		ds.BytesUpstreamCached = 2048
		ds.BytesUpstreamPassthrough = 512
		ds.BytesPresignLogical = 4096
		ds.Saves[proxyhub.SaveResultOKLink] = 3
		ds.Saves[proxyhub.SaveResultOKS3Stream] = 7
		ds.Invalidations[proxyhub.DownloadSourceResolveGet] = 1
		ds.Invalidations[len(proxyhub.DownloadSourceLabels)] = 2
		ds.GitRequests[proxyhub.GitKindLFSBatchDownload][proxyhub.GitOutcomeOffline] = 1
		ds.LFSBatchActions[proxyhub.LFSBatchActionPresign] = 6
		ds.LFSBatchActions[proxyhub.LFSBatchActionProxyAction] = 2
		ds.Explorer[proxyhub.ExplorerOutcomeHit] = 9
		return ds
	}

	rec := httptest.NewRecorder()
	metricsHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()

	for _, want := range []string{
		`xet_proxy_cas_xorb_serves_total{mode="stream"} 10`,
		`xet_proxy_cas_xorb_serves_total{mode="presign"} 25`,
		`xet_proxy_cas_xorb_serves_total{mode="presign_error"} 2`,
		`xet_proxy_download_requests_total{source="resolve_get",mode="stream",outcome="miss"} 3`,
		`xet_proxy_download_requests_total{source="resolve_get",mode="presign",outcome="dedup"} 4`,
		`xet_proxy_download_requests_total{source="lfs_object",mode="stream",outcome="hit"} 5`,
		`xet_proxy_download_range_requests_total{source="resolve_get",mode="presign"} 2`,
		`xet_proxy_download_bytes_total{direction="cache_read"} 1024`,
		`xet_proxy_download_bytes_total{direction="upstream_cached"} 2048`,
		`xet_proxy_download_bytes_total{direction="upstream_passthrough"} 512`,
		`xet_proxy_download_bytes_total{direction="presign_logical"} 4096`,
		`xet_proxy_download_save_total{result="ok_link"} 3`,
		`xet_proxy_download_save_total{result="ok_s3_stream"} 7`,
		`xet_proxy_download_invalidations_total{source="resolve_get"} 1`,
		`xet_proxy_download_invalidations_total{source="lfs_batch"} 2`,
		`xet_proxy_git_requests_total{kind="lfs_batch_download",outcome="offline"} 1`,
		`xet_proxy_lfs_batch_objects_total{action="presign"} 6`,
		`xet_proxy_lfs_batch_objects_total{action="proxy_action"} 2`,
		`xet_proxy_explorer_requests_total{outcome="hit"} 9`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics output missing %q", want)
		}
	}
}
