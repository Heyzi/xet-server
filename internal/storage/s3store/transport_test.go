package s3store

import (
	"net/http"
	"testing"
)

func TestDefaultHTTPClient_UsesHTTP11Pool(t *testing.T) {
	tr, ok := defaultHTTPClient.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("defaultHTTPClient.Transport = %T, want *http.Transport", defaultHTTPClient.Transport)
	}
	if tr.ForceAttemptHTTP2 {
		t.Error("defaultHTTPClient.Transport.ForceAttemptHTTP2 = true, want false so concurrent OBS transfers spread across TCP connections")
	}
	if tr.TLSNextProto == nil {
		t.Error("defaultHTTPClient.Transport.TLSNextProto = nil, want non-nil empty map to disable HTTP/2")
	}
	if tr.MaxConnsPerHost < 64 {
		t.Errorf("defaultHTTPClient.Transport.MaxConnsPerHost = %d, want >= 64", tr.MaxConnsPerHost)
	}
}
