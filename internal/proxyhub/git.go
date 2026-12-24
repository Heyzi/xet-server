package proxyhub

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/guilt/xet-server/internal/auth"
	"github.com/guilt/xet-server/internal/storage"
)

type lfsAction struct {
	expires         time.Time
	oid, path, href string
	size            int64
	headers         http.Header
}

type batchObject struct {
	OID           string                     `json:"oid"`
	Size          int64                      `json:"size"`
	Actions       map[string]json.RawMessage `json:"actions,omitempty"`
	Error         json.RawMessage            `json:"error,omitempty"`
	Authenticated bool                       `json:"authenticated,omitempty"`
}

func (s *Server) gitRequest(w http.ResponseWriter, r *http.Request) bool {
	p := r.URL.Path
	if strings.Contains(p, "/resolve/") {
		return false
	}
	discovery := strings.HasSuffix(p, "/info/refs") && r.Method == "GET" && r.URL.Query().Get("service") == "git-upload-pack"
	fetch := strings.HasSuffix(p, "/git-upload-pack") && r.Method == "POST"
	lfs := strings.Contains(p, ".git/info/lfs/") || strings.Contains(p, ".git/objects/") || strings.Contains(p, "/info/lfs/")
	if !discovery && !fetch && !lfs {
		return false
	}
	var body io.Reader = r.Body
	scope := auth.ScopeRead
	isLFSBatch := lfs && r.Method == "POST" && strings.HasSuffix(p, "/objects/batch")
	if lfs && !isLFSBatch && r.Method != "GET" && r.Method != "HEAD" {
		scope = auth.ScopeWrite
	}
	if !s.gate(w, r, scope) {
		return true
	}
	var batch map[string]json.RawMessage
	var operation string
	if isLFSBatch {
		data, err := readHubWriteBody(w, r)
		if err != nil {
			return true
		}
		if json.Unmarshal(data, &batch) != nil || json.Unmarshal(batch["operation"], &operation) != nil {
			http.Error(w, "invalid LFS batch", 400)
			return true
		}
		if operation != "download" {
			if !s.requireScope(w, r, auth.ScopeWrite) {
				return true
			}
		} else if s.downloads != nil && !s.NoCache {
			// Request the standard LFS bridge even when git-xet is installed.
			batch["transfers"] = json.RawMessage(`["basic"]`)
			data, _ = json.Marshal(batch)
			r.ContentLength = int64(len(data))
		}
		body = bytes.NewReader(data)
	}
	gitKind := GitKindLFSOther
	if discovery {
		gitKind = GitKindDiscovery
	} else if fetch {
		gitKind = GitKindFetch
	} else if lfs && r.Method == "POST" && strings.HasSuffix(p, "/objects/batch") {
		if operation == "download" {
			gitKind = GitKindLFSBatchDownload
		} else {
			gitKind = GitKindLFSBatchUpload
		}
	} else if lfs && r.Method == http.MethodGet && strings.Contains(p, "/objects/") {
		gitKind = GitKindLFSDirect
	}
	if lfs && r.Method == http.MethodGet && strings.Contains(p, "/objects/") && s.downloads != nil && !s.NoCache {
		s.dlMetrics.gitRequests[gitKind][GitOutcomeOK].Add(1)
		s.downloadWithSource(w, r, nil, DownloadSourceLFSDirect)
		return true
	}
	req, err := http.NewRequestWithContext(r.Context(), r.Method, s.Hub.HubBaseURL+r.URL.RequestURI(), body)
	if err != nil {
		s.dlMetrics.gitRequests[gitKind][GitOutcomeError].Add(1)
		w.WriteHeader(400)
		return true
	}
	req.ContentLength = r.ContentLength
	for _, k := range []string{"Authorization", "Git-Protocol", "Content-Type", "Accept", "Range", "Content-Encoding", "User-Agent"} {
		if v := r.Header.Get(k); v != "" {
			req.Header.Set(k, v)
		}
	}
	start := time.Now()
	resp, err := s.send(req)
	s.observeUpstream("hub_git", start, err)
	if resp != nil {
		defer resp.Body.Close()
	}
	if operation != "download" || s.NoCache || s.downloads == nil {
		if err != nil {
			s.dlMetrics.gitRequests[gitKind][GitOutcomeError].Add(1)
			http.Error(w, "Git upstream unavailable", 502)
		} else {
			s.dlMetrics.gitRequests[gitKind][GitOutcomeOK].Add(1)
			relayHubResponse(w, resp)
		}
		return true
	}
	offline := err != nil || resp.StatusCode >= 500
	var objects []batchObject
	if offline || resp.StatusCode != 200 {
		if json.Unmarshal(batch["objects"], &objects) != nil {
			http.Error(w, "invalid LFS objects", 400)
			return true
		}
	}
	if !offline && resp.StatusCode != 200 {
		if resp.StatusCode == 401 || resp.StatusCode == 403 || resp.StatusCode == 404 {
			for _, o := range objects {
				s.invalidateLFS(r, o.OID)
			}
		}
		s.dlMetrics.gitRequests[gitKind][GitOutcomeError].Add(1)
		relayHubResponse(w, resp)
		return true
	}
	var result struct {
		Transfer string        `json:"transfer,omitempty"`
		Objects  []batchObject `json:"objects"`
		HashAlgo string        `json:"hash_algo,omitempty"`
	}
	if offline {
		s.dlMetrics.gitRequests[gitKind][GitOutcomeOffline].Add(1)
		result.Transfer = "basic"
		for _, o := range objects {
			result.Objects = append(result.Objects, batchObject{OID: o.OID, Size: o.Size})
		}
	} else if json.NewDecoder(io.LimitReader(resp.Body, maxHubWriteBodyBytes)).Decode(&result) != nil {
		s.dlMetrics.gitRequests[gitKind][GitOutcomeError].Add(1)
		http.Error(w, "invalid upstream batch", 502)
		return true
	} else {
		s.dlMetrics.gitRequests[gitKind][GitOutcomeOK].Add(1)
	}
	if result.Transfer != "" && result.Transfer != "basic" {
		http.Error(w, "unsupported LFS transfer", 502)
		return true
	}
	for i := range result.Objects {
		s.localAction(r, &result.Objects[i], offline)
	}
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("Content-Type", "application/vnd.git-lfs+json")
	json.NewEncoder(w).Encode(result)
	return true
}

func (s *Server) localAction(r *http.Request, o *batchObject, offline bool) {
	if !validDigest(o.OID) || o.Size < 0 {
		o.Actions = nil
		o.Error = json.RawMessage(`{"code":422,"message":"invalid object"}`)
		s.dlMetrics.lfsBatchActions[LFSBatchActionError].Add(1)
		return
	}
	if o.Error != nil {
		o.Actions = nil
		s.invalidateLFS(r, o.OID)
		s.dlMetrics.lfsBatchActions[LFSBatchActionError].Add(1)
		return
	}
	a := lfsAction{oid: o.OID, size: o.Size, path: s.indexPath(r, r.URL.Path+"/"+o.OID), headers: http.Header{}}
	l, e := s.downloads.begin(a.path)
	defer l.end()
	if offline {
		if e.Digest != o.OID || e.Size != o.Size {
			o.Error = json.RawMessage(`{"code":503,"message":"not cached"}`)
			s.dlMetrics.lfsBatchActions[LFSBatchActionOfflineMiss].Add(1)
			return
		}
	} else {
		var action struct {
			Href   string
			Header map[string]string
		}
		if json.Unmarshal(o.Actions["download"], &action) != nil {
			o.Actions = nil
			o.Error = json.RawMessage(`{"code":502,"message":"missing download action"}`)
			s.dlMetrics.lfsBatchActions[LFSBatchActionError].Add(1)
			return
		}
		u, err := url.Parse(action.Href)
		if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
			o.Actions = nil
			o.Error = json.RawMessage(`{"code":502,"message":"invalid download URL"}`)
			s.dlMetrics.lfsBatchActions[LFSBatchActionError].Add(1)
			return
		}
		a.href = u.String()
		for k, v := range action.Header {
			a.headers.Set(k, v)
		}
		if s.hubOrigin != nil && u.Host == s.hubOrigin.Host && u.Scheme == s.hubOrigin.Scheme && a.headers.Get("Authorization") == "" && !o.Authenticated {
			a.headers.Set("Authorization", r.Header.Get("Authorization"))
		}
	}
	if signer, ok := s.downloads.store.(storage.URLPresigner); ok && e.Digest == a.oid && l.valid() {
		href, err := signer.PresignGet(r.Context(), e.objectKey(), 3600)
		if err != nil {
			o.Actions = nil
			o.Error = json.RawMessage(`{"code":502,"message":"cannot sign download"}`)
			s.dlMetrics.lfsBatchActions[LFSBatchActionError].Add(1)
			return
		}
		data, _ := json.Marshal(map[string]any{"href": href, "expires_in": 3600})
		o.Actions = map[string]json.RawMessage{"download": data}
		o.Authenticated = true
		s.dlMetrics.lfsBatchActions[LFSBatchActionPresign].Add(1)
		return
	}
	// The action header grants access to one object only. Keep upstream URLs out of logs and snapshots.
	token := rand.Text()
	if !s.downloads.actions.add(token, a, l) {
		o.Actions = nil
		o.Error = json.RawMessage(`{"code":403,"message":"access revoked"}`)
		s.dlMetrics.lfsBatchActions[LFSBatchActionError].Add(1)
		return
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	data, _ := json.Marshal(map[string]any{"href": scheme + "://" + r.Host + "/_lfs/" + o.OID, "header": map[string]string{"X-Lfs-Action": token}, "expires_in": 900})
	o.Actions = map[string]json.RawMessage{"download": data}
	o.Authenticated = true
	s.dlMetrics.lfsBatchActions[LFSBatchActionProxyAction].Add(1)
}

func (s *Server) lfsObject(w http.ResponseWriter, r *http.Request) {
	if s.downloads != nil && !s.NoCache {
		if a, ok := s.downloads.actions.get(r.Header.Get("X-Lfs-Action")); ok {
			if a.oid == r.PathValue("oid") {
				if !s.allowRequest(w, r) {
					return
				}
				s.downloadWithSource(w, r, &a, DownloadSourceLFSObject)
				return
			}
		}
	}
	http.NotFound(w, r)
}

func (s *Server) invalidateLFS(r *http.Request, oid string) {
	path := s.indexPath(r, r.URL.Path+"/"+oid)
	if s.downloads.revokeLFS(path) {
		s.dlMetrics.invalidations[lfsBatchInvalidationIdx].Add(1)
	}
}

const maxActions = 4096

type actionCache struct {
	sync.Mutex
	items map[string]lfsAction
	queue []string
	timer *time.Timer
}

func (c *actionCache) add(token string, a lfsAction, l lease) bool {
	c.Lock()
	defer c.Unlock()
	if !l.valid() {
		return false
	}
	if c.items == nil {
		c.items = make(map[string]lfsAction)
	}
	if len(c.queue) == maxActions {
		delete(c.items, c.queue[0])
		c.queue[0] = ""
		c.queue = c.queue[1:]
		if cap(c.queue) > maxActions*2 && len(c.queue) <= maxActions {
			compact := make([]string, len(c.queue))
			copy(compact, c.queue)
			c.queue = compact
		}
	}
	a.expires = time.Now().Add(15 * time.Minute)
	c.items[token] = a
	c.queue = append(c.queue, token)
	if c.timer == nil {
		c.timer = time.AfterFunc(15*time.Minute, c.cleanup)
	}
	return true
}

func (c *actionCache) cleanup() {
	c.Lock()
	defer c.Unlock()
	for len(c.queue) > 0 {
		token := c.queue[0]
		a, ok := c.items[token]
		if ok {
			if left := time.Until(a.expires); left > 0 {
				c.timer.Reset(left)
				return
			}
			delete(c.items, token)
		}
		c.queue[0] = ""
		c.queue = c.queue[1:]
	}
	c.queue = nil
	c.timer = nil
}

func (c *actionCache) get(token string) (lfsAction, bool) {
	c.Lock()
	defer c.Unlock()
	a, ok := c.items[token]
	return a, ok && time.Now().Before(a.expires)
}

func (d *downloadCache) revokeLFS(path string) bool {
	c := &d.actions
	c.Lock()
	for token, a := range c.items {
		if a.path == path {
			delete(c.items, token)
		}
	}
	c.Unlock()
	return d.invalidate(path)
}
