package hubserver

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"net/http"
)

// commitLine mirrors one line of the ndjson commit payload
// huggingface_hub sends: either {"key":"header",...} or
// {"key":"lfsFile","value":{"path":...,"oid":...,"size":...}} for a
// Xet/LFS-backed file (this server never sees "file" - small inline
// content - since the test client only ever uploads via Xet).
type commitLine struct {
	Key   string `json:"key"`
	Value struct {
		Path string `json:"path"`
		OID  string `json:"oid"`
		Size int64  `json:"size"`
	} `json:"value"`
}

type commitResponse struct {
	CommitOID      string `json:"commitOid"`
	CommitURL      string `json:"commitUrl"`
	PullRequestURL string `json:"pullRequestUrl,omitempty"`
}

// handleCommit implements POST /api/{repo_type}s/{repo_id}/commit/{revision}:
// parses the ndjson commit payload and records each lfsFile entry's path
// and declared SHA-256 (oid) against the named revision. The Xet/Merkle
// file hash needed to actually serve the file on download is backfilled
// lazily on first resolve request, by asking the paired CAS server (see
// resolve.go) - the commit payload only ever carries the plain SHA-256,
// never the Xet hash. A revision that doesn't exist yet on this repo is
// created implicitly, matching how pushing to a new branch name creates
// it on a real repo.
func (s *Server) handleCommit(w http.ResponseWriter, r *http.Request, repoType, repoID, revision string) {
	var rs *repoState
	var vs *revisionState
	if s.meta == nil {
		rs = s.getOrCreateRepo(repoType, repoID)
		vs = rs.getOrCreateRevision(revision)
	}

	r.Body = http.MaxBytesReader(w, r.Body, 64<<20)
	scanner := bufio.NewScanner(r.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 10*1024*1024)

	var pending []*fileRef
	for scanner.Scan() {
		line := scanner.Bytes()
		slog.Debug("commit line", "repoID", repoID, "revision", revision, "raw", string(line))
		if len(line) == 0 {
			continue
		}
		var cl commitLine
		if err := json.Unmarshal(line, &cl); err != nil {
			httpErrorJSON(w, "invalid ndjson line: "+err.Error(), http.StatusBadRequest)
			return
		}
		if cl.Key != "lfsFile" {
			continue
		}
		pending = append(pending, &fileRef{
			Path:      cl.Value.Path,
			SHA256Hex: cl.Value.OID,
			Size:      cl.Value.Size,
		})
	}
	if err := scanner.Err(); err != nil {
		httpErrorJSON(w, "read commit body: "+err.Error(), http.StatusBadRequest)
		return
	}
	fileCount := len(pending)
	slog.Debug("commit parsed", "repoID", repoID, "revision", revision, "fileCount", fileCount)

	oid, err := randomCommitOID()
	if err != nil {
		httpErrorJSON(w, "generate commit oid: "+err.Error(), http.StatusInternalServerError)
		return
	}

	if s.meta != nil {
		paths := make([]string, len(pending))
		shas := make([]string, len(pending))
		sizes := make([]int64, len(pending))
		for i, ref := range pending {
			paths[i] = ref.Path
			shas[i] = ref.SHA256Hex
			sizes[i] = ref.Size
		}
		if err := s.meta.CommitFiles(r.Context(), repoType, repoID, revision, oid, paths, shas, sizes); err != nil {
			httpErrorJSON(w, "persist commit: "+err.Error(), http.StatusInternalServerError)
			return
		}
		writeJSON(w, commitResponse{
			CommitOID: oid,
			CommitURL: "/" + repoID + "/commit/" + oid,
		})
		return
	}
	vs.mu.Lock()
	for _, ref := range pending {
		vs.files[ref.Path] = ref
	}
	if !vs.commitSeen || vs.commitOID != oid {
		vs.generation++
	}
	vs.commitOID = oid
	vs.commitSeen = true
	vs.mu.Unlock()
	s.markDirty()

	writeJSON(w, commitResponse{
		CommitOID: oid,
		CommitURL: "/" + repoID + "/commit/" + oid,
	})
}

func randomCommitOID() (string, error) {
	b := make([]byte, 20) // matches a git SHA-1 commit OID's byte length
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

type preuploadRequest struct {
	Files []struct {
		Path string `json:"path"`
		Size int64  `json:"size"`
	} `json:"files"`
}

type preuploadFileInfo struct {
	Path         string `json:"path"`
	UploadMode   string `json:"uploadMode"`
	ShouldIgnore bool   `json:"shouldIgnore"`
	OID          string `json:"oid,omitempty"`
}

type preuploadResponse struct {
	Files []preuploadFileInfo `json:"files"`
}

// handlePreupload implements POST /api/{repo_type}s/{repo_id}/preupload/{revision}:
// tells huggingface_hub which upload path to use per file. Every non-empty
// file is routed through "lfs" (which is what triggers the Xet upload path
// once hf_xet is installed) - this server only ever expects Xet uploads,
// so there is no separate small-file/regular-blob path to model.
func (s *Server) handlePreupload(w http.ResponseWriter, r *http.Request) {
	var req preuploadRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpErrorJSON(w, "invalid request body: "+err.Error(), http.StatusBadRequest)
		return
	}

	resp := preuploadResponse{}
	for _, f := range req.Files {
		mode := "lfs"
		if f.Size == 0 {
			mode = "regular"
		}
		resp.Files = append(resp.Files, preuploadFileInfo{
			Path:       f.Path,
			UploadMode: mode,
		})
	}
	writeJSON(w, resp)
}
