package proxyhub

import (
	"crypto/sha256"
	_ "embed"
	"encoding/json"
	"fmt"
	"html/template"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/guilt/xet-server/internal/auth"
	"github.com/guilt/xet-server/internal/hfclient"
)

//go:embed explorer.html
var explorerHTML string
var explorerPage = template.Must(template.New("files").Parse(explorerHTML))
var repoName = regexp.MustCompile(`^[a-zA-Z0-9_-][a-zA-Z0-9_.-]*/[a-zA-Z0-9_-][a-zA-Z0-9_.-]*$`)

type item struct {
	Name, Link, Size string
	Folder           bool
}

func (s *Server) explorer(w http.ResponseWriter, r *http.Request) {
	if !s.gate(w, r, auth.ScopeRead) {
		return
	}
	q := r.URL.Query()
	repo, rev, dir := strings.TrimSpace(q.Get("repo")), q.Get("rev"), q.Get("dir")
	if id, ref, ok := strings.Cut(repo, "@"); ok {
		repo, rev = id, ref
	}
	if rev == "" {
		rev = "main"
	}
	if (repo != "" && !repoName.MatchString(repo)) || rev == ".." || rev == "." || strings.ContainsAny(rev, "/\\") {
		http.Error(w, "Use owner/model and a branch, tag or commit", 400)
		return
	}
	var rows []item
	link := func(repo, rev, dir string) string {
		return "/?" + url.Values{"repo": {repo}, "rev": {rev}, "dir": {dir}}.Encode()
	}
	root := s.treeRoot(r)
	if repo == "" {
		s.dlMetrics.explorer[ExplorerOutcomeRoot].Add(1)
		if root != "" {
			owners, _ := os.ReadDir(root)
			for _, owner := range owners {
				models, _ := os.ReadDir(filepath.Join(root, owner.Name()))
				for _, m := range models {
					id := owner.Name() + "/" + m.Name()
					if repoName.MatchString(id) {
						rows = append(rows, item{id, link(id, rev, ""), "", true})
					}
				}
			}
		}
	} else {
		entries, err := s.browseTree(r, repo, rev, dir != "")
		if err != nil {
			writeUpstreamError(w, err)
			return
		}
		folders := map[string]bool{}
		prefix := ""
		if dir != "" {
			prefix = dir + "/"
		}
		for _, e := range entries {
			if e.Type != "file" || !strings.HasPrefix(e.Path, prefix) || path.Clean(e.Path) != e.Path || strings.HasPrefix(e.Path, "../") {
				continue
			}
			name, _, folder := strings.Cut(strings.TrimPrefix(e.Path, prefix), "/")
			if folder {
				if !folders[name] {
					rows = append(rows, item{name, link(repo, rev, prefix+name), "", true})
					folders[name] = true
				}
			} else {
				u := url.URL{Path: "/" + repo + "/resolve/" + rev + "/" + e.Path}
				rows = append(rows, item{name, u.String(), fileSize(e.Size), false})
			}
		}
		sort.Slice(rows, func(i, j int) bool {
			if rows[i].Folder != rows[j].Folder {
				return rows[i].Folder
			}
			return rows[i].Name < rows[j].Name
		})
	}
	parent := "/"
	if dir != "" {
		base := path.Dir(dir)
		if base == "." {
			base = ""
		}
		parent = link(repo, rev, base)
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; base-uri 'none'")
	explorerPage.Execute(w, map[string]any{"Repo": repo, "Rev": rev, "Dir": dir, "Parent": parent, "Rows": rows})
}

func fileSize(n int64) string {
	v := float64(n)
	for _, unit := range []string{"B", "KiB", "MiB", "GiB", "TiB"} {
		if v < 1024 || unit == "TiB" {
			return fmt.Sprintf("%.3g %s", v, unit)
		}
		v /= 1024
	}
	return ""
}

func (s *Server) treeRoot(r *http.Request) string {
	if s.NoCache || s.downloads == nil {
		return ""
	}
	return filepath.Join(s.downloads.dir, fmt.Sprintf("trees-%x", sha256.Sum256([]byte(cacheKey(s.Hub.HubBaseURL, credentialFingerprint(r))))))
}

func (s *Server) browseTree(r *http.Request, repo, rev string, subdir bool) ([]hfclient.TreeEntry, error) {
	root := s.treeRoot(r)
	file := filepath.Join(root, repo, rev+".json")
	var entries []hfclient.TreeEntry
	cached := func() bool {
		data, err := os.ReadFile(file)
		return err == nil && json.Unmarshal(data, &entries) == nil
	}
	if root != "" && subdir {
		if info, err := os.Stat(file); err == nil && time.Since(info.ModTime()) < time.Minute && cached() {
			s.dlMetrics.explorer[ExplorerOutcomeHit].Add(1)
			return entries, nil
		}
	}
	start := time.Now()
	entries, err := s.Hub.ListTree(r.Context(), auth.CredentialFromRequest(r), "model", repo, rev)
	s.observeUpstream("hub_explorer_tree", start, err)
	if root != "" {
		if err == nil {
			if os.MkdirAll(filepath.Dir(file), 0700) == nil {
				writeIndex(file, entries)
			}
		} else if transient(err) {
			if cached() {
				s.dlMetrics.explorer[ExplorerOutcomeStale].Add(1)
				return entries, nil
			}
		} else {
			os.Remove(file)
		}
	}
	if err != nil {
		s.dlMetrics.explorer[ExplorerOutcomeError].Add(1)
	} else {
		s.dlMetrics.explorer[ExplorerOutcomeMiss].Add(1)
	}
	return entries, err
}
