package proxyhub

import (
	"bytes"
	"crypto/sha256"
	_ "embed"
	"encoding/json"
	"errors"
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
	"github.com/guilt/xet-server/internal/merklehash"
)

//go:embed explorer.html
var explorerHTML string
var explorerPage = template.Must(template.New("files").Parse(explorerHTML))
var repoName = regexp.MustCompile(`^[a-zA-Z0-9_-][a-zA-Z0-9_.-]*/[a-zA-Z0-9_-][a-zA-Z0-9_.-]*$`)

type item struct {
	Name, Link, Size string
	Folder           bool
}

type breadcrumb struct {
	Label, Link string
	Current     bool
}

type catalogRow struct {
	Repo        string
	Rev         string
	Link        string
	Files       int
	CachedFiles int
	Size        string
	SizeTitle   string
	totalSize   int64
	cachedSize  int64
}

func (s *Server) explorer(w http.ResponseWriter, r *http.Request) {
	if !s.gate(w, r, auth.ScopeRead) {
		return
	}
	q := r.URL.Query()
	repoQuery := strings.TrimSpace(q.Get("repo"))
	repo, rev, dir := repoQuery, q.Get("rev"), q.Get("dir")
	filter := strings.TrimSpace(q.Get("q"))
	sortBy := q.Get("sort")
	cachedOnly := q.Get("cached") == "1"
	if id, ref, ok := strings.Cut(repo, "@"); ok {
		repo, rev = id, ref
	}
	if rev == "" {
		rev = "main"
	}
	if repo != "" && !repoName.MatchString(repo) {
		writeExplorerError(w, http.StatusBadRequest, repoQuery,
			"That model name isn’t valid",
			"Use owner/model, or owner/model@revision.",
			"For example, org/my-model or org/my-model@v2. A revision cannot contain slashes.")
		return
	}
	if rev == ".." || rev == "." || strings.ContainsAny(rev, "/\\") {
		writeExplorerError(w, http.StatusBadRequest, repoQuery,
			"That revision isn’t valid",
			"Revisions can’t contain slashes, or be “.” or “..”.",
			"Use a branch, tag, or commit after @, for example org/my-model@v2.")
		return
	}
	var rows []item
	var catalog []catalogRow
	var totalModels, totalFiles, cachedModels, cachedFiles int
	var totalBytes, casRawBytes int64
	var casXorbCount int
	var totalSizeKnown bool
	hasCAS := s.CASStats != nil
	link := func(repo, rev, dir string) string {
		vals := url.Values{"repo": {repo}, "rev": {rev}}
		if dir != "" {
			vals.Set("dir", dir)
		}
		return "/?" + vals.Encode()
	}
	root := s.treeRoot(r)
	if repo == "" {
		s.dlMetrics.explorer[ExplorerOutcomeRoot].Add(1)
		seen := map[string]bool{}
		cachedRepos := map[string]bool{}
		if s.Embedded != nil {
			revs := s.Embedded.ListCachedRevisions()
			var casPresent map[merklehash.Hash]bool
			if hasCAS {
				allHashes := make([]merklehash.Hash, 0, len(revs)*4)
				for _, cr := range revs {
					for _, f := range cr.Files {
						if !f.XetHash.IsZero() {
							allHashes = append(allHashes, f.XetHash)
						}
					}
				}
				casPresent = s.CASStats.CachedFileRecon(allHashes)
			}
			for _, cr := range revs {
				key := cr.RepoID + "@" + cr.Revision
				seen[key] = true
				sizeStr := "—"
				sizeTitle := ""
				var rowCachedFiles int
				var rowCachedSize int64
				if hasCAS {
					seenHash := map[string]struct{}{}
					for _, f := range cr.Files {
						if !f.XetHash.IsZero() && casPresent[f.XetHash] {
							rowCachedFiles++
							h := f.XetHash.Hex()
							if _, dup := seenHash[h]; !dup {
								seenHash[h] = struct{}{}
								if f.Size > 0 {
									rowCachedSize += f.Size
								}
							}
						}
					}
					if rowCachedFiles > 0 {
						cachedRepos[cr.RepoID] = true
						cachedFiles += rowCachedFiles
						sizeStr = fileSize(rowCachedSize)
						if cr.SizeKnown && cr.TotalSize > rowCachedSize {
							sizeTitle = "Cached files in this revision. Upstream index size: " + fileSize(cr.TotalSize) + "."
						}
					} else if cr.SizeKnown {
						sizeTitle = "Not cached locally. Upstream index size: " + fileSize(cr.TotalSize) + "."
					}
				} else if cr.SizeKnown {
					sizeStr = fileSize(cr.TotalSize)
				}
				catalog = append(catalog, catalogRow{
					Repo:        cr.RepoID,
					Rev:         cr.Revision,
					Link:        link(cr.RepoID, cr.Revision, ""),
					Files:       cr.FileCount,
					CachedFiles: rowCachedFiles,
					Size:        sizeStr,
					SizeTitle:   sizeTitle,
					totalSize:   cr.TotalSize,
					cachedSize:  rowCachedSize,
				})
				if cr.SizeKnown {
					totalBytes += cr.TotalSize
					totalSizeKnown = true
				}
				totalFiles += cr.FileCount
			}
		}
		if hasCAS {
			casXorbCount, casRawBytes = s.CASStats.XorbStorageStats()
		}
		if root != "" {
			owners, _ := os.ReadDir(root)
			for _, owner := range owners {
				models, _ := os.ReadDir(filepath.Join(root, owner.Name()))
				for _, m := range models {
					id := owner.Name() + "/" + m.Name()
					key := id + "@" + rev
					if repoName.MatchString(id) && !seen[key] {
						seen[key] = true
						catalog = append(catalog, catalogRow{
							Repo: id,
							Rev:  rev,
							Link: link(id, rev, ""),
							Size: "—",
						})
					}
				}
			}
		}
		// Count unique models across all entries (before filter).
		uniqueRepos := map[string]bool{}
		for _, c := range catalog {
			uniqueRepos[c.Repo] = true
		}
		totalModels = len(uniqueRepos)
		cachedModels = len(cachedRepos)
		if hasCAS && cachedOnly {
			filtered := catalog[:0]
			for _, c := range catalog {
				if c.CachedFiles > 0 {
					filtered = append(filtered, c)
				}
			}
			catalog = filtered
		}
		if filter != "" {
			needle := strings.ToLower(filter)
			filtered := catalog[:0]
			for _, c := range catalog {
				if strings.Contains(strings.ToLower(c.Repo), needle) {
					filtered = append(filtered, c)
				}
			}
			catalog = filtered
		}
		if sortBy == "size" {
			sort.Slice(catalog, func(i, j int) bool {
				if hasCAS {
					if catalog[i].cachedSize != catalog[j].cachedSize {
						return catalog[i].cachedSize > catalog[j].cachedSize
					}
				}
				if catalog[i].totalSize != catalog[j].totalSize {
					return catalog[i].totalSize > catalog[j].totalSize
				}
				if catalog[i].Repo != catalog[j].Repo {
					return catalog[i].Repo < catalog[j].Repo
				}
				return catalog[i].Rev < catalog[j].Rev
			})
		} else {
			sortBy = "name"
			sort.Slice(catalog, func(i, j int) bool {
				if catalog[i].Repo != catalog[j].Repo {
					return catalog[i].Repo < catalog[j].Repo
				}
				return catalog[i].Rev < catalog[j].Rev
			})
		}
	} else {
		entries, err := s.browseTree(r, repo, rev, dir != "")
		if err != nil {
			status, heading, message, hint := explorerUpstreamError(err)
			var statusErr *hfclient.StatusError
			if errors.As(err, &statusErr) && statusErr.ErrorCode != "" {
				w.Header().Set("X-Error-Code", statusErr.ErrorCode)
			}
			writeExplorerError(w, status, repoQuery, heading, message, hint)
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
	title := "Models"
	var crumbs []breadcrumb
	if repo != "" {
		title = repo
		crumbs = append(crumbs, breadcrumb{Label: "Models", Link: "/"}, breadcrumb{Label: repo, Link: link(repo, rev, "")})
		var segments []string
		for _, segment := range strings.Split(dir, "/") {
			if segment != "" {
				segments = append(segments, segment)
			}
		}
		prefix := ""
		for i, segment := range segments {
			prefix = path.Join(prefix, segment)
			crumbs = append(crumbs, breadcrumb{Label: segment, Link: link(repo, rev, prefix), Current: i == len(segments)-1})
		}
		if len(segments) == 0 {
			crumbs[len(crumbs)-1].Current = true
		} else {
			title = segments[len(segments)-1]
		}
	}
	totalSizeStr := "—"
	if totalSizeKnown {
		totalSizeStr = fileSize(totalBytes)
	}
	casSizeStr := "0 B"
	if casRawBytes > 0 {
		casSizeStr = fileSize(casRawBytes)
	}
	queryURL := func(mode string, onlyCached bool) string {
		vals := url.Values{}
		if filter != "" {
			vals.Set("q", filter)
		}
		if mode != "" && mode != "name" {
			vals.Set("sort", mode)
		}
		if onlyCached {
			vals.Set("cached", "1")
		}
		if enc := vals.Encode(); enc != "" {
			return "/?" + enc
		}
		return "/"
	}
	writeExplorerHTML(w, http.StatusOK, map[string]any{
		"Repo":           repo,
		"Rev":            rev,
		"Dir":            dir,
		"Title":          title,
		"Rows":           rows,
		"Catalog":        catalog,
		"Crumbs":         crumbs,
		"Filter":         filter,
		"Sort":           sortBy,
		"CachedOnly":     cachedOnly,
		"HasCAS":         hasCAS,
		"HasModels":      totalModels > 0,
		"SortNameURL":    queryURL("name", cachedOnly),
		"SortSizeURL":    queryURL("size", cachedOnly),
		"AllURL":         queryURL(sortBy, false),
		"CachedOnlyURL":  queryURL(sortBy, true),
		"ClearFilterURL": queryURL(sortBy, cachedOnly),
		"TotalModels":    totalModels,
		"TotalFiles":     totalFiles,
		"TotalSize":      totalSizeStr,
		"CachedModels":   cachedModels,
		"CachedFiles":    cachedFiles,
		"CASSize":        casSizeStr,
		"CASXorbCount":   casXorbCount,
	})
}

func writeExplorerError(w http.ResponseWriter, status int, query, heading, message, hint string) {
	writeExplorerHTML(w, status, map[string]any{
		"Error":        true,
		"Query":        query,
		"ErrorHeading": heading,
		"ErrorMessage": message,
		"ErrorHint":    hint,
	})
}

func writeExplorerHTML(w http.ResponseWriter, status int, data map[string]any) {
	var body bytes.Buffer
	if err := explorerPage.Execute(&body, data); err != nil {
		http.Error(w, "render explorer: "+err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; base-uri 'none'")
	w.WriteHeader(status)
	_, _ = w.Write(body.Bytes())
}

func explorerUpstreamError(err error) (status int, heading, message, hint string) {
	var statusErr *hfclient.StatusError
	if !errors.As(err, &statusErr) || statusErr.Status < 400 || statusErr.Status > 599 {
		return http.StatusBadGateway,
			"Couldn’t open this model",
			"The upstream Hub couldn’t be reached.",
			"Check your connection, then try again."
	}
	status = statusErr.Status
	switch status {
	case http.StatusNotFound:
		return status, "Model not found",
			"No model or revision matches this name.",
			"Check the spelling of the model and revision, then try again."
	case http.StatusUnauthorized, http.StatusForbidden:
		return status, "Access denied",
			"You don’t have access to this model.",
			"Check your credentials, or try a different model."
	case http.StatusTooManyRequests:
		return status, "Too many requests",
			"The upstream Hub is rate limiting this request.",
			"Wait a moment, then try again."
	default:
		if status >= 500 {
			return status, "Couldn’t open this model",
				"The upstream Hub is temporarily unavailable.",
				"Try again in a moment."
		}
		return status, "Couldn’t open this model",
			"The upstream Hub rejected this request.",
			"Check the model name and revision, then try again."
	}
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
