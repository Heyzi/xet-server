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
	"strconv"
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

const explorerPageSize = 20

type catalogRow struct {
	Owner       string
	Name        string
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

type ownerGroup struct {
	Owner        string
	Models       int
	CachedModels int
	Files        int
	CachedFiles  int
	Size         string
	SizeTitle    string
	Open         bool
	Rows         []catalogRow
	totalSize    int64
	cachedSize   int64
}

type pageLink struct {
	Label    string
	URL      string
	Current  bool
	Ellipsis bool
}

func splitRepoID(repo string) (owner, name string) {
	owner, name, ok := strings.Cut(repo, "/")
	if !ok {
		return repo, repo
	}
	return owner, name
}

// pickPrimaryRevisions selects one representative revision per repo ID so
// summary counters (total/cached files and size) do not double-count the same
// repository when both a branch (e.g. main) and its commit SHA are indexed.
func pickPrimaryRevisions(rows []catalogRow) map[string]catalogRow {
	best := make(map[string]catalogRow, len(rows))
	better := func(cand, cur catalogRow) bool {
		if cand.CachedFiles != cur.CachedFiles {
			return cand.CachedFiles > cur.CachedFiles
		}
		if cand.Files != cur.Files {
			return cand.Files > cur.Files
		}
		if cand.totalSize != cur.totalSize {
			return cand.totalSize > cur.totalSize
		}
		candMain := cand.Rev == "main"
		curMain := cur.Rev == "main"
		if candMain != curMain {
			return candMain
		}
		return cand.Rev < cur.Rev
	}
	for _, r := range rows {
		if cur, ok := best[r.Repo]; !ok || better(r, cur) {
			best[r.Repo] = r
		}
	}
	return best
}

func buildOwnerGroups(rows []catalogRow, hasCAS bool, sortBy string) []ownerGroup {
	byOwner := make(map[string]*ownerGroup)
	order := make([]string, 0)
	for _, r := range rows {
		g, ok := byOwner[r.Owner]
		if !ok {
			g = &ownerGroup{Owner: r.Owner}
			byOwner[r.Owner] = g
			order = append(order, r.Owner)
		}
		g.Rows = append(g.Rows, r)
	}
	groups := make([]ownerGroup, 0, len(order))
	for _, owner := range order {
		g := byOwner[owner]
		if sortBy == "size" {
			sort.Slice(g.Rows, func(i, j int) bool {
				if hasCAS && g.Rows[i].cachedSize != g.Rows[j].cachedSize {
					return g.Rows[i].cachedSize > g.Rows[j].cachedSize
				}
				if g.Rows[i].totalSize != g.Rows[j].totalSize {
					return g.Rows[i].totalSize > g.Rows[j].totalSize
				}
				if g.Rows[i].Repo != g.Rows[j].Repo {
					return g.Rows[i].Repo < g.Rows[j].Repo
				}
				return g.Rows[i].Rev < g.Rows[j].Rev
			})
		} else {
			sort.Slice(g.Rows, func(i, j int) bool {
				if g.Rows[i].Repo != g.Rows[j].Repo {
					return g.Rows[i].Repo < g.Rows[j].Repo
				}
				return g.Rows[i].Rev < g.Rows[j].Rev
			})
		}
		primary := pickPrimaryRevisions(g.Rows)
		g.Models = len(primary)
		for _, r := range primary {
			g.Files += r.Files
			g.CachedFiles += r.CachedFiles
			g.totalSize += r.totalSize
			g.cachedSize += r.cachedSize
			if r.CachedFiles > 0 {
				g.CachedModels++
			}
		}
		g.Size = "—"
		if hasCAS {
			if g.cachedSize > 0 {
				g.Size = fileSize(g.cachedSize)
				if g.totalSize > g.cachedSize {
					g.SizeTitle = "Cached files in this group. Upstream index size: " + fileSize(g.totalSize) + "."
				}
			} else if g.totalSize > 0 {
				g.SizeTitle = "Not cached locally. Upstream index size: " + fileSize(g.totalSize) + "."
			}
		} else if g.totalSize > 0 {
			g.Size = fileSize(g.totalSize)
		}
		groups = append(groups, *g)
	}
	if sortBy == "size" {
		sort.Slice(groups, func(i, j int) bool {
			if hasCAS && groups[i].cachedSize != groups[j].cachedSize {
				return groups[i].cachedSize > groups[j].cachedSize
			}
			if groups[i].totalSize != groups[j].totalSize {
				return groups[i].totalSize > groups[j].totalSize
			}
			return groups[i].Owner < groups[j].Owner
		})
	} else {
		sort.Slice(groups, func(i, j int) bool {
			return groups[i].Owner < groups[j].Owner
		})
	}
	return groups
}

func buildPageLinks(page, totalPages int, urlFor func(int) string) []pageLink {
	if totalPages <= 1 {
		return nil
	}
	var pages []int
	add := func(p int) {
		if len(pages) > 0 && pages[len(pages)-1] == p {
			return
		}
		pages = append(pages, p)
	}
	add(1)
	for p := page - 1; p <= page+1; p++ {
		if p > 1 && p < totalPages {
			add(p)
		}
	}
	add(totalPages)

	var out []pageLink
	prev := 0
	for _, p := range pages {
		if prev > 0 && p-prev > 1 {
			out = append(out, pageLink{Label: "…", Ellipsis: true})
		}
		out = append(out, pageLink{
			Label:   strconv.Itoa(p),
			URL:     urlFor(p),
			Current: p == page,
		})
		prev = p
	}
	return out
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
	page := 1
	if raw := q.Get("page"); raw != "" {
		if p, err := strconv.Atoi(raw); err == nil && p > 0 {
			page = p
		}
	}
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
	var groups []ownerGroup
	var totalModels, totalFiles, cachedModels, cachedFiles int
	var totalGroups, totalPages, rangeStart, rangeEnd int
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
		if s.Embedded != nil {
			revs, err := s.Embedded.RevisionStats(r.Context())
			if err != nil {
				http.Error(w, "cannot read revision statistics", http.StatusInternalServerError)
				return
			}
			var casPresent map[merklehash.Hash]bool
			if hasCAS && !s.Embedded.HasMetaStore() {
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
					rowCachedFiles, rowCachedSize = cr.CachedFiles, cr.CachedBytes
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
				rowFiles := cr.FileCount
				if hasCAS {
					rowFiles = cr.XetFileCount
				}
				owner, name := splitRepoID(cr.RepoID)
				catalog = append(catalog, catalogRow{
					Owner:       owner,
					Name:        name,
					Repo:        cr.RepoID,
					Rev:         cr.Revision,
					Link:        link(cr.RepoID, cr.Revision, ""),
					Files:       rowFiles,
					CachedFiles: rowCachedFiles,
					Size:        sizeStr,
					SizeTitle:   sizeTitle,
					totalSize:   cr.TotalSize,
					cachedSize:  rowCachedSize,
				})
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
						o, n := splitRepoID(id)
						catalog = append(catalog, catalogRow{
							Owner: o,
							Name:  n,
							Repo:  id,
							Rev:   rev,
							Link:  link(id, rev, ""),
							Size:  "—",
						})
					}
				}
			}
		}
		// Count unique models/files/size once per repository so a branch and
		// its commit SHA revision are not double-counted in the overview.
		primary := pickPrimaryRevisions(catalog)
		totalModels = len(primary)
		for _, r := range primary {
			totalFiles += r.Files
			cachedFiles += r.CachedFiles
			if r.CachedFiles > 0 {
				cachedModels++
			}
			if r.totalSize > 0 {
				totalBytes += r.totalSize
				totalSizeKnown = true
			}
		}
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
		if sortBy != "size" {
			sortBy = "name"
		}
		allGroups := buildOwnerGroups(catalog, hasCAS, sortBy)
		totalGroups = len(allGroups)
		if totalGroups > 0 {
			totalPages = (totalGroups + explorerPageSize - 1) / explorerPageSize
			if page > totalPages {
				page = totalPages
			}
			start := (page - 1) * explorerPageSize
			end := start + explorerPageSize
			if end > totalGroups {
				end = totalGroups
			}
			groups = allGroups[start:end]
			rangeStart = start + 1
			rangeEnd = end
			openAll := filter != "" || len(groups) <= 3
			for i := range groups {
				groups[i].Open = openAll
			}
		} else {
			page = 1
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
	queryURL := func(mode string, onlyCached bool, p int) string {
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
		if p > 1 {
			vals.Set("page", strconv.Itoa(p))
		}
		if enc := vals.Encode(); enc != "" {
			return "/?" + enc
		}
		return "/"
	}
	var prevURL, nextURL string
	var pageLinks []pageLink
	if totalPages > 1 {
		if page > 1 {
			prevURL = queryURL(sortBy, cachedOnly, page-1)
		}
		if page < totalPages {
			nextURL = queryURL(sortBy, cachedOnly, page+1)
		}
		pageLinks = buildPageLinks(page, totalPages, func(p int) string {
			return queryURL(sortBy, cachedOnly, p)
		})
	}
	writeExplorerHTML(w, http.StatusOK, map[string]any{
		"Repo":           repo,
		"Rev":            rev,
		"Dir":            dir,
		"Title":          title,
		"Rows":           rows,
		"Catalog":        catalog,
		"Groups":         groups,
		"Crumbs":         crumbs,
		"Filter":         filter,
		"Sort":           sortBy,
		"CachedOnly":     cachedOnly,
		"HasCAS":         hasCAS,
		"HasModels":      totalModels > 0,
		"SortNameURL":    queryURL("name", cachedOnly, 1),
		"SortSizeURL":    queryURL("size", cachedOnly, 1),
		"AllURL":         queryURL(sortBy, false, 1),
		"CachedOnlyURL":  queryURL(sortBy, true, 1),
		"ClearFilterURL": queryURL(sortBy, cachedOnly, 1),
		"TotalModels":    totalModels,
		"TotalFiles":     totalFiles,
		"TotalSize":      totalSizeStr,
		"CachedModels":   cachedModels,
		"CachedFiles":    cachedFiles,
		"CASSize":        casSizeStr,
		"CASXorbCount":   casXorbCount,
		"Page":           page,
		"TotalPages":     totalPages,
		"TotalGroups":    totalGroups,
		"RangeStart":     rangeStart,
		"RangeEnd":       rangeEnd,
		"PrevURL":        prevURL,
		"NextURL":        nextURL,
		"PageLinks":      pageLinks,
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
