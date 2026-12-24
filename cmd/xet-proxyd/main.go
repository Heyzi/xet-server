// Command xet-proxyd runs a caching pull-through proxy in front of the
// real huggingface.co Hub + CAS APIs - not merely a performance cache,
// but an offline-resilience layer: any repo metadata or xorb bytes this
// proxy has successfully served once keep being servable via `hf
// download`/`hf upload` even after huggingface.co becomes completely
// unreachable. See internal/proxycas and internal/proxyhub's package
// doc comments for the full design.
//
// Two ports, mirroring how the real Hub and CAS are actually separate
// services (the same split cmd/xetd itself makes between -addr and
// -hub-addr): -addr serves the CAS-facing proxy (internal/proxycas),
// -hub-addr serves the Hub-facing proxy (internal/proxyhub). Point
// HF_ENDPOINT at the Hub-facing port and the real `hf` CLI works
// end-to-end through this proxy with no other configuration - exactly
// like pointing it at a local xetd, except every request that can't be
// served from cache is relayed to the real huggingface.co instead of
// this being the only copy of the data.
//
// The CAS-facing proxy has no fixed upstream CAS URL of its own (see
// internal/hfclient's package doc comment on why real Xet CAS's base URL
// is discovered per-repo, not configured): it learns the real upstream
// CAS base URL as a side effect of the Hub-facing proxy relaying
// xet-token calls (internal/proxyhub.Server.UpstreamCASBaseURL). This
// means the Hub-facing proxy must actually see live traffic (at least
// once) before the CAS-facing proxy can serve anything it doesn't
// already have cached - running with -hub-addr disabled limits this
// proxy to whatever xorbs a previous run already learned a CAS URL for
// and cached (see -data's snapshot).
package main

import (
	"context"
	"flag"
	"log"
	"log/slog"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/guilt/xet-server/internal/apidocs"
	"github.com/guilt/xet-server/internal/auth"
	"github.com/guilt/xet-server/internal/hfclient"
	"github.com/guilt/xet-server/internal/landingpage"
	"github.com/guilt/xet-server/internal/logging"
	"github.com/guilt/xet-server/internal/merklehash"
	"github.com/guilt/xet-server/internal/pgstore"
	"github.com/guilt/xet-server/internal/proxycas"
	"github.com/guilt/xet-server/internal/proxyhub"
	"github.com/guilt/xet-server/internal/ratelimit"
)

func main() {
	// -addr, -hub-addr, and -data intentionally default to the exact same
	// values as cmd/xetd's own flags of the same name - this proxy is a
	// drop-in alternative to xetd for the same two ports, just backed by
	// the real huggingface.co instead of being the only copy of the data.
	addr := flag.String("addr", ":8420", "listen address for the CAS-facing proxy")
	hubAddr := flag.String("hub-addr", "", "listen address for the Hub-facing proxy (empty = disabled)")
	casURL := flag.String("cas-url", "", "externally-reachable CAS base URL to hand out from the Hub-facing proxy's xet-token responses (defaults to http://localhost<addr>)")
	dataDir := flag.String("data", "./xet-data", "directory for the local xorb cache and this proxy's own persisted xorb-size index")
	noCache := flag.Bool("no-cache", false, "relay all requests upstream without caching or offline fallback")
	cacheTTL := flag.Duration("cache-ttl", -1, "Hub metadata freshness window (-1 tries upstream first, then cached data)")
	metadataCallTimeout := flag.Duration("metadata-call-timeout", 30*time.Second, "upstream timeout before cache fallback for repo-info, resolve and xet-token (0 disables timeout)")
	upstreamHubURL := flag.String("upstream-hub-url", "", "the real Hub base URL this proxy relays to. Falls back to $HF_URL, then "+hfclient.DefaultHubURL+", if not passed - deliberately not $HF_ENDPOINT, which a downstream `hf` CLI instead sets to point AT this proxy's own -hub-addr")
	upstreamMirrors := flag.String("upstream-hub-mirrors", "", "comma-separated fallback Hub mirror base URLs (falls back to $HF_MIRRORS)")
	mirrorsAllowAuth := flag.Bool("mirrors-allow-auth", false, "forward client Authorization header to fallback mirrors (enable only for trusted private mirrors)")
	snapshotInterval := flag.Duration("snapshot-interval", time.Minute, "CAS and Hub checkpoint interval (0 saves only on graceful shutdown; ignored when Postgres is enabled)")
	postgresDSN := flag.String("postgres-dsn", "", "PostgreSQL connection string for shared multi-replica metadata mode (falls back to $DATABASE_URL)")
	authToken := flag.String("auth-token", "None", "local bearer token (None disables auth). Prefer $XET_PROXYD_AUTH_TOKEN to keep secrets out of process listings")
	rateLimitRPS := flag.Float64("rate-limit-rps", 0, "requests per second per source IP on both ports (0 disables rate limiting)")
	rateLimitBurst := flag.Float64("rate-limit-burst", 20, "burst size per source IP for -rate-limit-rps")
	verifyXorbOnHit := flag.Bool("verify-xorb-bytes-on-hit", false, "issue a storage.Has check on every xorb cache hit (adds a HEAD round trip on S3)")
	pprofAddr := flag.String("pprof-addr", "", "optional listen address for net/http/pprof (e.g. 127.0.0.1:6060; empty = disabled)")
	flag.Parse()

	flushLogs, err := logging.Setup()
	if err != nil {
		log.Fatalf("init logger: %v", err)
	}
	defer flushLogs()

	resolvedUpstreamHubURL := resolveUpstreamHubURL(*upstreamHubURL)
	resolvedAuthToken := resolveAuthToken(*authToken)

	var authenticator auth.Authenticator = auth.NoAuth{}
	if resolvedAuthToken != "" && resolvedAuthToken != "None" {
		authenticator = auth.NewStaticTokenAuth(resolvedAuthToken)
	} else {
		slog.Warn("xet-proxyd starting with no local authentication enforced (-auth-token/$XET_PROXYD_AUTH_TOKEN unset or \"None\"); any client reaching this proxy can read and write. Pass -auth-token <secret> (or set $XET_PROXYD_AUTH_TOKEN) to require a bearer token for access to this proxy itself.")
	}

	if err := os.MkdirAll(*dataDir, 0o755); err != nil {
		log.Fatalf("create data dir: %v", err)
	}

	xorbStore, snapshotStore, err := newXorbStore(*dataDir)
	if err != nil {
		log.Fatalf("init xorb store: %v", err)
	}
	casSrv := proxycas.New(xorbStore)
	casSrv.SetAuthenticator(authenticator)
	casSrv.NoCache = *noCache
	casSrv.VerifyXorbBytesOnHit = *verifyXorbOnHit
	casSrv.UpstreamObserver = proxyMetrics.recordUpstream
	proxyMetrics.casStats = casSrv.Stats

	// Snapshot filenames deliberately match cmd/xetd's own
	// ("casserver-snapshot.json"/"hubserver-snapshot.json", not
	// "proxycas-..."/"proxyhub-...") - casSrv.Embedded/hubSrv.Embedded
	// are real *casserver.Server/*hubserver.Server instances producing
	// the exact same snapshot format either binary's own Load/Snapshot
	// methods read and write, and this proxy's -data directory is meant
	// to be usable as a plain xetd's -data directory directly (the
	// "hand off to a plain xetd once huggingface.co is gone for good"
	// path this whole program exists for - see the package doc comment).
	// Naming them differently would silently defeat that: a plain xetd
	// pointed at this proxy's -data dir would find no snapshot at all
	// and start with zero cached Hub metadata.
	casSnapshotPath := filepath.Join(*dataDir, "casserver-snapshot.json")
	hubSnapshotPath := filepath.Join(*dataDir, "hubserver-snapshot.json")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	resolvedPGDSN := *postgresDSN
	if resolvedPGDSN == "" {
		resolvedPGDSN = os.Getenv("DATABASE_URL")
	}
	var (
		pgDB       *pgstore.DB
		pgHubStore *pgstore.HubStore
		pgProxy    *pgstore.ProxyStore
	)
	if resolvedPGDSN != "" {
		pgDB, err = pgstore.Open(ctx, resolvedPGDSN)
		if err != nil {
			log.Fatalf("init postgres store: %v", err)
		}
		defer pgDB.Close()
		casSrv.Embedded.SetMetaStore(pgstore.NewCASStore(pgDB, newS3ShardStore()))
		pgHubStore = pgstore.NewHubStore(pgDB)
		pgProxy = pgstore.NewProxyStore(pgDB)
		slog.Info("xet-proxyd running in postgres multi-replica mode (snapshots disabled)")
	} else {
		loadCAS := casSrv.Embedded.LoadSnapshot
		if snapshotStore != nil {
			if err := restoreSnapshots(ctx, snapshotStore, casSnapshotPath, hubSnapshotPath); err != nil {
				log.Fatalf("restore snapshots: %v", err)
			}
			loadCAS = casSrv.Embedded.LoadSnapshotStrict
		}
		if err := loadCAS(casSnapshotPath); err != nil {
			log.Fatalf("load CAS snapshot: %v", err)
		}
	}
	// A snapshot/DB index is only an index; reconcile its recorded xorb lengths
	// (and invalidate footers/entries) against the blobs actually in storage
	// before serving, so a stale length can never truncate a Range response.
	casSrv.Embedded.ReconcileXorbLengths(context.Background())

	resolvedCASURL := *casURL
	if resolvedCASURL == "" {
		resolvedCASURL = "http://localhost" + *addr
	}
	hubSrv := proxyhub.New(resolvedUpstreamHubURL, resolvedCASURL)
	if pgHubStore != nil {
		hubSrv.Embedded.SetMetaStore(pgHubStore)
		hubSrv.SetStateStore(pgProxy)
	}
	hubSrv.CASStats = casSrv.Embedded
	if !*noCache {
		if err := hubSrv.EnableDownloads(xorbStore, filepath.Join(*dataDir, "downloads")); err != nil {
			log.Fatal(err)
		}
	}
	hubSrv.SetAuthenticator(authenticator)
	hubSrv.NoCache = *noCache
	hubSrv.CacheTTL = *cacheTTL
	hubSrv.MetadataCallTimeout = *metadataCallTimeout
	hubSrv.UpstreamObserver = proxyMetrics.recordUpstream
	rawMirrors := *upstreamMirrors
	if rawMirrors == "" {
		rawMirrors = os.Getenv("HF_MIRRORS")
	}
	if mirrors := hfclient.ParseMirrors(rawMirrors); len(mirrors) > 0 {
		hubSrv.Hub.Mirrors = mirrors
		hubSrv.Hub.MirrorsAllowAuth = *mirrorsAllowAuth
		hubSrv.Hub.OnMirrorFallback = func(mirror string) {
			proxyMetrics.recordMirrorFallback(mirror)
			slog.Warn("falling back to Hub mirror", "mirror", mirror)
		}
		slog.Info("Hub fallback mirrors configured", "mirrors", mirrors, "allowAuth", *mirrorsAllowAuth)
	}
	proxyMetrics.hubStats = hubSrv.Stats
	proxyMetrics.hubDownloadStats = hubSrv.DownloadStats
	proxyMetrics.dedupDegradation = casSrv.Embedded.DedupDegradation
	proxyMetrics.catalogStats = func() catalogMetrics {
		revs := hubSrv.Embedded.ListCachedRevisions()
		seenIndexed := make(map[string]struct{}, len(revs))
		seenCached := make(map[string]struct{}, len(revs))
		var hashes []merklehash.Hash
		var out catalogMetrics
		for _, cr := range revs {
			seenIndexed[cr.RepoID] = struct{}{}
			out.IndexedFiles += cr.FileCount
			if cr.SizeKnown {
				out.IndexedBytes += cr.TotalSize
			}
			for _, f := range cr.Files {
				if !f.XetHash.IsZero() {
					hashes = append(hashes, f.XetHash)
				}
			}
		}
		present := casSrv.Embedded.CachedFileRecon(hashes)
		for _, cr := range revs {
			for _, f := range cr.Files {
				if !f.XetHash.IsZero() && present[f.XetHash] {
					seenCached[cr.RepoID] = struct{}{}
					out.CachedFiles++
				}
			}
		}
		out.IndexedModels = len(seenIndexed)
		out.CachedModels = len(seenCached)
		out.CachedXorbs, out.CachedBytes = casSrv.Embedded.XorbStorageStats()
		return out
	}

	if pgDB == nil {
		if err := hubSrv.Embedded.LoadSnapshot(hubSnapshotPath); err != nil {
			log.Fatalf("load Hub snapshot: %v", err)
		}
	}
	// The snapshot persists file refs but not this proxy's separate
	// verified-size index; rebuild it so an offline/rate-limited resolve
	// fallback can answer instead of 404ing a file whose Xet hash it knows.
	hubSrv.RehydrateFileSizes()

	if *rateLimitRPS > 0 {
		// One Limiter shared across both ports/packages: a client
		// hammering this proxy costs it (and the real huggingface.co
		// behind it) the same regardless of which port the requests land
		// on, so a single source IP should draw down one shared budget,
		// not two independent ones it could double by splitting requests
		// across ports.
		limiter := ratelimit.New(*rateLimitBurst, *rateLimitRPS)
		casSrv.SetRateLimiter(limiter)
		hubSrv.SetRateLimiter(limiter)
		slog.Info("rate limiting enabled on both ports", "requestsPerSecond", *rateLimitRPS, "burst", *rateLimitBurst)
	}

	// servers accumulates every http.Server this process starts, so
	// shutdown (below) can gracefully drain all of them, not just the
	// CAS-facing one - a prior version of this binary only ever
	// Shutdown()'d the CAS-facing server, leaving the Hub-facing one (if
	// -hub-addr was set) killed abruptly on exit with no connection
	// draining at all.
	var servers []*http.Server

	var hubHTTPServer *http.Server
	if *hubAddr != "" {
		// API docs on the Hub port too, for the same reason cmd/xetd does
		// it: the spec's default server entry is relative, so loading
		// /api-docs/ from this listener makes Swagger UI's "Try it out"
		// target the Hub API rather than the CAS port it would otherwise
		// (uselessly) aim at across an origin boundary.
		hubMux := http.NewServeMux()
		hubMux.Handle("/api-docs/", http.StripPrefix("/api-docs/", apidocs.Handler()))
		hubMux.Handle("/", hubSrv)

		hubHTTPServer = &http.Server{
			Addr:    *hubAddr,
			Handler: instrumentHandler("hub", hubMux),
			// ReadHeaderTimeout/IdleTimeout bound how long a slow or
			// hostile client can hold a connection open before sending
			// a complete request - deliberately no blanket
			// ReadTimeout/WriteTimeout, since relaying a large
			// commit/tree-listing response can legitimately take
			// longer than either. Per-upstream-call bounds are separate
			// (see internal/hfclient's defaultHTTPClient), gating how
			// long THIS server waits on the real Hub, not how long a
			// downstream client may take to send/receive.
			ReadHeaderTimeout: 30 * time.Second,
			IdleTimeout:       120 * time.Second,
		}
		servers = append(servers, hubHTTPServer)
		go func() {
			slog.Info("xet-proxyd Hub-facing proxy listening", "addr", *hubAddr, "upstreamHubURL", resolvedUpstreamHubURL, "casURL", resolvedCASURL)
			if err := hubHTTPServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				log.Fatal(err)
			}
		}()
	} else {
		slog.Warn("xet-proxyd starting with the Hub-facing proxy disabled (-hub-addr empty); only the CAS-facing proxy on -addr will run, and it can only serve xorbs it already learned an upstream CAS URL for in a previous run. Point HF_ENDPOINT at -hub-addr and pass it here to use `hf` through this proxy end-to-end")
	}

	targets := []snapshotTarget{{"proxycas", casSnapshotPath, casSrv.Embedded}, {"proxyhub", hubSnapshotPath, hubSrv.Embedded}}
	var loop *sync.WaitGroup
	if pgDB == nil {
		loop = startSnapshotLoop(ctx, *snapshotInterval, snapshotStore, targets)
	}

	if *pprofAddr != "" {
		pprofSrv := &http.Server{
			Addr:              *pprofAddr,
			Handler:           http.DefaultServeMux,
			ReadHeaderTimeout: 10 * time.Second,
			IdleTimeout:       60 * time.Second,
		}
		servers = append(servers, pprofSrv)
		go func() {
			slog.Info("xet-proxyd pprof listening", "addr", *pprofAddr)
			if err := pprofSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				slog.Warn("pprof server failed", "addr", *pprofAddr, "error", err)
			}
		}()
	}

	slog.Info("xet-proxyd CAS-facing proxy listening", "addr", *addr, "dataDir", *dataDir, "noCache", *noCache)
	casMux := http.NewServeMux()
	var readyPing readinessPinger
	if pgDB != nil {
		readyPing = pgDB
	}
	casMux.HandleFunc("GET /readyz", readyHandler(ctx, readyPing))
	casMux.HandleFunc("GET /metrics", metricsHandler())
	casMux.Handle("/api-docs/", http.StripPrefix("/api-docs/", apidocs.Handler()))
	casMux.Handle("/", withLandingPage(withUpstreamCASClient(hubSrv, casSrv), landingpage.ProxyCASHandler(*addr, *hubAddr)))
	server := &http.Server{
		Addr:              *addr,
		Handler:           instrumentHandler("cas", casMux),
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	servers = append(servers, server)
	go func() {
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()

	<-ctx.Done()
	slog.Info("shutting down: taking a final snapshot before exit")
	// shutdownTimeout must exceed the longest single operation an
	// in-flight handler could still legitimately be running when
	// shutdown begins - for this binary, that's a real outbound call to
	// the actual huggingface.co via internal/hfclient, which has no
	// overall request Timeout of its own (only per-phase bounds; see
	// defaultHTTPClient's doc comment), so a large, slow-but-progressing
	// xorb transfer could still be in flight. 60s is generous headroom
	// above hfclient's own 10s per-phase Transport timeouts while still
	// bounding shutdown itself - contrast with cmd/xetd's 10s, which is
	// sufficient there because its handlers only ever touch local
	// storage.
	const shutdownTimeout = 60 * time.Second
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	for _, srv := range servers {
		if err := srv.Shutdown(shutdownCtx); err != nil {
			slog.Warn("server did not shut down cleanly within the timeout", "addr", srv.Addr, "error", err)
		}
	}
	if pgDB == nil {
		flushSnapshotsOnShutdown(loop, snapshotStore, targets)
	}
}

// withLandingPage wraps next so an exact "GET /" request is answered by
// landing instead of being forwarded - every other method and every
// non-root path (including a bare "HEAD /", which http.ServeMux would
// otherwise silently route to a registered "GET /" handler) still goes to
// next unchanged. Identical to cmd/xetd's own withLandingPage, duplicated
// rather than shared since neither binary imports the other and this is
// a handful of lines - see hubserver's real "HEAD /{repo}/resolve/..."
// traffic (proxyhub delegates to it) for why a second http.ServeMux
// specifically must NOT be used here instead.
func withLandingPage(next http.Handler, landing http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/" {
			landing(w, r)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// withUpstreamCASClient wraps next (the CAS-facing proxy) so every
// request carries a *hfclient.CASClient built from hub's most recently
// learned real upstream CAS base URL (internal/proxyhub.Server.
// UpstreamCASBaseURL - populated as a side effect of the Hub-facing
// proxy relaying xet-token calls; see the package doc comment on why
// there is no other way to learn it). A request arriving before any
// xet-token call has ever been relayed (hub-addr disabled, or a fresh
// process that hasn't seen Hub traffic yet) gets a 503 rather than being
// passed through with no CAS client at all, since proxycas.Server has no
// way to fetch anything from upstream without one.
func withUpstreamCASClient(hub *proxyhub.Server, next http.Handler) http.Handler {
	var cached atomic.Pointer[hfclient.CASClient]
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		casURL, ok := hub.UpstreamCASBaseURL()
		if !ok {
			http.Error(w, "upstream CAS URL not yet known: no xet-token request has been relayed through the Hub-facing proxy yet", http.StatusServiceUnavailable)
			return
		}
		client := cached.Load()
		if client == nil || client.BaseURL != casURL {
			client = hfclient.NewCASClient(casURL)
			cached.Store(client)
		}
		ctx := proxycas.WithCASClient(r.Context(), client)
		// Also wire in the Hub-facing proxy as a token refresher, so the
		// CAS-facing proxy can transparently heal a 401 the real CAS
		// returns for a client's expired xet access token by minting a
		// fresh one with that same client's credential (see
		// proxycas.fetchCASWithHeal).
		ctx = proxycas.WithTokenRefresher(ctx, hub)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// resolveUpstreamHubURL resolves the real Hub base URL this proxy
// relays to: the -upstream-hub-url flag, then $HF_URL, then
// hfclient.DefaultHubURL. Deliberately not $HF_ENDPOINT - that variable
// is what a downstream `hf` CLI sets to point AT this proxy's own
// -hub-addr, the opposite direction; reusing it here would collide with
// that meaning for anyone who has both set.
func resolveUpstreamHubURL(flagValue string) string {
	if flagValue != "" {
		return flagValue
	}
	if v := os.Getenv("HF_URL"); v != "" {
		return v
	}
	return hfclient.DefaultHubURL
}

// resolveAuthToken resolves this proxy's own local-access shared bearer
// token from the -auth-token flag, falling back to
// $XET_PROXYD_AUTH_TOKEN - deliberately not $HF_TOKEN (unlike cmd/xetd's
// resolveAuthToken): $HF_TOKEN is the credential a caller presents for
// this proxy to forward upstream unchanged (pure passthrough), a
// completely independent concern from who may talk to this proxy
// itself; falling back to it here would conflate the two.
func resolveAuthToken(flagValue string) string {
	return auth.ResolveToken(flagValue, "XET_PROXYD_AUTH_TOKEN")
}

// snapshotter is implemented by both casserver.Server.Snapshot and
// hubserver.Server.Snapshot - proxycas/proxyhub have no snapshot format
// of their own (each embeds a real casserver.Server/hubserver.Server as
// its serving engine; see their package doc comments), so this binary
// snapshots casSrv.Embedded/hubSrv.Embedded directly.
type snapshotter interface {
	Snapshot(path string) error
}

// snapshotTarget pairs a Snapshot-capable server with the file path its
// snapshots are written to and a name for logging - mirrors cmd/xetd's
// own snapshotTarget.
type snapshotTarget struct {
	name string
	path string
	snapshotter
}
