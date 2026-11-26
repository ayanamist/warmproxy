// Package proxy forwards requests to the upstream and arms the warmer from completed replies.
package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ayanamist/warmproxy/internal/anthropic"
	"github.com/ayanamist/warmproxy/internal/config"
	"github.com/ayanamist/warmproxy/internal/warmer"
)

const maxJSONReply = 8 << 20
const messagesPath = "/v1/messages"

type tapCtx struct {
	info    anthropic.Info
	key     string
	body    []byte
	header  http.Header
	path    string
	query   string
	started time.Time
	// unwarmed marks a model that is not warmed: its reply ends the conversation's run.
	unwarmed bool
}

type ctxKey struct{}
type requestIDKey struct{}

type Server struct {
	cfg       *config.Config
	mgr       *warmer.Manager
	rp        *httputil.ReverseProxy
	log       *slog.Logger
	requestID atomic.Uint64
}

// New builds the proxy; transport carries every request to the upstream.
func New(cfg *config.Config, mgr *warmer.Manager, transport http.RoundTripper, log *slog.Logger) *Server {
	s := &Server{cfg: cfg, mgr: mgr, log: log}
	s.rp = &httputil.ReverseProxy{
		Transport: transport,
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(cfg.Upstream)
			// Without it the transport asks for gzip itself and hands over the plain body,
			// which the usage parser needs; a br or zstd reply could not be read.
			if _, ok := pr.In.Context().Value(ctxKey{}).(*tapCtx); ok {
				pr.Out.Header.Del("Accept-Encoding")
			}
		},
		FlushInterval:  -1,
		ModifyResponse: s.modify,
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			if !errors.Is(err, context.Canceled) {
				path := "other"
				if isCompletion(r.Method, r.URL.Path) {
					path = r.URL.Path
				}
				log.Warn("upstream request failed", "path", path, "status", http.StatusBadGateway)
			}
			w.WriteHeader(http.StatusBadGateway)
		},
	}
	return s
}

func isCompletion(method, path string) bool {
	return method == http.MethodPost && (path == messagesPath || path == anthropic.ChatPath)
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.URL.Path == "/_warm/status":
		s.status(w, r)
	case isCompletion(r.Method, r.URL.Path):
		id := s.requestID.Add(1)
		r = r.WithContext(context.WithValue(r.Context(), requestIDKey{}, id))
		if s.cfg.Mode == "off" {
			s.rp.ServeHTTP(w, r)
			return
		}
		s.messages(w, r, id)
	default:
		s.rp.ServeHTTP(w, r)
	}
}

func (s *Server) messages(w http.ResponseWriter, r *http.Request, id uint64) {
	started := time.Now()
	var body []byte
	var err error
	inspect := anthropic.Inspect
	if r.URL.Path == anthropic.ChatPath {
		inspect = anthropic.InspectChat
		// Large Chat requests were previously passed through. Read at most the
		// inspection limit, then put the prefix back if there is more to forward.
		body, err = io.ReadAll(io.LimitReader(r.Body, s.cfg.MaxBodyBytes))
		if err == nil && int64(len(body)) == s.cfg.MaxBodyBytes {
			r.Body = struct {
				io.Reader
				io.Closer
			}{io.MultiReader(bytes.NewReader(body), r.Body), r.Body}
			s.log.Info("not warming", "request_id", id, "path", anthropic.ChatPath, "reason", "chat request reached inspection limit")
			s.rp.ServeHTTP(w, r)
			return
		}
	} else {
		body, err = io.ReadAll(http.MaxBytesReader(w, r.Body, s.cfg.MaxBodyBytes))
	}
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
		} else {
			http.Error(w, "cannot read request body", http.StatusBadRequest)
		}
		return
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	r.ContentLength = int64(len(body))
	info, err := inspect(body)
	if err != nil {
		s.log.Info("not warming", "request_id", id, "path", r.URL.Path, "reason", "request could not be inspected")
		s.rp.ServeHTTP(w, r)
		return
	}
	t := &tapCtx{
		info: info, body: body, header: r.Header.Clone(),
		path: r.URL.Path, query: r.URL.RawQuery, started: started,
		key:      warmer.Key(r.URL.Path, r.Header, s.cfg.SessionHeaders, info),
		unwarmed: !s.cfg.Match.MatchString(info.Model),
	}
	s.rp.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), ctxKey{}, t)))
}

func (s *Server) modify(resp *http.Response) error {
	// SetURL may have added the configured upstream's base path.
	path := strings.TrimPrefix(resp.Request.URL.Path, strings.TrimSuffix(s.cfg.Upstream.Path, "/"))
	id, _ := resp.Request.Context().Value(requestIDKey{}).(uint64)
	if isCompletion(resp.Request.Method, path) {
		s.log.Info("upstream response", "request_id", id, "path", path, "status", resp.StatusCode)
	}
	t, ok := resp.Request.Context().Value(ctxKey{}).(*tapCtx)
	if !ok {
		return nil
	}
	log := s.log.With("request_id", id, "path", t.path)
	if resp.StatusCode != http.StatusOK {
		log.Info("not warming", "reason", "upstream status was not 200", "status", resp.StatusCode)
		return nil
	}
	ct := resp.Header.Get("Content-Type")
	stream := strings.HasPrefix(ct, "text/event-stream")
	if !stream && !strings.HasPrefix(ct, "application/json") {
		contentType := "unsupported"
		if ct == "" {
			contentType = "missing"
		}
		log.Info("not warming", "reason", "response content type could not be inspected", "content_type", contentType)
		return nil
	}
	reply := &tap{rc: resp.Body, stream: stream, path: t.path, sse: anthropic.NewSSEParser(t.path)}
	reply.finish = func(res anthropic.Result, reason string) {
		format := "json"
		if stream {
			format = "sse"
		}
		if reason != "" {
			log.Info("not warming", "reason", reason, "format", format)
			return
		}
		log = log.With("format", format, "cache_read", res.Usage.CacheRead, "cache_write", res.Usage.CacheWrite)
		if stream {
			log = log.With("saw_stop_marker", reply.sse.SawStop(), "saw_stop_reason", res.StopReason != "")
		}
		if !res.Complete {
			log.Info("not warming", "reason", "reply did not complete normally")
			return
		}
		if t.unwarmed {
			log.Info("not warming", "reason", "model did not match")
			s.mgr.Disarm(t.key)
			return
		}
		s.mgr.Arm(warmer.ArmInput{
			RequestID: id, Key: t.key, Info: t.info, Path: t.path, Query: t.query, Started: t.started,
			Header: t.header, Body: t.body, Result: res,
		})
	}
	resp.Body = reply
	return nil
}

func (s *Server) status(w http.ResponseWriter, r *http.Request) {
	host, _, _ := net.SplitHostPort(r.RemoteAddr)
	if ip := net.ParseIP(host); ip == nil || !ip.IsLoopback() {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"mode": s.cfg.Mode, "runs": s.mgr.Status()})
}

// tap passes a reply body through unchanged while following its usage, and reports the
// result once, including when the body is closed before EOF.
type tap struct {
	rc     io.ReadCloser
	stream bool
	path   string
	finish func(anthropic.Result, string)

	sse  anthropic.SSEParser
	json bytes.Buffer
	over bool
	once sync.Once
}

func (t *tap) Read(p []byte) (int, error) {
	n, err := t.rc.Read(p)
	if n > 0 {
		switch {
		case t.stream:
			t.sse.Feed(p[:n])
		case !t.over:
			if t.json.Len()+n > maxJSONReply {
				t.over = true
				t.json.Reset()
			} else {
				t.json.Write(p[:n])
			}
		}
	}
	switch {
	case errors.Is(err, io.EOF):
		t.once.Do(t.report)
	case err != nil:
		t.once.Do(func() { t.finish(anthropic.Result{}, "upstream response body read failed before EOF") })
	}
	return n, err
}

func (t *tap) report() {
	if t.stream {
		t.finish(t.sse.Result(), "")
		return
	}
	if t.over {
		t.finish(anthropic.Result{}, "JSON response exceeded inspection limit")
		return
	}
	res, ok := anthropic.ParseReply(t.path, t.json.Bytes())
	if !ok {
		t.finish(res, "JSON response could not be interpreted as a completion")
		return
	}
	t.finish(res, "")
}

func (t *tap) Close() error {
	t.once.Do(func() { t.finish(anthropic.Result{}, "response body closed before EOF") })
	return t.rc.Close()
}
