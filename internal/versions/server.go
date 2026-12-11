package versions

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"tagweir/internal/approvals"
	"tagweir/internal/backfill"
	"tagweir/internal/ledger"
	"tagweir/internal/projection"
	"tagweir/internal/watermark"
)

type Server struct {
	db        *ledger.DB
	backfill  *backfill.Store
	views     *projection.Store
	proposals *approvals.Service
	delivery  *watermark.Store
	logger    *slog.Logger
	settings  Settings
	mux       *http.ServeMux
	watchers  chan struct{}
}

type Settings struct {
	WriterToken   string
	ControlToken  string
	CursorKey     []byte
	ReqTimeout    time.Duration
	ExportTimeout time.Duration
}

func New(logger *slog.Logger, db *ledger.DB, jobs *backfill.Store, d *watermark.Store, settings Settings) *Server {
	s := &Server{
		db:        db,
		backfill:  jobs,
		views:     projection.New(db),
		proposals: approvals.New(db),
		delivery:  d,
		logger:    logger,
		settings:  settings,
		mux:       http.NewServeMux(),
		watchers:  make(chan struct{}, 32),
	}
	s.routes()
	return s
}

type handler func(http.ResponseWriter, *http.Request) error
type access uint8

const (
	open access = iota
	writer
	operator
)

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

func (s *Server) register(pattern string, level access, h handler) {
	s.mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Cache-Control", "no-store")
		if err := s.allow(level, r); err != nil {
			s.report(w, r, err)
			return
		}
		if scope := r.PathValue("collection"); scope != "" {
			if err := ledger.ValidateID("collection", scope); err != nil {
				s.report(w, r, err)
				return
			}
		}
		if id := r.PathValue("id"); id != "" {
			if err := ledger.ValidateID("identifier", id); err != nil {
				s.report(w, r, err)
				return
			}
		}
		timeout := s.settings.ReqTimeout
		if strings.HasSuffix(pattern, "/export") || strings.HasSuffix(pattern, "/watch") {
			timeout = s.settings.ExportTimeout
		}
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		if err := h(w, r.WithContext(ctx)); err != nil {
			s.report(w, r, err)
		}
	})
}

func (s *Server) allow(level access, r *http.Request) error {
	if level == open {
		return nil
	}
	token := s.settings.WriterToken
	if level == operator {
		token = s.settings.ControlToken
	}
	if token == "" {
		return nil
	}
	header := r.Header.Get("Authorization")
	if !strings.HasPrefix(header, "Bearer ") ||
		subtle.ConstantTimeCompare([]byte(strings.TrimPrefix(header, "Bearer ")), []byte(token)) != 1 {
		return ledger.Fail(ledger.Forbidden, "this operation requires a valid bearer token")
	}
	return nil
}

type errorBody struct {
	Code    ledger.Code `json:"code"`
	Message string      `json:"message"`
}

func (s *Server) report(w http.ResponseWriter, r *http.Request, err error) {
	var committed responseError
	if errors.As(err, &committed) {
		s.logger.Warn("response interrupted", "path", r.URL.Path, "error", err)
		return
	}
	var fault *ledger.Fault
	code, message, status := ledger.Unavailable, "operation failed", http.StatusServiceUnavailable
	if errors.As(err, &fault) {
		code, message = fault.Code, fault.Text
		switch fault.Code {
		case ledger.Invalid:
			status = http.StatusBadRequest
		case ledger.Missing:
			status = http.StatusNotFound
		case ledger.Conflict, ledger.Stale, ledger.Behind:
			status = http.StatusConflict
		case ledger.Forbidden:
			status = http.StatusForbidden
		}
	} else if errors.Is(err, context.DeadlineExceeded) {
		status, message = http.StatusGatewayTimeout, "operation timed out"
	} else if errors.Is(err, context.Canceled) {
		return
	} else {
		s.logger.Error("request failed", "method", r.Method, "path", r.URL.Path, "error", err)
	}
	_ = writeJSON(w, status, errorBody{Code: code, Message: message})
}

func writeJSON(w http.ResponseWriter, status int, result any) error {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	err := json.NewEncoder(w).Encode(result)
	if err != nil {
		return responseError{err}
	}
	return nil
}

type responseError struct {
	error
}

func (e responseError) Unwrap() error {
	return e.error
}

func readJSON(w http.ResponseWriter, r *http.Request, output any) error {
	contentType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || contentType != "application/json" {
		return ledger.Fail(ledger.Invalid, "request body must use application/json")
	}
	body := http.MaxBytesReader(w, r.Body, 3<<20)
	defer body.Close()
	parser := json.NewDecoder(body)
	parser.DisallowUnknownFields()
	if err := parser.Decode(output); err != nil {
		return ledger.Fail(ledger.Invalid, "invalid JSON body: %v", err)
	}
	if err := parser.Decode(new(any)); err != io.EOF {
		return ledger.Fail(ledger.Invalid, "unexpected data after the JSON body")
	}
	return nil
}

func optional(r *http.Request, key string) (*int64, error) {
	raw, has := r.URL.Query()[key]
	if !has {
		return nil, nil
	}
	if len(raw) != 1 {
		return nil, ledger.Fail(ledger.Invalid, "%s may appear only once", key)
	}
	val, err := strconv.ParseInt(raw[0], 10, 64)
	if err != nil || val < 0 {
		return nil, ledger.Fail(ledger.Invalid, "%s must be a nonnegative integer", key)
	}
	return &val, nil
}

func number(r *http.Request, key string, fallback int64) (int64, error) {
	val, err := optional(r, key)
	if val == nil || err != nil {
		return fallback, err
	}
	return *val, nil
}

func limit(r *http.Request, fallback, maximum int) (int, error) {
	val, err := number(r, "limit", int64(fallback))
	if err != nil {
		return 0, err
	}
	if val < 1 || val > int64(maximum) {
		return 0, ledger.Fail(ledger.Invalid, "limit must be between 1 and %d", maximum)
	}
	return int(val), nil
}

func queryID(r *http.Request, key string) (string, error) {
	v := r.URL.Query()
	values, present := v[key]
	if !present || (len(values) == 1 && values[0] == "") {
		return "", nil
	}
	if len(values) != 1 {
		return "", ledger.Fail(ledger.Invalid, "%s may appear only once", key)
	}
	return values[0], ledger.ValidateID(key, values[0])
}

func collection(r *http.Request) string {
	return r.PathValue("collection")
}

func (s *Server) write(ctx context.Context, c string, input ledger.Write) (ledger.WriteReceipt, error) {
	return s.db.Write(ctx, c, input, func(ctx context.Context, tx pgx.Tx, coll ledger.Collection, r ledger.Revision) error {
		if coll.MirrorAfter != nil {
			if err := projection.Apply(ctx, tx, r); err != nil {
				return err
			}
		}
		return watermark.Stage(ctx, tx, r)
	})
}

func (s *Server) readiness(w http.ResponseWriter, r *http.Request) error {
	if err := s.db.Ping(r.Context()); err != nil {
		return ledger.Fail(ledger.Unavailable, "ledger unavailable")
	}
	return writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (s *Server) routes() {
	s.register("GET /healthz", open, s.readiness)
	s.register("GET /v1/collections", open, s.listCollections)
	s.register("POST /v1/collections", operator, s.createCollection)
	const prefix = "/v1/collections/{collection}"
	s.register("GET "+prefix, open, s.collectionStatus)
	s.register("GET "+prefix+"/position", open, s.waitPosition)
	s.register("GET "+prefix+"/watch", open, s.watch)
	s.register("GET "+prefix+"/artifacts", open, s.listArtifacts)
	s.register("GET "+prefix+"/artifacts/{id}", open, s.getArtifact)
	s.register("GET "+prefix+"/artifacts/{artifact}/labels", open, s.catalog)
	s.register("POST "+prefix+"/artifacts", writer, s.addArtifact)
	s.register("POST "+prefix+"/revisions", writer, s.submit)
	s.register("GET "+prefix+"/write-receipts/{id}", writer, s.getWriteReceipt)
	s.register("POST "+prefix+"/restores", operator, s.restore)
	s.register("GET "+prefix+"/restore-receipts/{id}", operator, s.getRestoreReceipt)
	s.register("GET "+prefix+"/history", open, s.history)
	s.register("GET "+prefix+"/export", open, s.export)
	s.register("GET "+prefix+"/artifacts/{artifact}/labels/{label}", open, s.point)
	s.register("GET "+prefix+"/artifacts/{artifact}/labels/{label}/versions", open, s.timeline)
	s.register("POST "+prefix+"/lookup", open, s.lookup)
	s.register("GET "+prefix+"/comparison", operator, s.compare)
	s.register("GET "+prefix+"/integrity", operator, s.integrity)
	s.register("POST "+prefix+"/backfill", operator, s.startBackfill)
	s.register("GET "+prefix+"/backfill", open, s.getBackfill)
	s.register("GET "+prefix+"/backfill/witnesses", open, s.witnesses)
	s.register("GET "+prefix+"/backfill/coverage", operator, s.coverage)
	s.register("POST "+prefix+"/backfill/pause", operator, s.pauseBackfill)
	s.register("POST "+prefix+"/backfill/resume", operator, s.resumeBackfill)
	s.register("POST "+prefix+"/backfill/step", operator, s.stepBackfill)
	s.register("POST "+prefix+"/routes", operator, s.createRoute)
	s.register("GET "+prefix+"/routes", open, s.routeHistory)
	s.register("GET "+prefix+"/proposals", open, s.proposalsList)
	s.register("GET "+prefix+"/proposals/{id}", open, s.getProposal)
	s.register("POST "+prefix+"/proposals/{id}/approve", operator, s.approveRoute)
	s.register("POST "+prefix+"/proposals/{id}/withdraw", operator, s.withdrawRoute)
	s.register("GET "+prefix+"/delivery", open, s.deliveryState)
	s.register("GET "+prefix+"/delivery/report", operator, s.deliveryReport)
	s.register("GET "+prefix+"/events/{seq}", open, s.eventStatus)
	s.register("GET "+prefix+"/subscriptions", open, s.listSubscriptions)
	s.register("POST "+prefix+"/subscriptions", operator, s.subscribe)
	s.register("GET "+prefix+"/subscriptions/{id}", open, s.getSubscription)
	s.register("POST "+prefix+"/subscriptions/{id}/pause", operator, s.pauseSubscription)
	s.register("POST "+prefix+"/subscriptions/{id}/resume", operator, s.resumeSubscription)
	s.register("GET "+prefix+"/subscriptions/{id}/receipts", open, s.receipts)
	s.register("GET "+prefix+"/subscriptions/{id}/audit", operator, s.auditReceipts)
}
