package versions

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"tagweir/internal/ledger"
)

type WatchOptions struct {
	Remains  time.Duration
	Interval time.Duration
}

func watchOptions(r *http.Request) (WatchOptions, error) {
	var options WatchOptions
	seconds, err := number(r, "seconds", 20)
	if err != nil {
		return options, err
	}
	if seconds < 1 || seconds > 45 {
		return options, ledger.Fail(ledger.Invalid, "a position watch must last 1 through 45 seconds")
	}
	every, err := number(r, "interval_ms", 500)
	if err != nil {
		return options, err
	}
	if every < 100 || every > 5000 {
		return options, ledger.Fail(ledger.Invalid, "position watch interval must be 100 through 5000 ms")
	}
	options.Remains = time.Duration(seconds) * time.Second
	options.Interval = time.Duration(every) * time.Millisecond
	return options, nil
}

type positionChange struct {
	Type     string    `json:"type"`
	At       time.Time `json:"at"`
	Position Position  `json:"position"`
}

type positionStream struct {
	w          http.ResponseWriter
	controller *http.ResponseController
}

func (s positionStream) emit(event positionChange) error {
	data, err := json.Marshal(event)
	if err != nil {
		return err
	}
	if err := s.controller.SetWriteDeadline(time.Now().Add(3 * time.Second)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	defer func() { _ = s.controller.SetWriteDeadline(time.Time{}) }()
	_, err = fmt.Fprintf(s.w, "event: %s\ndata: %s\n\n", event.Type, data)
	if err != nil {
		return err
	}
	return s.controller.Flush()
}

func (s *Server) watch(w http.ResponseWriter, r *http.Request) error {
	opt, err := watchOptions(r)
	if err != nil {
		return err
	}
	select {
	case s.watchers <- struct{}{}:
		defer func() { <-s.watchers }()
	default:
		return ledger.Fail(ledger.Unavailable, "position watch capacity reached, retry with a poll")
	}
	ctx := r.Context()
	scope := collection(r)
	start, err := readPosition(ctx, s.db, scope)
	if err != nil {
		return err
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("X-Accel-Buffering", "no")
	w.Header().Set("X-Tagweir-Route-Epoch", strconv.FormatInt(start.Epoch, 10))
	w.WriteHeader(http.StatusOK)
	stream := positionStream{w: w, controller: http.NewResponseController(w)}
	if err := stream.emit(positionChange{Type: "position", At: time.Now().UTC(), Position: start}); err != nil {
		return responseError{err}
	}
	err = s.watchLoop(ctx, scope, opt, stream, start)
	if err != nil {
		return responseError{err}
	}
	return nil
}

func (s *Server) watchLoop(ctx context.Context, collection string, opt WatchOptions, stream positionStream, last Position) error {
	tick := time.NewTicker(opt.Interval)
	defer tick.Stop()
	done := time.NewTimer(opt.Remains)
	defer done.Stop()
	idle := time.NewTicker(7 * time.Second)
	defer idle.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-done.C:
			return stream.emit(positionChange{Type: "complete", At: time.Now().UTC(), Position: last})
		case observed := <-idle.C:
			if err := stream.emit(positionChange{Type: "heartbeat", At: observed.UTC(), Position: last}); err != nil {
				return err
			}
		case observed := <-tick.C:
			now, err := readPosition(ctx, s.db, collection)
			if err != nil {
				return err
			}
			if now == last {
				continue
			}
			if err := stream.emit(positionChange{Type: "position", At: observed.UTC(), Position: now}); err != nil {
				return err
			}
			last = now
		}
	}
}
