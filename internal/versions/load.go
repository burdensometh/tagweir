package versions

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"tagweir/internal/ledger"
)

type LoadConfig struct {
	Collection  string
	Artifact    string
	Label       string
	Writer      string
	Run         string
	Concurrency int
	BatchSize   int
	Delay       time.Duration
	Duration    time.Duration
	VersionBase int64
}

type loadStats struct {
	attempted   atomic.Int64
	accepted    atomic.Int64
	retries     atomic.Int64
	reused      atomic.Int64
	rejected    atomic.Int64
	maxRevision atomic.Int64
}

func (c LoadConfig) Validate() error {
	values := []struct{ name, value string }{
		{"collection", c.Collection}, {"artifact", c.Artifact}, {"label", c.Label}, {"writer", c.Writer}, {"run", c.Run},
	}
	for _, f := range values {
		if err := ledger.ValidateID(f.name, f.value); err != nil {
			return err
		}
	}
	if len(c.Run)+len(c.Writer) > 36 {
		return ledger.Fail(ledger.Invalid, "writer and run together may occupy at most 36 characters")
	}
	if c.Concurrency < 1 || c.Concurrency > 32 {
		return ledger.Fail(ledger.Invalid, "load concurrency must be 1 through 32")
	}
	if c.BatchSize < 1 || c.BatchSize > 100 || c.Delay < time.Millisecond ||
		c.Delay > time.Minute || c.Duration < time.Second || c.Duration > time.Hour {
		return ledger.Fail(ledger.Invalid, "load batch, pacing or time bounds are invalid")
	}
	if c.VersionBase < 10 || c.VersionBase > math.MaxInt64-10_000_000_000 {
		return ledger.Fail(ledger.Invalid, "version-base is outside the writable test range")
	}
	return nil
}

func (c LoadConfig) Batch(lane int, serial int64) ledger.Write {
	newVersion := c.VersionBase + serial
	changes := make([]ledger.Change, 0, c.BatchSize)
	for index := 0; index < c.BatchSize; index++ {
		version := newVersion
		if (serial+int64(index))%3 == 0 {
			version = 1
		}
		value := fmt.Sprintf("%s:%s:%d:%d:%d", c.Run, c.Writer, lane, serial, index)
		changes = append(changes, ledger.Change{
			Artifact: c.Artifact, Label: c.Label, Version: version, Value: value,
		})
	}
	return ledger.Write{
		Key:    c.Run + "-" + c.Writer + "-" + strconv.Itoa(lane) + "-" + strconv.FormatInt(serial, 10),
		Author: c.Writer, Changes: changes,
	}
}

func Load(ctx context.Context, c *Client, config LoadConfig, logger *slog.Logger) error {
	if err := config.Validate(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, config.Duration)
	defer cancel()
	var stats loadStats
	var wait sync.WaitGroup
	errs := make(chan error, config.Concurrency)
	for lane := 0; lane < config.Concurrency; lane++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			err := loadLane(ctx, c, config, &stats, lane)
			if err != nil && ctx.Err() == nil {
				errs <- err
				cancel()
			}
		}()
	}
	done := make(chan struct{})
	go func() {
		wait.Wait()
		close(done)
	}()
	pollLoad(ctx, c, config, logger, &stats, done)
	select {
	case err := <-errs:
		return err
	default:
	}
	if stats.accepted.Load() == 0 {
		return errors.New("workload completed without a successful revision")
	}
	return nil
}

func loadLane(ctx context.Context, c *Client, cfg LoadConfig, stats *loadStats, lane int) error {
	for serial := int64(1); ctx.Err() == nil; serial++ {
		batch := cfg.Batch(lane, serial)
		stats.attempted.Add(1)
		receipt, err := sendBatch(ctx, c, cfg.Collection, batch, stats)
		if err != nil {
			return err
		}
		if receipt.Key != batch.Key || len(receipt.Revisions) != len(batch.Changes) {
			return errors.New("write receipt does not cover the submitted batch")
		}
		if receipt.Reused {
			stats.reused.Add(1)
		}
		stats.accepted.Add(int64(len(receipt.Revisions)))
		seq := receipt.Revisions[len(receipt.Revisions)-1].Seq
		for old := stats.maxRevision.Load(); seq > old; old = stats.maxRevision.Load() {
			if stats.maxRevision.CompareAndSwap(old, seq) {
				break
			}
		}
		if !pace(ctx, cfg.Delay) {
			return nil
		}
	}
	return nil
}

func sendBatch(ctx context.Context, c *Client, collection string, batch ledger.Write, stats *loadStats) (ledger.WriteReceipt, error) {
	const attempts = 6
	var last error
	for i := 0; i < attempts; i++ {
		perCall, cancel := context.WithTimeout(ctx, 4*time.Second)
		out, err := c.Write(perCall, collection, batch)
		cancel()
		if err == nil {
			return out, nil
		}
		last = err
		var status *StatusError
		if errors.As(err, &status) && status.Status != http.StatusTooManyRequests && status.Status < 500 {
			stats.rejected.Add(1)
			return ledger.WriteReceipt{}, err
		}
		stats.retries.Add(1)
		if !pace(ctx, time.Duration(1<<i)*20*time.Millisecond) {
			return ledger.WriteReceipt{}, ctx.Err()
		}
	}
	return ledger.WriteReceipt{}, fmt.Errorf("retry budget exhausted: %w", last)
}

func pace(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func pollLoad(ctx context.Context, c *Client, cfg LoadConfig, logger *slog.Logger, stats *loadStats, done <-chan struct{}) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			reportLoad(ctx, c, cfg, logger, stats)
		case <-done:
			reportLoad(ctx, c, cfg, logger, stats)
			return
		}
	}
}

func reportLoad(ctx context.Context, c *Client, cfg LoadConfig, logger *slog.Logger, stats *loadStats) {
	query, cancel := context.WithTimeout(context.WithoutCancel(ctx), 500*time.Millisecond)
	defer cancel()
	position, _, err := c.Position(query, cfg.Collection, Barrier{}, 0)
	fields := []any{
		"collection", cfg.Collection, "writer", cfg.Writer, "attempted_batches", stats.attempted.Load(),
		"accepted_revisions", stats.accepted.Load(), "retries", stats.retries.Load(),
		"idempotent_replies", stats.reused.Load(), "rejected_batches", stats.rejected.Load(),
		"max_acknowledged_seq", stats.maxRevision.Load(),
	}
	if err == nil {
		fields = append(fields, "route_epoch", position.Epoch, "source", position.Source, "observed_tail", position.Tail)
	}
	logger.Info("tag write activity", fields...)
}
