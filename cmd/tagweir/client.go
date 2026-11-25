package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"time"

	"tagweir/internal/ledger"
	"tagweir/internal/versions"
	"tagweir/internal/watermark"
)

func runClient(ctx context.Context, logger *slog.Logger, cfg config, role string, args []string) error {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = 32
	defer transport.CloseIdleConnections()
	hc := &http.Client{
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	api, err := versions.NewClient(cfg.url, cfg.api.WriterToken, hc)
	if err != nil {
		return err
	}
	switch role {
	case "health":
		if len(args) != 0 {
			return errors.New("health takes no arguments")
		}
		call, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		return api.Health(call)
	case "load":
		return load(ctx, api, logger, args)
	case "export":
		return export(ctx, api, args)
	case "position":
		return position(ctx, api, args)
	}
	return usage()
}

func parse(fs *flag.FlagSet, args []string) error {
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("%s received unexpected positional arguments", fs.Name())
	}
	return nil
}

func load(ctx context.Context, api *versions.Client, logger *slog.Logger, args []string) error {
	fs := flag.NewFlagSet("load", flag.ContinueOnError)
	conf := versions.LoadConfig{}
	fs.StringVar(&conf.Collection, "collection", "", "target collection")
	fs.StringVar(&conf.Artifact, "artifact", "", "registered test artifact")
	fs.StringVar(&conf.Label, "label", "qa", "test label")
	fs.StringVar(&conf.Writer, "writer", "writer", "revision author")
	fs.StringVar(&conf.Run, "run", strconv.FormatInt(time.Now().Unix(), 36), "idempotency namespace for this run")
	fs.IntVar(&conf.Concurrency, "concurrency", 2, "independent write streams")
	fs.IntVar(&conf.BatchSize, "batch", 2, "revisions in each transaction")
	fs.Int64Var(&conf.VersionBase, "version-base", 100, "initial version range")
	fs.DurationVar(&conf.Delay, "delay", 120*time.Millisecond, "delay between write receipts")
	fs.DurationVar(&conf.Duration, "duration", time.Minute, "maximum duration")
	if err := parse(fs, args); err != nil {
		return err
	}
	return versions.Load(ctx, api, conf, logger)
}

func position(ctx context.Context, api *versions.Client, args []string) error {
	fs := flag.NewFlagSet("position", flag.ContinueOnError)
	scope := fs.String("collection", "", "read this collection")
	wait := fs.Int("wait-ms", 0, "server wait up to 5000 ms")
	var barrier versions.Barrier
	fs.Int64Var(&barrier.Epoch, "epoch", 0, "minimum route epoch")
	fs.Int64Var(&barrier.Tail, "tail", 0, "minimum ledger sequence")
	fs.Int64Var(&barrier.Published, "published", 0, "minimum published sequence")
	fs.Int64Var(&barrier.Received, "received", 0, "minimum received sequence")
	if err := parse(fs, args); err != nil {
		return err
	}
	if *wait < 0 || *wait > 5000 || barrier.Epoch < 0 || barrier.Tail < 0 || barrier.Published < 0 || barrier.Received < 0 {
		return errors.New("invalid position target")
	}
	poll, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	pos, met, err := api.Position(poll, *scope, barrier, *wait)
	if err != nil {
		return err
	}
	out := struct {
		versions.Position
		Met bool `json:"met"`
	}{pos, met}
	if err := json.NewEncoder(os.Stdout).Encode(out); err != nil {
		return err
	}
	if !met {
		return errors.New("the requested position has not been reached")
	}
	return nil
}

func export(ctx context.Context, api *versions.Client, args []string) error {
	fs := flag.NewFlagSet("export", flag.ContinueOnError)
	scope := fs.String("collection", "", "read this collection")
	artifact := fs.String("artifact", "", "filter by artifact")
	label := fs.String("label", "", "filter by label")
	through := fs.Int64("through", -1, "fixed history cut")
	version := fs.Int64("version", 0, "filter by artifact version")
	if err := parse(fs, args); err != nil {
		return err
	}
	if *through < -1 || *version < 0 {
		return errors.New("invalid export history cut")
	}
	query := url.Values{}
	if *artifact != "" {
		query.Set("artifact", *artifact)
	}
	if *label != "" {
		query.Set("label", *label)
	}
	if *through >= 0 {
		query.Set("through", strconv.FormatInt(*through, 10))
	}
	if *version > 0 {
		query.Set("version", strconv.FormatInt(*version, 10))
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	encoder := json.NewEncoder(os.Stdout)
	count, err := api.Export(ctx, *scope, query, func(rev ledger.Revision) error { return encoder.Encode(rev) })
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(os.Stderr, "exported %d revisions\n", count)
	return err
}

func redrive(ctx context.Context, broker watermark.Broker, delivery *watermark.Store, args []string) error {
	fs := flag.NewFlagSet("redrive", flag.ContinueOnError)
	scope := fs.String("collection", "", "event collection")
	sequence := fs.Int64("seq", 0, "confirmed event sequence")
	if err := parse(fs, args); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	out, err := delivery.Replay(ctx, broker, *scope, *sequence)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(out)
}
