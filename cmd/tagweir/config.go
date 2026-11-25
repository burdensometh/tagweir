package main

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"time"

	"tagweir/internal/ledger"
	"tagweir/internal/versions"
	"tagweir/internal/watermark"
)

type config struct {
	listen           string
	url              string
	database         string
	broker           watermark.Broker
	connections      int32
	backfillFailures int
	backfillInterval time.Duration
	deliveryIdle     time.Duration
	receiptPage      int
	api              versions.Settings
}

func settings(role string) (config, error) {
	out := config{
		listen:   env("TAGWEIR_LISTEN", ":8080"),
		url:      env("TAGWEIR_URL", "http://127.0.0.1:8080"),
		database: os.Getenv("TAGWEIR_DB"),
		broker:   watermark.Broker{URL: os.Getenv("TAGWEIR_AMQP"), Queue: env("TAGWEIR_QUEUE", "tagweir.events")},
		api: versions.Settings{
			WriterToken:  os.Getenv("TAGWEIR_WRITER_TOKEN"),
			ControlToken: os.Getenv("TAGWEIR_CONTROL_TOKEN"),
			CursorKey:    []byte(os.Getenv("TAGWEIR_CURSOR_KEY")),
		},
	}
	if role == "load" || role == "health" || role == "export" || role == "position" {
		return out, nil
	}
	if out.database == "" {
		return out, errors.New("TAGWEIR_DB is required")
	}
	if role == "server" && len(out.api.CursorKey) < 24 {
		return out, errors.New("TAGWEIR_CURSOR_KEY must be at least 24 bytes")
	}
	if role == "publisher" || role == "subscriber" || role == "redrive" {
		u, err := url.Parse(out.broker.URL)
		if err != nil || u.Host == "" || (u.Scheme != "amqp" && u.Scheme != "amqps") {
			return out, errors.New("TAGWEIR_AMQP must contain a broker address")
		}
		if err := ledger.ValidateID("queue", out.broker.Queue); err != nil {
			return out, err
		}
	}
	connections, err := intEnv("TAGWEIR_CONNECTIONS", 12, 2, 64)
	if err != nil {
		return out, err
	}
	out.connections = int32(connections)
	if out.backfillFailures, err = intEnv("TAGWEIR_BACKFILL_FAILURES", 4, 1, 50); err != nil {
		return out, err
	}
	if out.receiptPage, err = intEnv("TAGWEIR_RECEIPT_PAGE", 200, 1, ledger.MaxPage); err != nil {
		return out, err
	}
	if out.backfillInterval, err = durationEnv("TAGWEIR_BACKFILL_INTERVAL", "100ms", 10*time.Millisecond, 10*time.Second); err != nil {
		return out, err
	}
	if out.deliveryIdle, err = durationEnv("TAGWEIR_DELIVERY_IDLE", "50ms", 5*time.Millisecond, 5*time.Second); err != nil {
		return out, err
	}
	if out.api.ReqTimeout, err = durationEnv("TAGWEIR_REQUEST_TIMEOUT", "12s", 6*time.Second, time.Minute); err != nil {
		return out, err
	}
	if out.api.ExportTimeout, err = durationEnv("TAGWEIR_EXPORT_TIMEOUT", "60s", 6*time.Second, 15*time.Minute); err != nil {
		return out, err
	}
	return out, nil
}

func env(key, value string) string {
	if raw, ok := os.LookupEnv(key); ok {
		return raw
	}
	return value
}

func intEnv(key string, fallback, low, high int) (int, error) {
	value, err := strconv.Atoi(env(key, strconv.Itoa(fallback)))
	if err != nil || value < low || value > high {
		return 0, fmt.Errorf("%s must be an integer between %d and %d", key, low, high)
	}
	return value, nil
}

func durationEnv(key, fallback string, low, high time.Duration) (time.Duration, error) {
	value, err := time.ParseDuration(env(key, fallback))
	if err != nil || value < low || value > high {
		return 0, fmt.Errorf("%s must be a duration between %s and %s", key, low, high)
	}
	return value, nil
}
