package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	auditservice "cargowatch/internal/event/audit/service"
	execservice "cargowatch/internal/event/exec/service"
	imageservice "cargowatch/internal/event/image/service"
	processservice "cargowatch/internal/event/process/service"
	"cargowatch/internal/eventstore"
	"cargowatch/internal/httpapi"
)

func serve(args []string, diagnostics io.Writer) error {
	flags := flag.NewFlagSet("serve", flag.ContinueOnError)
	flags.SetOutput(diagnostics)
	listen := flags.String("listen", "127.0.0.1:8080", "HTTP listen address")

	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("usage: cargowatch [-listen ADDRESS]")
	}

	clusterID := strings.TrimSpace(os.Getenv("CARGOWATCH_AUDIT_CLUSTER_ID"))
	if clusterID == "" {
		return errors.New("CARGOWATCH_AUDIT_CLUSTER_ID is required")
	}

	db, err := eventstore.Open(os.Getenv("CARGOWATCH_CLICKHOUSE_DSN"))
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	handler := httpapi.New(httpapi.Config{
		Audit:       auditservice.New(db, clusterID),
		Runtime:     processservice.New(db, clusterID),
		Images:      imageservice.New(db, clusterID),
		ExecMatcher: execservice.New(db),
		CheckReady:  db.Check,
	})

	server := http.Server{
		Addr:              *listen,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       30 * time.Second,
	}
	_, _ = fmt.Fprintf(diagnostics, "Serving CargoWatch on %s\n", *listen)
	return runServer(&server)
}

func runServer(server *http.Server) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	done := make(chan error, 1)
	go func() { done <- server.ListenAndServe() }()

	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		if err := server.Shutdown(shutdown); err != nil {
			_ = server.Close()
			return err
		}
		return nil
	}
}
