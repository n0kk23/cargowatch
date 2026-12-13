package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"uuid"

	"cargowatch/internal/config"
	"cargowatch/internal/ingest"
	"cargowatch/internal/postgres"
)

func agent(args []string, output, diagnostics io.Writer) error {
	const usage = "usage: cargowatch agent register -cluster UUID -cert FILE"
	flags := flag.NewFlagSet("agent register", flag.ContinueOnError)
	flags.SetOutput(diagnostics)
	flags.Usage = func() {
		_, _ = fmt.Fprintln(diagnostics, usage)
		flags.PrintDefaults()
	}
	cluster := flags.String("cluster", "", "UUID of the cluster to bind")
	cert := flags.String("cert", "", "agent certificate in PEM format")
	if len(args) == 0 {
		return errors.New(usage)
	}
	if args[0] == "-h" || args[0] == "--help" {
		flags.Usage()
		return flag.ErrHelp
	}
	if args[0] != "register" {
		return errors.New(usage)
	}
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	if flags.NArg() != 0 || *cert == "" {
		return errors.New(usage)
	}

	clusterID, err := uuid.Parse(*cluster)
	if err != nil || clusterID == uuid.Nil() || clusterID.String() != *cluster {
		return errors.New("invalid cluster UUID")
	}
	agentID, err := ingest.ReadAgentIdentity(*cert)
	if err != nil {
		return err
	}
	settings, err := config.LoadPostgres()
	if err != nil {
		return err
	}

	db := postgres.Open(settings)
	defer func() { _ = db.Close() }()
	store := postgres.NewAgentStore(db)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := store.RegisterAgent(ctx, agentID, clusterID); err != nil {
		return err
	}

	_, err = fmt.Fprintf(output, "Registered agent %s for cluster %s\n", agentID, clusterID)
	return err
}
