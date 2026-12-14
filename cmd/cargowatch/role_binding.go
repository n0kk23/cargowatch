package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"uuid"

	"cargowatch/internal/account"
	"cargowatch/internal/config"
	"cargowatch/internal/postgres"
	"cargowatch/internal/secret"
)

func roleBinding(args []string, output, diagnostics io.Writer) error {
	const usage = "usage: cargowatch role-binding list | (grant|revoke -group GROUP -role ROLE [-cluster UUID] [-namespace NAME])"
	flags := flag.NewFlagSet("role-binding", flag.ContinueOnError)
	flags.SetOutput(diagnostics)
	flags.Usage = func() {
		_, _ = fmt.Fprintln(diagnostics, usage)
		flags.PrintDefaults()
	}
	group := flags.String("group", "", "exact OIDC group path")
	role := flags.String("role", "", "admin, operator, or reader")
	cluster := flags.String("cluster", "", "cluster UUID for operator or reader")
	namespace := flags.String("namespace", "", "restrict a reader to this Kubernetes namespace")
	if len(args) == 0 {
		return errors.New(usage)
	}
	if args[0] == "-h" || args[0] == "--help" {
		flags.Usage()
		return flag.ErrHelp
	}
	action := args[0]
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New(usage)
	}

	binding := account.RoleBinding{Group: *group, Grant: account.Grant{Role: account.Role(*role), Namespace: *namespace}}
	switch action {
	case "list":
		if flags.NFlag() != 0 {
			return errors.New(usage)
		}
	case "grant", "revoke":
		if *cluster != "" {
			id, err := uuid.Parse(*cluster)
			if err != nil || id == uuid.Nil() || id.String() != *cluster {
				return errors.New("invalid cluster UUID")
			}
			binding.ClusterID = &id
		}
		if err := binding.Validate(); err != nil {
			return err
		}
	default:
		return errors.New(usage)
	}

	settings, err := config.LoadRoleBindings()
	if err != nil {
		return err
	}
	db := postgres.Open(settings.Postgres)
	defer func() { _ = db.Close() }()
	store := postgres.NewAccountStore(db)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	switch action {
	case "grant":
		err = store.GrantRole(ctx, settings.Issuer, binding)
	case "revoke":
		err = store.RevokeRole(ctx, settings.Issuer, binding)
	default:
		var bindings []account.RoleBinding
		bindings, err = store.ListRoleBindings(ctx, settings.Issuer)
		if err == nil {
			return json.NewEncoder(output).Encode(bindings)
		}
	}
	if err != nil {
		return fmt.Errorf("%s role binding: %w", action, secret.RedactError(err))
	}
	return nil
}
