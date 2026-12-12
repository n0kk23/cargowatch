package main

import (
	"errors"
	"flag"
	"log"
	"os"

	"go.uber.org/zap"

	"cargowatch/internal/config"
)

func main() {
	logger, err := zap.NewProduction()
	if err != nil {
		log.Fatal(err)
	}

	if err := config.LoadDotEnv(); err != nil {
		logger.Fatal("Failed to load configuration", zap.Error(err))
	}

	args := os.Args[1:]
	if len(args) > 0 && args[0] == "migrate" {
		err = migrate(args[1:], os.Stderr)
	} else {
		err = serve(args, os.Stderr, logger)
	}
	if err != nil && !errors.Is(err, flag.ErrHelp) {
		logger.Fatal("CargoWatch command failed", zap.Error(err))
	}

	_ = logger.Sync()
}
