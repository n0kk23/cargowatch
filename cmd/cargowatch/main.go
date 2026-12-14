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

	if err := serve(os.Args[1:], os.Stderr, logger); err != nil && !errors.Is(err, flag.ErrHelp) {
		logger.Fatal("CargoWatch server failed", zap.Error(err))
	}

	_ = logger.Sync()
}
