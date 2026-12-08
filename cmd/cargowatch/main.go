package main

import (
	"errors"
	"flag"
	"log"
	"os"

	"github.com/joho/godotenv"
	"go.uber.org/zap"

	"cargowatch/internal/secret"
)

func main() {
	logger, err := zap.NewProduction()
	if err != nil {
		log.Fatal(err)
	}

	if err := godotenv.Load(); err != nil && !errors.Is(err, os.ErrNotExist) {
		logger.Fatal("Failed to load .env", zap.Error(secret.RedactError(err)))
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
