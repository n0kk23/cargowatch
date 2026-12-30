package main

import (
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"runtime/debug"

	"go.uber.org/zap"

	"cargowatch/internal/config"
)

// Release builds set version with go build -ldflags "-X main.version=...".
var version string

func main() {
	flags := flag.NewFlagSet("cargowatch", flag.ContinueOnError)
	listen := flags.String("listen", "127.0.0.1:8080", "HTTP listen address")
	showVersion := flags.Bool("version", false, "print the build version and exit")

	parseErr := flags.Parse(os.Args[1:])
	if errors.Is(parseErr, flag.ErrHelp) {
		return
	}
	if parseErr == nil && flags.NArg() == 0 && *showVersion {
		fmt.Println(buildVersion())
		return
	}

	logger, err := zap.NewProduction()
	if err != nil {
		log.Fatal(err)
	}
	if parseErr != nil {
		logger.Fatal("CargoWatch server failed", zap.Error(parseErr))
	}
	if flags.NArg() != 0 {
		logger.Fatal("Usage: cargowatch [-listen ADDRESS] [-version]")
	}

	if err := config.LoadDotEnv(); err != nil {
		logger.Fatal("Failed to load configuration", zap.Error(err))
	}

	if err := serve(*listen, logger); err != nil {
		logger.Fatal("CargoWatch server failed", zap.Error(err))
	}

	_ = logger.Sync()
}

func buildVersion() string {
	if version != "" {
		return version
	}
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" {
		return info.Main.Version
	}
	return "(devel)"
}
