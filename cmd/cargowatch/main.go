package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
)

func main() {
	args := os.Args[1:]
	var err error
	if len(args) > 0 && args[0] == "migrate" {
		err = migrate(args[1:], os.Stderr)
	} else {
		err = serve(args, os.Stderr)
	}

	if err != nil && !errors.Is(err, flag.ErrHelp) {
		_, _ = fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
