// Command ledgerctl is the operator CLI: verify the journal hash chain, seal
// segments and inspect state. Subcommands arrive in later milestones (verify
// in M8); for now it only prints usage.
package main

import (
	"fmt"
	"io"
	"os"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stderr))
}

func run(args []string, stderr io.Writer) int {
	_, _ = fmt.Fprintln(stderr, "usage: ledgerctl <command>")
	_, _ = fmt.Fprintln(stderr, "no commands yet (verify arrives in M8)")
	if len(args) > 0 {
		_, _ = fmt.Fprintf(stderr, "unknown command %q\n", args[0])
	}
	return 2
}
