package cmd

import (
	"context"
	"strings"
	"testing"

	"github.com/urfave/cli/v3"
)

func TestStartCmdRejectsInvalidIPFamily(t *testing.T) {
	command := StartCmd()
	// The real action exits the process on an error.
	command.Action = func(_ context.Context, c *cli.Command) error {
		return start(c)
	}

	err := command.Run(t.Context(), []string{"daemon", "--ip-family", "ipv5"})
	if err == nil || !strings.Contains(err.Error(), `invalid IP family "ipv5"`) {
		t.Fatalf("daemon --ip-family ipv5 error = %v, want an invalid IP family error", err)
	}
}
