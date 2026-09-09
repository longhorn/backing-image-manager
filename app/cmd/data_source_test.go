package cmd

import (
	"context"
	"maps"
	"strings"
	"testing"

	"github.com/urfave/cli/v3"
)

func TestParseSliceToMapRejectsItemWithoutSeparator(t *testing.T) {
	testCases := []struct {
		name  string
		input []string
	}{
		{
			name:  "bare value",
			input: []string{"127.0.0.1"},
		},
		{
			name:  "bare value after a valid pair",
			input: []string{"NO_PROXY=localhost", "127.0.0.1"},
		},
		{
			name:  "empty item",
			input: []string{""},
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			res, err := parseSliceToMap(testCase.input)
			if err == nil {
				t.Fatalf("parseSliceToMap(%q) = %v, want an error", testCase.input, res)
			}
		})
	}
}

func TestParseSliceToMapKeepsValueVerbatim(t *testing.T) {
	input := []string{
		"NO_PROXY=,localhost,127.0.0.1,10.0.0.0/8,.svc",
		"HTTP_PROXY=",
		"backup-url=s3://backupbucket@us-east-1/?backingImage=parrot",
	}
	expected := map[string]string{
		"NO_PROXY":   ",localhost,127.0.0.1,10.0.0.0/8,.svc",
		"HTTP_PROXY": "",
		"backup-url": "s3://backupbucket@us-east-1/?backingImage=parrot",
	}

	res, err := parseSliceToMap(input)
	if err != nil {
		t.Fatalf("parseSliceToMap(%q) error = %v", input, err)
	}
	if !maps.Equal(res, expected) {
		t.Fatalf("parseSliceToMap(%q) = %q, want %q", input, res, expected)
	}
}

func TestDataSourceCmdRejectsInvalidIPFamily(t *testing.T) {
	command := DataSourceCmd()
	// The real action exits the process on an error.
	command.Action = func(_ context.Context, c *cli.Command) error {
		return dataSource(c)
	}

	err := command.Run(t.Context(), []string{"data-source", "--ip-family", "ipv5"})
	if err == nil || !strings.Contains(err.Error(), `invalid IP family "ipv5"`) {
		t.Fatalf("data-source --ip-family ipv5 error = %v, want an invalid IP family error", err)
	}
}
