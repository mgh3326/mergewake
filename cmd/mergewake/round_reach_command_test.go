package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

func TestRoundReachCommandExists(t *testing.T) {
	var out, stderr bytes.Buffer
	if err := run(context.Background(), []string{"round-reach-stats", "--help"}, &out, &stderr); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(stderr.String(), "Usage of round-reach-stats") {
		t.Fatalf("help output does not describe round-reach-stats:\n%s", stderr.String())
	}
}
