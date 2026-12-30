package api_test

import (
	"testing"

	"example.test/usage/api"
)

func TestOnly(t *testing.T) { api.TestOnly() }

func TestMain(m *testing.M) {
	panic("contract binaries must never be executed by the compile gate")
}
