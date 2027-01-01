package sqlite

import (
	"os"
	"testing"
)

func TestMain(m *testing.M) {
	testDisableSync = true
	os.Exit(m.Run())
}
