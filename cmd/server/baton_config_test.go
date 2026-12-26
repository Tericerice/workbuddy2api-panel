package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestBatonRotationConfigDefaultsAndOverrides(t *testing.T) {
	c := Default()
	if err := c.normalize(); err != nil {
		t.Fatalf("normalize: %v", err)
	}
	if c.Pool.SingleAccountExclusive {
		t.Fatal("single_account_exclusive default should be false")
	}
	if c.Pool.RotateEveryCredits != 0 {
		t.Fatalf("rotate_every_credits default=%v want 0", c.Pool.RotateEveryCredits)
	}

	dir := t.TempDir()
	fp := filepath.Join(dir, "c.json")
	os.WriteFile(fp, []byte(`{"pool":{"single_account_exclusive":true,"rotate_every_credits":100.5}}`), 0o600)
	c, err := Load(fp)
	if err != nil {
		t.Fatal(err)
	}
	if !c.Pool.SingleAccountExclusive || c.Pool.RotateEveryCredits != 100.5 {
		t.Fatalf("parsed=%v/%v want true/100.5", c.Pool.SingleAccountExclusive, c.Pool.RotateEveryCredits)
	}

	fpNeg := filepath.Join(dir, "neg.json")
	os.WriteFile(fpNeg, []byte(`{"pool":{"single_account_exclusive":true,"rotate_every_credits":-10}}`), 0o600)
	cNeg, err := Load(fpNeg)
	if err != nil {
		t.Fatal(err)
	}
	if cNeg.Pool.RotateEveryCredits != 0 {
		t.Fatalf("negative rotate_every_credits=%v want 0", cNeg.Pool.RotateEveryCredits)
	}
}
