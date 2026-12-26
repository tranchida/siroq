package bundle

import (
	"archive/zip"
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestPackDirectoryAndParseArchive(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "routes"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "schemas"), 0o750); err != nil {
		t.Fatal(err)
	}

	manifest := `apiVersion: siroq/v1
kind: Mediation
metadata:
  name: orders-sync
  version: 1.0.0
  description: Test mediation
spec:
  targetGroup: default
  requiredProperties:
    - greeting.target
`
	routeYAML := `- route:
    id: hello-route
    from:
      uri: "direct:hello"
      steps:
        - setBody:
            constant: "hello"
`
	if err := os.WriteFile(filepath.Join(dir, "mediation.yaml"), []byte(manifest), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "routes", "main.yaml"), []byte(routeYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "schemas", "order.xsd"), []byte("<schema/>"), 0o600); err != nil {
		t.Fatal(err)
	}

	b, err := PackDirectory(dir)
	if err != nil {
		t.Fatalf("PackDirectory() error = %v", err)
	}
	if b.Manifest.Metadata.Name != "orders-sync" {
		t.Fatalf("name = %q, want orders-sync", b.Manifest.Metadata.Name)
	}
	if b.Manifest.Spec.Audit.Level != "ON_ERROR" {
		t.Fatalf("default audit level = %q, want ON_ERROR", b.Manifest.Spec.Audit.Level)
	}
	if len(b.Routes) != 1 {
		t.Fatalf("routes count = %d, want 1", len(b.Routes))
	}
	if len(b.Resources) != 1 {
		t.Fatalf("resources count = %d, want 1", len(b.Resources))
	}
	if b.Checksum == "" {
		t.Fatal("checksum should not be empty")
	}
}

func TestParseArchiveRejectsPathTraversal(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	w, err := zw.Create("../escape.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte("evil")); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}

	_, err = ParseArchive(buf.Bytes())
	if !errors.Is(err, ErrInvalidBundle) {
		t.Fatalf("expected ErrInvalidBundle for path traversal, got %v", err)
	}
}
