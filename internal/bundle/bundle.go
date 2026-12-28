package bundle

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"go.yaml.in/yaml/v3"
)

const (
	// MaxArchiveSize limits an uploaded bundle archive (32 MiB).
	MaxArchiveSize = 32 << 20
	// MaxExtractedFileSize limits a single extracted file inside a bundle (8 MiB).
	MaxExtractedFileSize = 8 << 20
	// MaxFiles bounds the total number of files in a bundle archive.
	MaxFiles = 256
)

var (
	// ErrInvalidBundle indicates a structurally or semantically invalid mediation bundle.
	ErrInvalidBundle = errors.New("invalid mediation bundle")

	namePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)
)

// Manifest models mediation.yaml inside a mediation bundle.
type Manifest struct {
	APIVersion string           `yaml:"apiVersion" json:"apiVersion"`
	Kind       string           `yaml:"kind" json:"kind"`
	Metadata   ManifestMetadata `yaml:"metadata" json:"metadata"`
	Spec       ManifestSpec     `yaml:"spec" json:"spec"`
}

// ManifestMetadata holds identity fields for a mediation.
type ManifestMetadata struct {
	Name        string `yaml:"name" json:"name"`
	Version     string `yaml:"version" json:"version"`
	Description string `yaml:"description,omitempty" json:"description,omitempty"`
}

// ManifestSpec holds deployment and operational settings for a mediation.
type ManifestSpec struct {
	TargetGroup        string      `yaml:"targetGroup,omitempty" json:"targetGroup,omitempty"`
	Singleton          bool        `yaml:"singleton,omitempty" json:"singleton,omitempty"`
	Audit              AuditConfig `yaml:"audit,omitempty" json:"audit,omitempty"`
	RequiredProperties []string    `yaml:"requiredProperties,omitempty" json:"requiredProperties,omitempty"`
	RequiredSecrets    []string    `yaml:"requiredSecrets,omitempty" json:"requiredSecrets,omitempty"`
}

// AuditConfig declares the default audit policy for a mediation.
type AuditConfig struct {
	Level           string   `yaml:"level,omitempty" json:"level,omitempty"`
	MaxPayloadBytes int      `yaml:"maxPayloadBytes,omitempty" json:"maxPayloadBytes,omitempty"`
	RetentionDays   int      `yaml:"retentionDays,omitempty" json:"retentionDays,omitempty"`
	MaskHeaders     []string `yaml:"maskHeaders,omitempty" json:"maskHeaders,omitempty"`
	MaskJSONPaths   []string `yaml:"maskJsonPaths,omitempty" json:"maskJsonPaths,omitempty"`
}

// Bundle represents a validated mediation bundle with its manifest, route YAML
// files, auxiliary resources (schemas, templates), raw ZIP archive and SHA-256.
type Bundle struct {
	Manifest     Manifest
	ManifestYAML []byte
	Routes       map[string][]byte // relative path e.g. "routes/main.yaml" -> content
	Resources    map[string][]byte // relative path e.g. "schemas/order.xsd" -> content
	Archive      []byte
	Checksum     string
}

// Validate checks manifest fields and applies defaults.
func (m *Manifest) Validate() error {
	if m.APIVersion == "" {
		m.APIVersion = "siroq/v1"
	}
	if m.APIVersion != "siroq/v1" {
		return fmt.Errorf("%w: unsupported apiVersion %q", ErrInvalidBundle, m.APIVersion)
	}
	if m.Kind == "" {
		m.Kind = "Mediation"
	}
	if m.Kind != "Mediation" {
		return fmt.Errorf("%w: unsupported kind %q", ErrInvalidBundle, m.Kind)
	}
	if !namePattern.MatchString(m.Metadata.Name) {
		return fmt.Errorf("%w: invalid mediation name %q (must match %s)", ErrInvalidBundle, m.Metadata.Name, namePattern.String())
	}
	if strings.TrimSpace(m.Metadata.Version) == "" {
		return fmt.Errorf("%w: metadata.version is required", ErrInvalidBundle)
	}
	if m.Spec.TargetGroup == "" {
		m.Spec.TargetGroup = "default"
	}
	if !namePattern.MatchString(m.Spec.TargetGroup) {
		return fmt.Errorf("%w: invalid targetGroup %q", ErrInvalidBundle, m.Spec.TargetGroup)
	}
	if m.Spec.Audit.Level == "" {
		m.Spec.Audit.Level = "ON_ERROR"
	}
	switch m.Spec.Audit.Level {
	case "OFF", "METADATA", "ON_ERROR", "FULL":
	default:
		return fmt.Errorf("%w: invalid audit level %q", ErrInvalidBundle, m.Spec.Audit.Level)
	}
	return nil
}

// PackDirectory reads a mediation directory from disk, packs it into a
// deterministic ZIP archive, and validates the resulting Bundle.
func PackDirectory(dir string) (*Bundle, error) {
	info, err := os.Stat(dir)
	if err != nil {
		return nil, fmt.Errorf("stat bundle directory %s: %w", dir, err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("%w: %s is not a directory", ErrInvalidBundle, dir)
	}

	files := map[string][]byte{}
	var relPaths []string

	err = filepath.WalkDir(dir, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			if (strings.HasPrefix(d.Name(), ".") && p != dir) || d.Name() == "node_modules" {
				return filepath.SkipDir
			}
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: symlinks are not allowed (%s)", ErrInvalidBundle, p)
		}
		if len(relPaths) >= MaxFiles {
			return fmt.Errorf("%w: exceeds max file count (%d)", ErrInvalidBundle, MaxFiles)
		}

		rel, err := filepath.Rel(dir, p)
		if err != nil {
			return err
		}
		cleanRel := filepath.ToSlash(rel)
		if strings.HasPrefix(cleanRel, ".") {
			return nil
		}

		data, err := readBoundedFile(p, MaxExtractedFileSize)
		if err != nil {
			return err
		}
		files[cleanRel] = data
		relPaths = append(relPaths, cleanRel)
		return nil
	})
	if err != nil {
		return nil, err
	}

	sort.Strings(relPaths)

	return PackFiles(files)
}

// PackFiles packs an in-memory map of relative file paths (e.g. "mediation.yaml",
// "routes/main.yaml") into a deterministic ZIP archive and validates the Bundle.
func PackFiles(files map[string][]byte) (*Bundle, error) {
	if len(files) == 0 {
		return nil, fmt.Errorf("%w: empty bundle files", ErrInvalidBundle)
	}
	if len(files) > MaxFiles {
		return nil, fmt.Errorf("%w: exceeds max file count (%d)", ErrInvalidBundle, MaxFiles)
	}

	relPaths := make([]string, 0, len(files))
	cleanMap := make(map[string][]byte, len(files))
	for rawPath, data := range files {
		cleanRel, err := sanitizeArchivePath(rawPath)
		if err != nil {
			return nil, err
		}
		if len(data) > MaxExtractedFileSize {
			return nil, fmt.Errorf("%w: file %s exceeds %d bytes", ErrInvalidBundle, cleanRel, MaxExtractedFileSize)
		}
		cleanMap[cleanRel] = data
		relPaths = append(relPaths, cleanRel)
	}

	sort.Strings(relPaths)

	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for _, rel := range relPaths {
		w, err := zw.Create(rel)
		if err != nil {
			return nil, fmt.Errorf("creating zip entry %s: %w", rel, err)
		}
		if _, err := w.Write(cleanMap[rel]); err != nil {
			return nil, fmt.Errorf("writing zip entry %s: %w", rel, err)
		}
	}
	if err := zw.Close(); err != nil {
		return nil, fmt.Errorf("closing bundle zip: %w", err)
	}

	return ParseArchive(buf.Bytes())
}

// ParseArchive validates and unpacks a ZIP archive into a Bundle.
// It rejects path traversal (zip-slip), symlinks, and oversized payloads.
func ParseArchive(archive []byte) (*Bundle, error) {
	if len(archive) == 0 {
		return nil, fmt.Errorf("%w: empty archive", ErrInvalidBundle)
	}
	if len(archive) > MaxArchiveSize {
		return nil, fmt.Errorf("%w: archive exceeds %d bytes", ErrInvalidBundle, MaxArchiveSize)
	}

	zr, err := zip.NewReader(bytes.NewReader(archive), int64(len(archive)))
	if err != nil {
		return nil, fmt.Errorf("%w: invalid zip: %v", ErrInvalidBundle, err)
	}
	if len(zr.File) > MaxFiles {
		return nil, fmt.Errorf("%w: archive contains too many files (%d > %d)", ErrInvalidBundle, len(zr.File), MaxFiles)
	}

	b := &Bundle{
		Routes:    map[string][]byte{},
		Resources: map[string][]byte{},
		Archive:   bytes.Clone(archive),
		Checksum:  sha256Hex(archive),
	}

	var totalExtracted int64
	for _, f := range zr.File {
		if f.FileInfo().IsDir() {
			continue
		}
		if f.Mode()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("%w: symlink not allowed in archive (%s)", ErrInvalidBundle, f.Name)
		}

		cleanName, err := sanitizeArchivePath(f.Name)
		if err != nil {
			return nil, err
		}

		rc, err := f.Open()
		if err != nil {
			return nil, fmt.Errorf("opening archive entry %s: %w", cleanName, err)
		}
		data, readErr := io.ReadAll(io.LimitReader(rc, MaxExtractedFileSize+1))
		closeErr := rc.Close()
		if readErr != nil {
			return nil, fmt.Errorf("reading archive entry %s: %w", cleanName, readErr)
		}
		if closeErr != nil {
			return nil, fmt.Errorf("closing archive entry %s: %w", cleanName, closeErr)
		}
		if len(data) > MaxExtractedFileSize {
			return nil, fmt.Errorf("%w: file %s exceeds %d bytes", ErrInvalidBundle, cleanName, MaxExtractedFileSize)
		}

		totalExtracted += int64(len(data))
		if totalExtracted > MaxArchiveSize {
			return nil, fmt.Errorf("%w: uncompressed bundle exceeds %d bytes", ErrInvalidBundle, MaxArchiveSize)
		}

		switch {
		case cleanName == "mediation.yaml" || cleanName == "mediation.yml":
			b.ManifestYAML = data
		case isRouteFile(cleanName):
			b.Routes[cleanName] = data
		default:
			b.Resources[cleanName] = data
		}
	}

	if len(b.ManifestYAML) == 0 {
		return nil, fmt.Errorf("%w: missing mediation.yaml", ErrInvalidBundle)
	}
	if err := yaml.Unmarshal(b.ManifestYAML, &b.Manifest); err != nil {
		return nil, fmt.Errorf("%w: parsing mediation.yaml: %v", ErrInvalidBundle, err)
	}
	if err := b.Manifest.Validate(); err != nil {
		return nil, err
	}
	if len(b.Routes) == 0 {
		return nil, fmt.Errorf("%w: no route YAML files found under routes/", ErrInvalidBundle)
	}

	return b, nil
}

// SortedRouteNames returns the bundle's route filenames in deterministic order.
func (b *Bundle) SortedRouteNames() []string {
	names := make([]string, 0, len(b.Routes))
	for name := range b.Routes {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// ScriptFiles returns runnable JavaScript processor files under scripts/ (excluding *.test.js / *.spec.js).
func (b *Bundle) ScriptFiles() map[string][]byte {
	out := make(map[string][]byte)
	for rel, data := range b.Resources {
		if IsScriptFile(rel) {
			out[rel] = data
		}
	}
	return out
}

// SortedScriptNames returns runnable script paths under scripts/ in deterministic order.
func (b *Bundle) SortedScriptNames() []string {
	scripts := b.ScriptFiles()
	names := make([]string, 0, len(scripts))
	for name := range scripts {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// TestFiles returns local mediation test suites under tests/*.yaml or tests/*.yml.
func (b *Bundle) TestFiles() map[string][]byte {
	out := make(map[string][]byte)
	for rel, data := range b.Resources {
		if IsTestFile(rel) {
			out[rel] = data
		}
	}
	return out
}

// SortedTestNames returns test suite paths under tests/ in deterministic order.
func (b *Bundle) SortedTestNames() []string {
	tests := b.TestFiles()
	names := make([]string, 0, len(tests))
	for name := range tests {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// IsScriptFile reports whether a bundle-relative path is a runnable JS processor under scripts/.
func IsScriptFile(cleanName string) bool {
	if !strings.HasPrefix(cleanName, "scripts/") {
		return false
	}
	lower := strings.ToLower(cleanName)
	if strings.HasSuffix(lower, ".test.js") || strings.HasSuffix(lower, ".spec.js") ||
		strings.HasSuffix(lower, ".test.mjs") || strings.HasSuffix(lower, ".spec.mjs") {
		return false
	}
	ext := strings.ToLower(path.Ext(cleanName))
	return ext == ".js" || ext == ".mjs"
}

// IsTestFile reports whether a bundle-relative path is a YAML mediation test suite under tests/.
func IsTestFile(cleanName string) bool {
	if !strings.HasPrefix(cleanName, "tests/") {
		return false
	}
	ext := strings.ToLower(path.Ext(cleanName))
	return ext == ".yaml" || ext == ".yml"
}

func isRouteFile(cleanName string) bool {
	if !strings.HasPrefix(cleanName, "routes/") {
		return false
	}
	ext := strings.ToLower(path.Ext(cleanName))
	return ext == ".yaml" || ext == ".yml"
}

func sanitizeArchivePath(raw string) (string, error) {
	if strings.Contains(raw, "\\") {
		return "", fmt.Errorf("%w: backslash not allowed in archive path %q", ErrInvalidBundle, raw)
	}
	cleaned := path.Clean(raw)
	if cleaned == "." || cleaned == "" || strings.HasPrefix(cleaned, "/") || strings.HasPrefix(cleaned, "../") || cleaned == ".." {
		return "", fmt.Errorf("%w: unsafe archive path %q", ErrInvalidBundle, raw)
	}
	return cleaned, nil
}

func readBoundedFile(p string, limit int64) ([]byte, error) {
	f, err := os.Open(p) // #nosec G304 -- local bundle path provided by user/CLI.
	if err != nil {
		return nil, fmt.Errorf("opening %s: %w", p, err)
	}
	defer f.Close()

	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, fmt.Errorf("reading %s: %w", p, err)
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("%w: file %s exceeds %d bytes", ErrInvalidBundle, p, limit)
	}
	return data, nil
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
