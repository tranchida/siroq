package engine

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/tranchida/siroq/internal/broker"
	"github.com/tranchida/siroq/internal/crypto"
)

var placeholderPattern = regexp.MustCompile(`\{\{(prop|secret):([a-zA-Z0-9._-]+)(:([^}]*))?\}\}`)

// ConfigLookup resolves scoped properties and encrypted secrets.
type ConfigLookup interface {
	Lookup(scope, key string) (broker.ConfigRecord, bool)
}

// resolvePlaceholders replaces {{prop:key}}, {{prop:key:default}}, {{secret:key}}
// and {{bundle.dir}} in YAML content. Secret values are decrypted in memory,
// returned (deduplicated) for downstream scrubbing, and never echoed in errors or logs.
func resolvePlaceholders(
	mediationName string,
	workDir string,
	raw []byte,
	lookup ConfigLookup,
	seal *crypto.Seal,
) ([]byte, []string, error) {
	input := strings.ReplaceAll(string(raw), "{{bundle.dir}}", workDir)

	var (
		resolveErr error
		secrets    []string
		seenSecret = map[string]struct{}{}
	)
	result := placeholderPattern.ReplaceAllStringFunc(input, func(match string) string {
		if resolveErr != nil {
			return match
		}
		parts := placeholderPattern.FindStringSubmatch(match)
		if len(parts) != 5 {
			return match
		}
		kind := parts[1]
		key := parts[2]
		hasDefault := parts[3] != ""
		defaultVal := parts[4]

		if kind == "secret" && hasDefault {
			resolveErr = fmt.Errorf("inline default value is not allowed on secret placeholder %q", key)
			return match
		}

		val, err := resolveValueWithDefault(mediationName, kind, key, hasDefault, defaultVal, lookup, seal)
		if err != nil {
			resolveErr = err
			return match
		}
		if kind == "secret" {
			if _, exists := seenSecret[val]; !exists {
				seenSecret[val] = struct{}{}
				secrets = append(secrets, val)
			}
		}
		return val
	})

	if resolveErr != nil {
		return nil, nil, resolveErr
	}
	return []byte(result), secrets, nil
}

func resolveValue(
	mediationName string,
	kind string,
	key string,
	lookup ConfigLookup,
	seal *crypto.Seal,
) (string, error) {
	return resolveValueWithDefault(mediationName, kind, key, false, "", lookup, seal)
}

func resolveValueWithDefault(
	mediationName string,
	kind string,
	key string,
	hasDefault bool,
	defaultVal string,
	lookup ConfigLookup,
	seal *crypto.Seal,
) (string, error) {
	if lookup == nil {
		if kind == "prop" && hasDefault {
			return defaultVal, nil
		}
		return "", fmt.Errorf("missing %s %q: config lookup not configured", kind, key)
	}

	rec, ok := lookup.Lookup(mediationName, key)
	if !ok {
		rec, ok = lookup.Lookup("global", key)
	}
	if !ok {
		if kind == "prop" && hasDefault {
			return defaultVal, nil
		}
		return "", fmt.Errorf("missing required %s %q for mediation %s", kind, key, mediationName)
	}

	if kind == "secret" {
		if !rec.IsSecret {
			return "", fmt.Errorf("config key %q is not marked as secret", key)
		}
		if seal == nil {
			return "", fmt.Errorf("cannot decrypt secret %q: master seal not configured", key)
		}
		plaintext, err := seal.Decrypt(rec.ValueEnc, rec.Scope+":"+rec.Key)
		if err != nil {
			return "", fmt.Errorf("decrypting secret %q: %w", key, err)
		}
		return plaintext, nil
	}

	if rec.IsSecret {
		return "", fmt.Errorf("config key %q is a secret; reference it with {{secret:%s}}", key, key)
	}
	return rec.ValueEnc, nil
}
