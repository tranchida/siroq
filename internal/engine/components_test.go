package engine

import (
	"testing"

	"github.com/tranchida/gocamel"
)

func TestRegisterComponents_AIAndDecisionConnectors(t *testing.T) {
	t.Parallel()

	ctx := gocamel.NewCamelContext()
	RegisterComponents(ctx, ComponentPolicy{})

	for _, scheme := range []string{"anthropic", "openai", "ollama", "jev"} {
		if _, err := ctx.GetComponent(scheme); err != nil {
			t.Errorf("expected component %q to be registered: %v", scheme, err)
		}
	}
}

func TestRegisterComponents_PolicyDisablesConnectors(t *testing.T) {
	t.Parallel()

	ctx := gocamel.NewCamelContext()
	RegisterComponents(ctx, ComponentPolicy{
		Disabled: []string{"anthropic", "jev"},
	})

	for _, disabled := range []string{"anthropic", "jev", "exec"} {
		if _, err := ctx.GetComponent(disabled); err == nil {
			t.Errorf("expected component %q to be disabled", disabled)
		}
	}
	for _, enabled := range []string{"openai", "ollama"} {
		if _, err := ctx.GetComponent(enabled); err != nil {
			t.Errorf("expected component %q to remain enabled: %v", enabled, err)
		}
	}
}
