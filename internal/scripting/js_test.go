package scripting

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tranchida/gocamel"
)

func TestCompileAndExecuteESM(t *testing.T) {
	src := `
export function process(exchange) {
  const order = exchange.json();
  const vat = Number(exchange.prop("vat.rate") || 0.2);
  const totalHT = order.items.reduce((sum, i) => sum + i.qty * i.price, 0);
  order.totalHT = totalHT;
  order.totalTTC = Math.round(totalHT * (1 + vat) * 100) / 100;
  exchange.setHeader("X-Order-Tier", totalHT >= 1000 ? "VIP" : "STD");
  exchange.setHeader("X-Api-Secret-Len", String((exchange.secret("erp.token") || "").length));
  exchange.setProperty("computed", true);
  exchange.setJson(order);
}
`
	proc, err := CompileJS("scripts/enrich.js", src, Options{
		Mediation: "orders",
		PropResolver: func(key string) (string, bool) {
			if key == "vat.rate" {
				return "0.20", true
			}
			return "", false
		},
		SecretResolver: func(key string) (string, bool) {
			if key == "erp.token" {
				return "s3cr3t", true
			}
			return "", false
		},
	})
	if err != nil {
		t.Fatalf("CompileJS() error = %v", err)
	}

	ex := gocamel.NewExchange(context.Background())
	ex.GetIn().SetBody(`{"items":[{"qty":2,"price":600}]}`)

	if err := proc.Process(ex); err != nil {
		t.Fatalf("Process() error = %v", err)
	}

	tier, _ := ex.GetIn().GetHeaderAsString("X-Order-Tier")
	if tier != "VIP" {
		t.Fatalf("X-Order-Tier = %q, want VIP", tier)
	}
	secLen, _ := ex.GetIn().GetHeaderAsString("X-Api-Secret-Len")
	if secLen != "6" {
		t.Fatalf("X-Api-Secret-Len = %q, want 6", secLen)
	}
	if ct, _ := ex.GetIn().GetHeaderAsString("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", ct)
	}
	if prop, _ := ex.GetProperty("computed"); prop != true {
		t.Fatalf("exchange property computed = %v, want true", prop)
	}

	bodyStr, _ := ex.GetIn().GetBodyAsString()
	var out map[string]any
	if err := json.Unmarshal([]byte(bodyStr), &out); err != nil {
		t.Fatalf("output body not valid JSON: %v (%s)", err, bodyStr)
	}
	if out["totalHT"] != float64(1200) || out["totalTTC"] != float64(1440) {
		t.Fatalf("unexpected computed totals: %v", out)
	}
}

func TestJSProcessorErrorsStopAndTimeout(t *testing.T) {
	t.Run("missing process export fails compile", func(t *testing.T) {
		if _, err := CompileJS("scripts/bad.js", `const x = 1;`, Options{}); err == nil {
			t.Fatal("expected error when process() is not exported")
		}
	})

	t.Run("thrown JS error propagates", func(t *testing.T) {
		proc, err := CompileJS("scripts/fail.js", `
function process(exchange) {
  throw new Error("missing customer id");
}
`, Options{})
		if err != nil {
			t.Fatalf("CompileJS() error = %v", err)
		}
		ex := gocamel.NewExchange(context.Background())
		err = proc.Process(ex)
		if err == nil || !strings.Contains(err.Error(), "missing customer id") {
			t.Fatalf("expected JS error message, got %v", err)
		}
	})

	t.Run("exchange.stop returns ErrStopRouting", func(t *testing.T) {
		proc, err := CompileJS("scripts/stop.js", `
export default function(exchange) {
  exchange.stop();
}
`, Options{})
		if err != nil {
			t.Fatalf("CompileJS() error = %v", err)
		}
		ex := gocamel.NewExchange(context.Background())
		if err := proc.Process(ex); !errors.Is(err, gocamel.ErrStopRouting) {
			t.Fatalf("Process() err = %v, want gocamel.ErrStopRouting", err)
		}
	})

	t.Run("infinite loop interrupted by CPU timeout", func(t *testing.T) {
		proc, err := CompileJS("scripts/loop.js", `
export function process(exchange) {
  while (true) {}
}
`, Options{Timeout: 80 * time.Millisecond})
		if err != nil {
			t.Fatalf("CompileJS() error = %v", err)
		}
		start := time.Now()
		err = proc.Process(gocamel.NewExchange(context.Background()))
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded, got %v", err)
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("timeout took too long: %v", elapsed)
		}
	})
}

func TestJSProcessorConcurrentPool(t *testing.T) {
	proc, err := CompileJS("scripts/concurrent.js", `
export function process(exchange) {
  const n = Number(exchange.body());
  exchange.setBody(String(n * 2));
}
`, Options{})
	if err != nil {
		t.Fatalf("CompileJS() error = %v", err)
	}

	var wg sync.WaitGroup
	errs := make(chan error, 32)
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(v int) {
			defer wg.Done()
			ex := gocamel.NewExchange(context.Background())
			ex.GetIn().SetBody(v)
			if err := proc.Process(ex); err != nil {
				errs <- err
				return
			}
			got, _ := ex.GetIn().GetBodyAsString()
			want := string(mustJSON(v * 2))
			if got != want {
				errs <- errors.New("got " + got + " want " + want)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent invocation failed: %v", err)
	}
}

func mustJSON(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}
