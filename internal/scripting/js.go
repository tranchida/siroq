package scripting

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dop251/goja"
	"github.com/tranchida/gocamel"
)

const (
	// DefaultTimeout is the default CPU execution budget per script invocation.
	DefaultTimeout = 2 * time.Second
)

// Options configures a compiled JavaScript bundle processor.
type Options struct {
	Timeout        time.Duration
	Mediation      string
	PropResolver   func(key string) (string, bool)
	SecretResolver func(key string) (string, bool)
	Logger         *slog.Logger
}

type vmSlot struct {
	vm        *goja.Runtime
	processFn goja.Callable
}

// JSProcessor executes a pre-compiled, sandboxed JavaScript `process(exchange)` function
// using a pool of isolated goja VMs with strict CPU timeout enforcement.
type JSProcessor struct {
	name    string
	program *goja.Program
	opts    Options
	logger  *slog.Logger
	pool    sync.Pool
}

// CompileJS parses, normalizes ESM/CJS exports, compiles a JavaScript source once,
// and verifies that it exposes a callable `process(exchange)` function.
func CompileJS(name, source string, opts Options) (*JSProcessor, error) {
	if strings.TrimSpace(name) == "" {
		name = "script.js"
	}
	if strings.TrimSpace(source) == "" {
		return nil, fmt.Errorf("script %s: source is empty", name)
	}
	if opts.Timeout <= 0 {
		opts.Timeout = DefaultTimeout
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}

	normalized := normalizeModuleExports(source)
	wrapped := "(function(module, exports) {\n" + normalized + "\n})"

	prog, err := goja.Compile(name, wrapped, true)
	if err != nil {
		return nil, fmt.Errorf("compiling script %s: %w", name, err)
	}

	p := &JSProcessor{
		name:    name,
		program: prog,
		opts:    opts,
		logger:  logger.With("component", "scripting", "mediation", opts.Mediation, "script", name),
	}

	// Eagerly instantiate and validate one VM so syntax/export errors fail fast on validate/deploy.
	slot, err := p.newSlot()
	if err != nil {
		return nil, err
	}
	p.pool.Put(slot)
	return p, nil
}

// Name returns the script's bundle-relative path.
func (p *JSProcessor) Name() string { return p.name }

// Process implements gocamel.Processor.
func (p *JSProcessor) Process(exchange *gocamel.Exchange) error {
	if exchange == nil {
		return errors.New("scripting: exchange must not be nil")
	}

	var slot *vmSlot
	if v := p.pool.Get(); v != nil {
		slot = v.(*vmSlot)
	} else {
		var err error
		slot, err = p.newSlot()
		if err != nil {
			return err
		}
	}

	var (
		interrupted atomic.Bool
		stopped     bool
	)

	timer := time.AfterFunc(p.opts.Timeout, func() {
		interrupted.Store(true)
		slot.vm.Interrupt(fmt.Sprintf("script %s exceeded CPU timeout (%s)", p.name, p.opts.Timeout))
	})

	doneCh := make(chan struct{})
	if exchange.Context != nil && exchange.Context.Done() != nil {
		go func() {
			select {
			case <-exchange.Context.Done():
				interrupted.Store(true)
				slot.vm.Interrupt("script execution cancelled by context")
			case <-doneCh:
			}
		}()
	}

	jsExchange := p.buildExchangeObject(slot.vm, exchange, &stopped)
	_, callErr := slot.processFn(goja.Undefined(), jsExchange)

	timer.Stop()
	close(doneCh)

	if !interrupted.Load() {
		slot.vm.ClearInterrupt()
		p.pool.Put(slot)
	}

	if stopped {
		return gocamel.ErrStopRouting
	}
	if callErr != nil {
		var intr *goja.InterruptedError
		if errors.As(callErr, &intr) {
			if exchange.Context != nil && exchange.Context.Err() != nil {
				return fmt.Errorf("script %s: %w", p.name, exchange.Context.Err())
			}
			return fmt.Errorf("script %s: %w", p.name, context.DeadlineExceeded)
		}
		var jsErr *goja.Exception
		if errors.As(callErr, &jsErr) {
			return fmt.Errorf("script %s: %s", p.name, jsErr.Value().String())
		}
		return fmt.Errorf("script %s: %w", p.name, callErr)
	}

	return nil
}

func (p *JSProcessor) newSlot() (*vmSlot, error) {
	vm := goja.New()
	p.installSandboxGlobals(vm)

	var timedOut atomic.Bool
	timer := time.AfterFunc(p.opts.Timeout, func() {
		timedOut.Store(true)
		vm.Interrupt("script initialization timed out")
	})

	fnVal, err := vm.RunProgram(p.program)
	if err != nil {
		timer.Stop()
		if timedOut.Load() {
			return nil, fmt.Errorf("initializing script %s: %w", p.name, context.DeadlineExceeded)
		}
		return nil, fmt.Errorf("initializing script %s: %w", p.name, err)
	}

	factory, ok := goja.AssertFunction(fnVal)
	if !ok {
		timer.Stop()
		return nil, fmt.Errorf("initializing script %s: compiled module wrapper is not callable", p.name)
	}

	moduleObj := vm.NewObject()
	exportsObj := vm.NewObject()
	_ = moduleObj.Set("exports", exportsObj)

	_, err = factory(goja.Undefined(), moduleObj, exportsObj)
	timer.Stop()
	if err != nil {
		if timedOut.Load() {
			return nil, fmt.Errorf("loading script %s: %w", p.name, context.DeadlineExceeded)
		}
		return nil, fmt.Errorf("loading script %s: %w", p.name, err)
	}
	vm.ClearInterrupt()

	procFn, err := resolveProcessCallable(vm, moduleObj)
	if err != nil {
		return nil, fmt.Errorf("script %s: %w", p.name, err)
	}

	return &vmSlot{
		vm:        vm,
		processFn: procFn,
	}, nil
}

func resolveProcessCallable(vm *goja.Runtime, moduleObj *goja.Object) (goja.Callable, error) {
	exportsVal := moduleObj.Get("exports")
	if exportsVal != nil && !goja.IsUndefined(exportsVal) && !goja.IsNull(exportsVal) {
		if fn, ok := goja.AssertFunction(exportsVal); ok {
			return fn, nil
		}
		if obj := exportsVal.ToObject(vm); obj != nil {
			for _, key := range []string{"process", "default"} {
				v := obj.Get(key)
				if fn, ok := goja.AssertFunction(v); ok {
					return fn, nil
				}
			}
		}
	}
	if globalFn, ok := goja.AssertFunction(vm.Get("process")); ok {
		return globalFn, nil
	}
	return nil, errors.New("must export a process(exchange) function (e.g. `export function process(exchange) { ... }`)")
}

func (p *JSProcessor) installSandboxGlobals(vm *goja.Runtime) {
	consoleObj := vm.NewObject()
	logFn := func(level slog.Level) func(goja.FunctionCall) goja.Value {
		return func(call goja.FunctionCall) goja.Value {
			parts := make([]string, 0, len(call.Arguments))
			for _, arg := range call.Arguments {
				parts = append(parts, formatJSArg(arg))
			}
			p.logger.Log(context.Background(), level, strings.Join(parts, " "))
			return goja.Undefined()
		}
	}
	_ = consoleObj.Set("log", logFn(slog.LevelInfo))
	_ = consoleObj.Set("info", logFn(slog.LevelInfo))
	_ = consoleObj.Set("warn", logFn(slog.LevelWarn))
	_ = consoleObj.Set("error", logFn(slog.LevelError))
	_ = vm.Set("console", consoleObj)
}

func (p *JSProcessor) buildExchangeObject(vm *goja.Runtime, ex *gocamel.Exchange, stopped *bool) *goja.Object {
	obj := vm.NewObject()
	msg := ex.GetIn()

	_ = obj.Set("body", func() string {
		if msg == nil {
			return ""
		}
		return bodyToString(msg.GetBody())
	})

	_ = obj.Set("json", func() goja.Value {
		if msg == nil {
			panic(vm.NewTypeError("exchange body is empty"))
		}
		raw := bodyToString(msg.GetBody())
		if strings.TrimSpace(raw) == "" {
			panic(vm.NewTypeError("exchange body is empty, cannot parse JSON"))
		}
		var parsed any
		if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
			panic(vm.NewTypeError(fmt.Sprintf("invalid JSON body: %v", err)))
		}
		return vm.ToValue(parsed)
	})

	_ = obj.Set("setBody", func(call goja.FunctionCall) goja.Value {
		if msg == nil || len(call.Arguments) == 0 {
			return goja.Undefined()
		}
		arg := call.Arguments[0]
		if goja.IsUndefined(arg) || goja.IsNull(arg) {
			msg.SetBody("")
			return goja.Undefined()
		}
		exported := arg.Export()
		switch v := exported.(type) {
		case string:
			msg.SetBody(v)
		case []byte:
			msg.SetBody(string(v))
		default:
			raw, err := json.Marshal(v)
			if err != nil {
				panic(vm.NewTypeError(fmt.Sprintf("setBody JSON marshal failed: %v", err)))
			}
			msg.SetBody(string(raw))
		}
		return goja.Undefined()
	})

	_ = obj.Set("setJson", func(call goja.FunctionCall) goja.Value {
		if msg == nil || len(call.Arguments) == 0 {
			return goja.Undefined()
		}
		raw, err := json.Marshal(call.Arguments[0].Export())
		if err != nil {
			panic(vm.NewTypeError(fmt.Sprintf("setJson marshal failed: %v", err)))
		}
		msg.SetBody(string(raw))
		if _, hasCT := msg.GetHeader("Content-Type"); !hasCT {
			msg.SetHeader("Content-Type", "application/json")
		}
		return goja.Undefined()
	})

	_ = obj.Set("header", func(name string) any {
		if msg == nil {
			return nil
		}
		if s, ok := msg.GetHeaderAsString(name); ok {
			return s
		}
		if v, ok := msg.GetHeader(name); ok {
			return v
		}
		return nil
	})

	_ = obj.Set("headers", func() map[string]any {
		if msg == nil {
			return map[string]any{}
		}
		src := msg.GetHeaders()
		cp := make(map[string]any, len(src))
		for k, v := range src {
			cp[k] = v
		}
		return cp
	})

	_ = obj.Set("setHeader", func(name string, value any) {
		if msg != nil && name != "" {
			msg.SetHeader(name, value)
		}
	})

	_ = obj.Set("removeHeader", func(name string) {
		if msg != nil && name != "" {
			msg.RemoveHeader(name)
		}
	})

	_ = obj.Set("property", func(name string) any {
		if v, ok := ex.GetProperty(name); ok {
			return v
		}
		return nil
	})

	_ = obj.Set("setProperty", func(name string, value any) {
		if name != "" {
			ex.SetProperty(name, value)
		}
	})

	_ = obj.Set("prop", func(key string) any {
		if p.opts.PropResolver == nil {
			return nil
		}
		if v, ok := p.opts.PropResolver(key); ok {
			return v
		}
		return nil
	})

	_ = obj.Set("secret", func(key string) any {
		if p.opts.SecretResolver == nil {
			return nil
		}
		if v, ok := p.opts.SecretResolver(key); ok {
			return v
		}
		return nil
	})

	_ = obj.Set("stop", func() {
		*stopped = true
	})

	_ = obj.Set("log", func(call goja.FunctionCall) goja.Value {
		parts := make([]string, 0, len(call.Arguments))
		for _, arg := range call.Arguments {
			parts = append(parts, formatJSArg(arg))
		}
		p.logger.Info(strings.Join(parts, " "))
		return goja.Undefined()
	})

	if msg != nil {
		if corrID, ok := msg.GetHeaderAsString("X-Siroq-Correlation-Id"); ok {
			_ = obj.Set("correlationId", corrID)
		} else {
			_ = obj.Set("correlationId", "")
		}
	}

	return obj
}

func bodyToString(body any) string {
	switch v := body.(type) {
	case nil:
		return ""
	case string:
		return v
	case []byte:
		return string(v)
	default:
		if raw, err := json.Marshal(v); err == nil {
			return string(raw)
		}
		return fmt.Sprint(v)
	}
}

func formatJSArg(v goja.Value) string {
	if v == nil || goja.IsUndefined(v) {
		return "undefined"
	}
	if goja.IsNull(v) {
		return "null"
	}
	exp := v.Export()
	switch x := exp.(type) {
	case string:
		return x
	case map[string]any, []any:
		if raw, err := json.Marshal(x); err == nil {
			return string(raw)
		}
	}
	return v.String()
}

var (
	reExportDefaultFn = regexp.MustCompile(`(?m)^([ \t]*)export[ \t]+default[ \t]+function([ \t]+[A-Za-z_$][A-Za-z0-9_$]*)?[ \t]*\(`)
	reExportNamedFn   = regexp.MustCompile(`(?m)^([ \t]*)export[ \t]+function[ \t]+([A-Za-z_$][A-Za-z0-9_$]*)[ \t]*\(`)
	reExportVar       = regexp.MustCompile(`(?m)^([ \t]*)export[ \t]+(const|let|var)[ \t]+([A-Za-z_$][A-Za-z0-9_$]*)`)
)

// normalizeModuleExports translates common ES module export declarations
// (`export function process(exchange) {}`, `export default function ...`,
// `export const foo = ...`) into CommonJS assignments compatible with goja,
// allowing developers to write standard ESM files testable with `node --test` / `vitest`.
func normalizeModuleExports(src string) string {
	var exportedNames []string

	out := reExportDefaultFn.ReplaceAllString(src, "${1}module.exports.default = function${2}(")

	out = reExportNamedFn.ReplaceAllStringFunc(out, func(match string) string {
		sub := reExportNamedFn.FindStringSubmatch(match)
		if len(sub) >= 3 {
			exportedNames = append(exportedNames, sub[2])
			return sub[1] + "function " + sub[2] + "("
		}
		return match
	})

	out = reExportVar.ReplaceAllStringFunc(out, func(match string) string {
		sub := reExportVar.FindStringSubmatch(match)
		if len(sub) >= 4 {
			exportedNames = append(exportedNames, sub[3])
			return sub[1] + sub[2] + " " + sub[3]
		}
		return match
	})

	// Also allow bare `function process(...)` declarations to be picked up cleanly
	// inside the module wrapper without needing `export` or `module.exports`.
	if len(exportedNames) > 0 {
		var sb strings.Builder
		sb.WriteString(out)
		sb.WriteByte('\n')
		for _, n := range exportedNames {
			sb.WriteString("module.exports.")
			sb.WriteString(n)
			sb.WriteString(" = ")
			sb.WriteString(n)
			sb.WriteString(";\n")
		}
		out = sb.String()
	} else if strings.Contains(out, "function process") && !strings.Contains(out, "module.exports") {
		out += "\nif (typeof process === 'function') { module.exports.process = process; }\n"
	}

	return out
}
