package ui

import (
	"fmt"
	"html"
	"net/url"
	"sort"
	"strings"

	yamldsl "github.com/tranchida/gocamel/dsl/yaml"
)

// GraphNodeDetail describes a clickable node in the rendered route topology SVG.
type GraphNodeDetail struct {
	ID         string
	RouteID    string
	Kind       string
	Label      string
	Subtitle   string
	URI        string
	Scheme     string
	Ref        string
	Expression string
	Attributes map[string]string
	Line       int
	Column     int
}

// RenderedRouteGraph holds the generated SVG markup and lookup table for a single route.
type RenderedRouteGraph struct {
	RouteID     string
	Description string
	FromURI     string
	SVG         string
	Width       int
	Height      int
	Nodes       map[string]GraphNodeDetail
}

const (
	nodeW    = 196
	nodeH    = 62
	gapX     = 52
	gapY     = 24
	padX     = 28
	padY     = 28
	branchPd = 14
)

type svgBuilder struct {
	mediation string
	routeID   string
	nodes     map[string]GraphNodeDetail
	elems     strings.Builder
	edges     strings.Builder
	maxX      int
	maxY      int
}

// RenderRouteGraph renders a secret-free yamldsl.RouteSpec into an interactive
// read-only SVG topology with clickable HTMX nodes and panzoom compatibility.
func RenderRouteGraph(mediationName string, routeIdx int, spec *yamldsl.RouteSpec) RenderedRouteGraph {
	if spec == nil {
		return RenderedRouteGraph{}
	}
	routeID := spec.ID
	if routeID == "" {
		routeID = fmt.Sprintf("route-%d", routeIdx+1)
	}

	b := &svgBuilder{
		mediation: mediationName,
		routeID:   routeID,
		nodes:     make(map[string]GraphNodeDetail),
	}

	// 1. Render ingress "from" node.
	fromID := fmt.Sprintf("from-%d", routeIdx)
	fromScheme := spec.From.Scheme
	if fromScheme == "" {
		fromScheme, _, _ = strings.Cut(spec.From.URI, ":")
	}
	fromDetail := GraphNodeDetail{
		ID:         fromID,
		RouteID:    routeID,
		Kind:       "from",
		Label:      "From " + nonEmpty(fromScheme, "endpoint"),
		Subtitle:   truncateMiddle(spec.From.URI, 28),
		URI:        spec.From.URI,
		Scheme:     fromScheme,
		Attributes: spec.From.Parameters,
		Line:       spec.From.Line,
		Column:     spec.From.Column,
	}
	fromX, fromY := padX, padY
	b.drawNode(fromDetail, fromX, fromY)

	// 2. Render pipeline steps to the right of "from".
	prevAnchorX := fromX + nodeW
	prevAnchorY := fromY + nodeH/2
	curX := fromX + nodeW + gapX
	topY := padY

	if len(spec.Steps) > 0 {
		endX, endY, _ := b.layoutSteps(spec.Steps, curX, topY, prevAnchorX, prevAnchorY, "")
		_ = endX
		_ = endY
	}

	// 3. Render optional route-level ErrorHandler / DeadLetterChannel below "from".
	if spec.ErrorHandler != nil {
		eh := spec.ErrorHandler
		ehY := max(b.maxY+gapY+10, fromY+nodeH+gapY+18)
		ehX := fromX + 48
		ehID := fmt.Sprintf("errorhandler-%d", routeIdx)
		attrs := map[string]string{
			"kind":    eh.Kind,
			"handled": fmt.Sprintf("%v", eh.Handled),
		}
		if eh.MaxRedeliveries != nil {
			attrs["maxRedeliveries"] = fmt.Sprintf("%d", *eh.MaxRedeliveries)
		}
		if eh.RedeliveryDelay != "" {
			attrs["redeliveryDelay"] = eh.RedeliveryDelay
		}
		ehDetail := GraphNodeDetail{
			ID:         ehID,
			RouteID:    routeID,
			Kind:       "errorHandler",
			Label:      nonEmpty(eh.Kind, "deadLetterChannel"),
			Subtitle:   truncateMiddle(eh.DeadLetterURI, 28),
			URI:        eh.DeadLetterURI,
			Scheme:     eh.DeadLetterScheme,
			Attributes: attrs,
			Line:       eh.Line,
			Column:     eh.Column,
		}
		b.drawNode(ehDetail, ehX, ehY)
		b.drawDashedErrorEdge(fromX+nodeW/2, fromY+nodeH, ehX, ehY+nodeH/2, "on error")
	}

	// 4. Render optional route-level onException clauses below "from" / errorHandler.
	for oeIdx, oe := range spec.OnExceptions {
		oeY := max(b.maxY+gapY+10, fromY+nodeH+gapY+18)
		oeX := fromX + 48
		oeID := fmt.Sprintf("onexception-%d-%d", routeIdx, oeIdx)
		label := "onException *"
		if len(oe.Exceptions) > 0 {
			label = "onException " + strings.Join(oe.Exceptions, ", ")
		}
		attrs := map[string]string{
			"handled":   fmt.Sprintf("%v", oe.Handled),
			"continued": fmt.Sprintf("%v", oe.Continued),
		}
		if oe.MaxRedeliveries != nil {
			attrs["maxRedeliveries"] = fmt.Sprintf("%d", *oe.MaxRedeliveries)
		}
		if oe.RedeliveryDelay != "" {
			attrs["redeliveryDelay"] = oe.RedeliveryDelay
		}
		oeDetail := GraphNodeDetail{
			ID:         oeID,
			RouteID:    routeID,
			Kind:       "onException",
			Label:      truncateMiddle(label, 24),
			Subtitle:   strings.Join(oe.Exceptions, ", "),
			Attributes: attrs,
			Line:       oe.Line,
			Column:     oe.Column,
		}
		b.drawNode(oeDetail, oeX, oeY)
		b.drawDashedErrorEdge(fromX+nodeW/2, fromY+nodeH, oeX, oeY+nodeH/2, "onException")
		if len(oe.Steps) > 0 {
			_, _, _ = b.layoutSteps(oe.Steps, oeX+nodeW+gapX, oeY, oeX+nodeW, oeY+nodeH/2, "")
		}
	}

	width := max(b.maxX+padX+16, 420)
	height := max(b.maxY+padY+16, 140)

	var svg strings.Builder
	fmt.Fprintf(&svg,
		`<svg xmlns="http://www.w3.org/2000/svg" width="%d" height="%d" viewBox="0 0 %d %d" class="block select-none" role="img" aria-label="Graphe de la route %s">`,
		width, height, width, height, html.EscapeString(routeID),
	)
	svg.WriteString(`<defs>`)
	svg.WriteString(`<marker id="siroq-arrow" viewBox="0 0 10 10" refX="8.5" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse"><path d="M 1 1.5 L 9 5 L 1 8.5 z" fill="#8C99A8"/></marker>`)
	svg.WriteString(`<marker id="siroq-arrow-err" viewBox="0 0 10 10" refX="8.5" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse"><path d="M 1 1.5 L 9 5 L 1 8.5 z" fill="#B42318"/></marker>`)
	svg.WriteString(`</defs>`)
	svg.WriteString(b.edges.String())
	svg.WriteString(b.elems.String())
	svg.WriteString(`</svg>`)

	return RenderedRouteGraph{
		RouteID:     routeID,
		Description: spec.Description,
		FromURI:     spec.From.URI,
		SVG:         svg.String(),
		Width:       width,
		Height:      height,
		Nodes:       b.nodes,
	}
}

func (b *svgBuilder) layoutSteps(
	steps []*yamldsl.StepNode,
	startX, startY int,
	inX, inY int,
	firstEdgeLabel string,
) (outX, outY, bottomY int) {
	curX := startX
	curInX, curInY := inX, inY
	edgeLabel := firstEdgeLabel
	bottomY = startY + nodeH

	for _, step := range steps {
		if step == nil {
			continue
		}
		detail := stepToDetail(b.routeID, step)
		stepY := startY
		b.drawNode(detail, curX, stepY)
		b.drawEdge(curInX, curInY, curX, stepY+nodeH/2, edgeLabel)
		edgeLabel = ""

		stepRight := curX + nodeW
		stepMidY := stepY + nodeH/2
		stepBottom := stepY + nodeH

		if len(step.Branches) > 0 {
			// Fan out into vertical branch lanes to the right of this control node.
			branchStartX := stepRight + gapX + 18
			laneY := stepY
			maxBranchRight := stepRight
			for _, br := range step.Branches {
				if br == nil {
					continue
				}
				brLabel := br.Kind
				if br.Expression != nil && br.Expression.Text != "" {
					brLabel = fmt.Sprintf("%s: %s", br.Kind, truncateMiddle(br.Expression.Text, 22))
				} else if len(br.Exceptions) > 0 {
					brLabel = fmt.Sprintf("%s (%s)", br.Kind, truncateMiddle(strings.Join(br.Exceptions, ","), 18))
				}
				if len(br.Steps) == 0 {
					emptyDetail := GraphNodeDetail{
						ID:       br.ID,
						RouteID:  b.routeID,
						Kind:     br.Kind,
						Label:    br.Kind,
						Subtitle: "(vide)",
						Line:     br.Line,
						Column:   br.Column,
					}
					b.drawNode(emptyDetail, branchStartX, laneY)
					b.drawEdge(stepRight, stepMidY, branchStartX, laneY+nodeH/2, brLabel)
					if branchStartX+nodeW > maxBranchRight {
						maxBranchRight = branchStartX + nodeW
					}
					laneY += nodeH + gapY
				} else {
					bOutX, _, bBottom := b.layoutSteps(br.Steps, branchStartX, laneY, stepRight, stepMidY, brLabel)
					if bOutX > maxBranchRight {
						maxBranchRight = bOutX
					}
					laneY = bBottom + gapY
				}
			}
			// Draw subtle dashed container around branches.
			boxH := max(laneY-gapY-stepY+branchPd*2, nodeH+branchPd*2)
			boxW := maxBranchRight - branchStartX + branchPd*2
			if boxW > 0 {
				fmt.Fprintf(&b.edges,
					`<rect x="%d" y="%d" width="%d" height="%d" rx="6" fill="none" stroke="#CBD5E1" stroke-dasharray="4 3" stroke-width="1"/>`,
					branchStartX-branchPd, stepY-branchPd, boxW, boxH,
				)
			}
			curInX = maxBranchRight
			curInY = stepMidY
			curX = maxBranchRight + gapX
			if laneY-gapY > stepBottom {
				stepBottom = laneY - gapY
			}
		} else if len(step.Steps) > 0 {
			// Nested pipeline (e.g. filter, split, aggregate).
			nestedStartX := stepRight + gapX
			nOutX, nOutY, nBottom := b.layoutSteps(step.Steps, nestedStartX, stepY, stepRight, stepMidY, "nested")
			curInX = nOutX
			curInY = nOutY
			curX = nOutX + gapX
			if nBottom > stepBottom {
				stepBottom = nBottom
			}
		} else {
			curInX = stepRight
			curInY = stepMidY
			curX = stepRight + gapX
		}

		if stepBottom > bottomY {
			bottomY = stepBottom
		}
	}
	return curInX, curInY, bottomY
}

func (b *svgBuilder) drawNode(d GraphNodeDetail, x, y int) {
	b.nodes[d.ID] = d
	if x+nodeW > b.maxX {
		b.maxX = x + nodeW
	}
	if y+nodeH > b.maxY {
		b.maxY = y + nodeH
	}

	accent, badgeBg, badgeText := nodeStyle(d.Kind)
	nodeURL := fmt.Sprintf("/ui/mediations/%s/node?route=%s&node=%s",
		url.PathEscape(b.mediation),
		url.QueryEscape(b.routeID),
		url.QueryEscape(d.ID),
	)

	fmt.Fprintf(&b.elems,
		`<g class="siroq-graph-node" role="button" tabindex="0" hx-get="%s" hx-target="#inspector-drawer-body" hx-swap="innerHTML" onclick="window.dispatchEvent(new CustomEvent('siroq-open-drawer', {detail: {title: '%s'}}))">`,
		html.EscapeString(nodeURL),
		html.EscapeString(jsEscapeSingle(d.Label)),
	)
	// Base card rectangle with 1px structural border
	fmt.Fprintf(&b.elems,
		`<rect class="node-box" x="%d" y="%d" width="%d" height="%d" rx="5" fill="#FFFFFF" stroke="#C8D1DC" stroke-width="1.25"/>`,
		x, y, nodeW, nodeH,
	)
	// Left color indicator bar
	fmt.Fprintf(&b.elems,
		`<rect x="%d" y="%d" width="4" height="%d" rx="2" fill="%s"/>`,
		x, y, nodeH, accent,
	)
	// Kind pill
	kindLabel := truncateMiddle(d.Kind, 18)
	pillW := min(max(len(kindLabel)*6+14, 42), 116)
	fmt.Fprintf(&b.elems,
		`<rect class="node-pill-bg" x="%d" y="%d" width="%d" height="17" rx="3" fill="%s"/>`,
		x+12, y+8, pillW, badgeBg,
	)
	fmt.Fprintf(&b.elems,
		`<text class="node-pill-text" x="%d" y="%d" font-size="10" font-weight="600" fill="%s" font-family="IBM Plex Mono, monospace">%s</text>`,
		x+18, y+20, badgeText, html.EscapeString(kindLabel),
	)
	// Primary label
	fmt.Fprintf(&b.elems,
		`<text class="node-title" x="%d" y="%d" font-size="12" font-weight="600" fill="#12171D" font-family="IBM Plex Sans, sans-serif">%s</text>`,
		x+12, y+40, html.EscapeString(truncateMiddle(d.Label, 24)),
	)
	// Subtitle (URI / expression / ref)
	if d.Subtitle != "" {
		fmt.Fprintf(&b.elems,
			`<text class="node-subtitle" x="%d" y="%d" font-size="10.5" fill="#576371" font-family="IBM Plex Mono, monospace">%s</text>`,
			x+12, y+54, html.EscapeString(truncateMiddle(d.Subtitle, 26)),
		)
	}
	b.elems.WriteString(`</g>`)
}

func (b *svgBuilder) drawEdge(x1, y1, x2, y2 int, label string) {
	midX := (x1 + x2) / 2
	fmt.Fprintf(&b.edges,
		`<path class="siroq-edge" d="M %d %d C %d %d, %d %d, %d %d" fill="none" stroke="#8C99A8" stroke-width="1.5" marker-end="url(#siroq-arrow)"/>`,
		x1, y1, midX, y1, midX, y2, x2-2, y2,
	)
	if label != "" {
		lblX := x1 + (x2-x1)/2
		lblY := min(y1, y2) - 5
		if y2 > y1 {
			lblY = y2 - 6
		}
		fmt.Fprintf(&b.edges,
			`<text class="siroq-edge-label" x="%d" y="%d" text-anchor="middle" font-size="9.5" fill="#576371" font-family="IBM Plex Mono, monospace">%s</text>`,
			lblX, lblY, html.EscapeString(truncateMiddle(label, 24)),
		)
	}
}

func (b *svgBuilder) drawDashedErrorEdge(x1, y1, x2, y2 int, label string) {
	fmt.Fprintf(&b.edges,
		`<path d="M %d %d L %d %d L %d %d" fill="none" stroke="#B42318" stroke-width="1.4" stroke-dasharray="4 3" marker-end="url(#siroq-arrow-err)"/>`,
		x1, y1, x1, y2, x2-2, y2,
	)
	if label != "" {
		fmt.Fprintf(&b.edges,
			`<text x="%d" y="%d" font-size="10" fill="#B42318" font-family="IBM Plex Mono, monospace">%s</text>`,
			x1+8, (y1+y2)/2+3, html.EscapeString(label),
		)
	}
}

func stepToDetail(routeID string, step *yamldsl.StepNode) GraphNodeDetail {
	d := GraphNodeDetail{
		ID:         step.ID,
		RouteID:    routeID,
		Kind:       step.Kind,
		Label:      nonEmpty(step.Label, step.Kind),
		URI:        step.URI,
		Scheme:     step.Scheme,
		Ref:        step.Ref,
		Attributes: step.Attributes,
		Line:       step.Line,
		Column:     step.Column,
	}
	if step.Expression != nil && step.Expression.Text != "" {
		d.Expression = fmt.Sprintf("%s: %s", step.Expression.Language, step.Expression.Text)
	}
	switch {
	case step.URI != "":
		d.Subtitle = step.URI
	case d.Expression != "":
		d.Subtitle = d.Expression
	case step.Ref != "":
		d.Subtitle = "ref:" + step.Ref
	case len(step.Attributes) > 0:
		keys := make([]string, 0, len(step.Attributes))
		for k := range step.Attributes {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		k := keys[0]
		d.Subtitle = k + "=" + step.Attributes[k]
	}
	return d
}

func nodeStyle(kind string) (accent, badgeBg, badgeText string) {
	switch strings.ToLower(kind) {
	case "from":
		return "#C45A11", "#FDF3EC", "#9E460B"
	case "to", "tod", "wiretap", "enrich", "pollenrich":
		return "#1D4ED8", "#EEF4FF", "#1E40AF"
	case "choice", "when", "otherwise", "filter", "split", "aggregate", "resequence", "multicast", "loadbalance", "dotry", "docatch", "dofinally", "circuitbreaker", "saga":
		return "#6D28D9", "#F5F3FF", "#5B21B6"
	case "errorhandler", "onexception", "onfallback", "compensation", "throwexception", "stop":
		return "#B42318", "#FEF0EE", "#9A1E15"
	case "setbody", "setheader", "removeheader", "marshal", "unmarshal", "convertbodyto", "transform", "claimcheck":
		return "#157347", "#EAF7F0", "#115E3A"
	default:
		return "#475569", "#F1F5F9", "#334155"
	}
}

func truncateMiddle(s string, maxLen int) string {
	r := []rune(strings.TrimSpace(s))
	if len(r) <= maxLen || maxLen < 6 {
		return string(r)
	}
	head := maxLen - 3
	return string(r[:head]) + "..."
}

func nonEmpty(a, b string) string {
	if strings.TrimSpace(a) != "" {
		return a
	}
	return b
}

func jsEscapeSingle(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `'`, `\'`)
	s = strings.ReplaceAll(s, "\n", " ")
	s = strings.ReplaceAll(s, "\r", "")
	return s
}
