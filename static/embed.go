package static

import "embed"

// FS embeds all precompiled CSS, vendored JS libraries (HTMX 2, HTMX SSE,
// Alpine.js, Panzoom, CodeMirror 6 YAML), and Siroq console island glue
// directly into the single Go binary (zero Node.js dependency at go build time).
//
//go:embed css/app.css css/theme.css js/*.js vendor/*.js
var FS embed.FS
