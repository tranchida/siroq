(function () {
  "use strict";

  // Mount CodeMirror 6 YAML/JSON/JavaScript editors bound to hidden/synced <textarea> elements.
  function initCodeMirrorEditors(root) {
    if (!window.SiroqEditor || typeof window.SiroqEditor.mount !== "function") {
      return;
    }
    var scope = root || document;
    var hosts = scope.querySelectorAll("[data-cm-target]");
    hosts.forEach(function (host) {
      if (host.dataset.cmMounted === "true") {
        return;
      }
      var targetId = host.getAttribute("data-cm-target");
      var textarea = document.getElementById(targetId);
      if (!textarea) {
        return;
      }
      var mode = host.getAttribute("data-cm-mode") || "yaml";
      var readOnly = host.getAttribute("data-cm-readonly") === "true";

      var view = window.SiroqEditor.mount(host, textarea.value, {
        mode: mode,
        readOnly: readOnly,
        onChange: function (val) {
          textarea.value = val;
          textarea.dispatchEvent(new Event("input", { bubbles: true }));
        },
      });
      host.dataset.cmMounted = "true";
      textarea.classList.add("hidden");
      textarea._siroqCMView = view;
    });
  }

  // Mount Panzoom on read-only SVG route graphs with zoom/reset toolbar bindings.
  function initPanzoomStages(root) {
    if (typeof window.Panzoom !== "function") {
      return;
    }
    var scope = root || document;
    var containers = scope.querySelectorAll("[data-panzoom-stage]");
    containers.forEach(function (stage) {
      if (stage.dataset.pzMounted === "true") {
        return;
      }
      var canvas = stage.querySelector("[data-panzoom-canvas]");
      if (!canvas) {
        return;
      }
      var pz = window.Panzoom(canvas, {
        maxScale: 3.0,
        minScale: 0.35,
        step: 0.15,
        excludeClass: "siroq-graph-node",
      });
      stage.addEventListener("wheel", function (event) {
        if (!event.ctrlKey && !event.metaKey) {
          return;
        }
        event.preventDefault();
        pz.zoomWithWheel(event);
      }, { passive: false });

      stage._siroqPanzoom = pz;
      stage.dataset.pzMounted = "true";

      var controlsId = stage.getAttribute("data-panzoom-controls");
      if (controlsId) {
        var controls = document.getElementById(controlsId);
        if (controls) {
          var zoomIn = controls.querySelector("[data-pz='in']");
          var zoomOut = controls.querySelector("[data-pz='out']");
          var reset = controls.querySelector("[data-pz='reset']");
          if (zoomIn) zoomIn.addEventListener("click", function () { pz.zoomIn(); });
          if (zoomOut) zoomOut.addEventListener("click", function () { pz.zoomOut(); });
          if (reset) reset.addEventListener("click", function () { pz.reset(); });
        }
      }
    });
  }

  // Toast feedback helper triggered via HX-Trigger: {"siroqToast": {"message": "...", "kind": "ok|error"}}
  function showToast(detail) {
    if (!detail || !detail.message) return;
    var container = document.getElementById("siroq-toast-stack");
    if (!container) return;

    var el = document.createElement("div");
    var isErr = detail.kind === "error";
    el.className =
      "pointer-events-auto flex items-center gap-2.5 px-3.5 py-2.5 text-sm rounded border shadow-sm " +
      (isErr
        ? "bg-[#FEF0EE] text-[#B42318] border-[#F6C5C0]"
        : "bg-[#FFFFFF] text-[#12171D] border-[#DCE1E7]");

    var dot = document.createElement("span");
    dot.className = "w-2 h-2 rounded-full shrink-0 " + (isErr ? "bg-[#B42318]" : "bg-[#157347]");
    var text = document.createElement("span");
    text.textContent = detail.message;

    el.appendChild(dot);
    el.appendChild(text);
    container.appendChild(el);

    window.setTimeout(function () {
      el.style.opacity = "0";
      el.style.transition = "opacity 200ms ease";
      window.setTimeout(function () {
        el.remove();
      }, 220);
    }, 3600);
  }

  function hydrate(root) {
    initCodeMirrorEditors(root);
    initPanzoomStages(root);
  }

  document.addEventListener("DOMContentLoaded", function () {
    hydrate(document);
  });

  document.body.addEventListener("htmx:afterSwap", function (evt) {
    hydrate(evt.detail && evt.detail.target ? evt.detail.target : document);
  });

  document.body.addEventListener("siroqToast", function (evt) {
    showToast(evt.detail);
  });

  // Attach CSRF header from siroq_csrf cookie on HTMX state-changing requests.
  document.body.addEventListener("htmx:configRequest", function (evt) {
    var m = document.cookie.match(/(?:^|;\s*)siroq_csrf=([^;]+)/);
    if (m && m[1]) {
      evt.detail.headers["X-Siroq-CSRF"] = decodeURIComponent(m[1]);
    }
  });

  // Expose helper for Alpine components to update a CodeMirror instance programmatically.
  window.siroqSetEditorValue = function (textareaId, text) {
    var ta = document.getElementById(textareaId);
    if (!ta) return;
    ta.value = text || "";
    if (ta._siroqCMView && window.SiroqEditor) {
      window.SiroqEditor.setValue(ta._siroqCMView, text || "");
    }
  };

  window.siroqCopyText = function (text, label) {
    if (!navigator.clipboard) return;
    navigator.clipboard.writeText(text).then(function () {
      showToast({ message: (label || "Copié") + " dans le presse-papiers", kind: "ok" });
    });
  };

  window.siroqToggleTheme = function () {
    var root = document.documentElement;
    var isDark = root.classList.toggle("dark");
    try {
      localStorage.setItem("siroq-theme", isDark ? "dark" : "light");
    } catch (e) {}
  };
})();
