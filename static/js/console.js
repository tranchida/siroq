(function () {
  "use strict";

  // Managed SSE wrapper that prevents HTTP/1.1 6-connection pool exhaustion in browsers:
  //  - Closes underlying EventSource immediately on pagehide/beforeunload (no bfcache/nav leaks).
  //  - Pauses EventSource when tab is hidden (visibilitychange) and resumes when visible.
  //  - Shares a single EventSource across all open tabs via BroadcastChannel + navigator.locks
  //    (when available), broadcasting received SSE HTML fragments to follower tabs.
  function createManagedEventSource(url) {
    var listeners = new Map(); // eventName -> Set<fn>
    var lastEvents = Object.create(null);
    var realES = null;
    var boundEvents = new Set();
    var isClosed = false;
    var isLeader = false;
    var lockAbort = null;
    var releaseLeader = null;
    var channel = null;
    var reconnectTimer = null;

    var useCrossTab =
      typeof BroadcastChannel === "function" &&
      typeof navigator !== "undefined" &&
      navigator.locks &&
      typeof navigator.locks.request === "function";

    var proxy = {
      url: url,
      withCredentials: true,
      readyState: 0, // CONNECTING
      onopen: null,
      onerror: null,
      onmessage: null,

      addEventListener: function (type, fn) {
        if (typeof fn !== "function") return;
        var set = listeners.get(type);
        if (!set) {
          set = new Set();
          listeners.set(type, set);
        }
        set.add(fn);
        if (realES) {
          bindRealEvent(type);
        }
        if (Object.prototype.hasOwnProperty.call(lastEvents, type)) {
          var cached = lastEvents[type];
          window.setTimeout(function () {
            if (!isClosed && listeners.has(type) && listeners.get(type).has(fn)) {
              dispatchToFn(fn, type, cached);
            }
          }, 0);
        }
      },

      removeEventListener: function (type, fn) {
        var set = listeners.get(type);
        if (!set) return;
        set.delete(fn);
        if (set.size === 0) {
          listeners.delete(type);
        }
      },

      close: function () {
        if (isClosed) return;
        isClosed = true;
        proxy.readyState = 2; // CLOSED
        teardownConnection();
        if (channel) {
          try {
            channel.close();
          } catch (_) {}
          channel = null;
        }
        document.removeEventListener("visibilitychange", onVisibilityChange);
        window.removeEventListener("pagehide", onPageHide);
        window.removeEventListener("beforeunload", onPageHide);
        window.removeEventListener("pageshow", onPageShow);
      },
    };

    function dispatchToFn(fn, type, data) {
      try {
        fn(new MessageEvent(type, { data: data }));
      } catch (err) {
        if (typeof console !== "undefined" && console.error) {
          console.error("siroq SSE listener error:", err);
        }
      }
    }

    function dispatchLocal(type, data) {
      if (isClosed) return;
      lastEvents[type] = data;
      var set = listeners.get(type);
      if (set) {
        set.forEach(function (fn) {
          dispatchToFn(fn, type, data);
        });
      }
      if (type === "message" && typeof proxy.onmessage === "function") {
        dispatchToFn(proxy.onmessage, type, data);
      }
    }

    function broadcast(msg) {
      if (!channel) return;
      try {
        channel.postMessage(msg);
      } catch (_) {}
    }

    function bindRealEvent(type) {
      if (!realES || boundEvents.has(type)) return;
      boundEvents.add(type);
      realES.addEventListener(type, function (ev) {
        if (isClosed) return;
        var data = ev && typeof ev.data === "string" ? ev.data : "";
        dispatchLocal(type, data);
        broadcast({ type: "event", event: type, data: data });
      });
    }

    function closeRealES() {
      if (reconnectTimer) {
        window.clearTimeout(reconnectTimer);
        reconnectTimer = null;
      }
      if (realES) {
        try {
          realES.onopen = null;
          realES.onerror = null;
          realES.close();
        } catch (_) {}
        realES = null;
      }
      boundEvents.clear();
    }

    function releaseLock() {
      isLeader = false;
      if (lockAbort) {
        try {
          lockAbort.abort();
        } catch (_) {}
        lockAbort = null;
      }
      if (releaseLeader) {
        var rel = releaseLeader;
        releaseLeader = null;
        rel();
      }
    }

    function teardownConnection() {
      closeRealES();
      releaseLock();
    }

    function openRealES() {
      if (isClosed || document.visibilityState === "hidden") return;
      closeRealES();
      proxy.readyState = 0; // CONNECTING
      var es = new EventSource(url, { withCredentials: true });
      realES = es;

      es.onopen = function (ev) {
        if (realES !== es || isClosed) return;
        proxy.readyState = 1; // OPEN
        broadcast({ type: "open" });
        if (typeof proxy.onopen === "function") {
          proxy.onopen(ev);
        }
      };

      es.onerror = function (ev) {
        if (realES !== es || isClosed) return;
        if (es.readyState === EventSource.CLOSED) {
          closeRealES();
          if (document.visibilityState !== "hidden" && !isClosed) {
            proxy.readyState = 0;
            reconnectTimer = window.setTimeout(function () {
              reconnectTimer = null;
              if (!isClosed && document.visibilityState !== "hidden") {
                if (useCrossTab) {
                  if (isLeader) openRealES();
                } else {
                  openRealES();
                }
              }
            }, 2000);
          }
        }
      };

      // Always bind known Siroq dashboard SSE events plus any registered listeners.
      [
        "dashboard-kpis",
        "dashboard-engines",
        "dashboard-streams",
        "dashboard-audit",
        "sse-heartbeat",
        "message",
      ].forEach(bindRealEvent);
      listeners.forEach(function (_set, type) {
        bindRealEvent(type);
      });
    }

    function startActive() {
      if (isClosed || document.visibilityState === "hidden") return;

      if (!useCrossTab) {
        if (!realES) {
          openRealES();
        }
        return;
      }

      broadcast({ type: "request-snapshot" });

      if (isLeader || lockAbort) return;
      var ctrl = typeof AbortController === "function" ? new AbortController() : null;
      lockAbort = ctrl;
      var lockOpts = ctrl ? { signal: ctrl.signal } : {};

      navigator.locks
        .request("siroq-sse-leader:" + url, lockOpts, function () {
          if (lockAbort === ctrl) {
            lockAbort = null;
          }
          if (isClosed || document.visibilityState === "hidden") {
            return;
          }
          isLeader = true;
          openRealES();
          return new Promise(function (resolve) {
            releaseLeader = resolve;
          });
        })
        .catch(function (err) {
          if (lockAbort === ctrl) {
            lockAbort = null;
          }
          // Ignore AbortError when tab hides or closes before acquiring lock.
          if (err && err.name === "AbortError") return;
          // Fallback to direct connection if Locks API fails unexpectedly.
          if (!isClosed && document.visibilityState !== "hidden" && !realES) {
            openRealES();
          }
        });
    }

    if (useCrossTab) {
      try {
        channel = new BroadcastChannel("siroq-sse-bus:" + url);
        channel.onmessage = function (ev) {
          if (isClosed || !ev || !ev.data) return;
          var msg = ev.data;
          if (msg.type === "event" && typeof msg.event === "string") {
            proxy.readyState = 1;
            dispatchLocal(msg.event, msg.data);
          } else if (msg.type === "open") {
            if (proxy.readyState !== 1) {
              proxy.readyState = 1;
              if (typeof proxy.onopen === "function") {
                proxy.onopen(new Event("open"));
              }
            }
          } else if (msg.type === "request-snapshot" && isLeader) {
            Object.keys(lastEvents).forEach(function (evName) {
              broadcast({ type: "event", event: evName, data: lastEvents[evName] });
            });
          }
        };
      } catch (_) {
        useCrossTab = false;
        channel = null;
      }
    }

    function onVisibilityChange() {
      if (isClosed) return;
      if (document.visibilityState === "hidden") {
        teardownConnection();
      } else {
        startActive();
      }
    }

    function onPageHide() {
      teardownConnection();
    }

    function onPageShow(ev) {
      if (isClosed) return;
      if (ev && ev.persisted && document.visibilityState !== "hidden") {
        startActive();
      }
    }

    document.addEventListener("visibilitychange", onVisibilityChange);
    window.addEventListener("pagehide", onPageHide);
    window.addEventListener("beforeunload", onPageHide);
    window.addEventListener("pageshow", onPageShow);

    startActive();
    return proxy;
  }

  if (window.htmx) {
    window.htmx.createEventSource = createManagedEventSource;
  }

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

  // Skip background HTMX periodic polling (e.g. "every 5s") while the tab is hidden.
  document.body.addEventListener("htmx:beforeRequest", function (evt) {
    if (document.visibilityState !== "hidden") return;
    var elt = evt.detail && evt.detail.elt;
    if (!elt || typeof elt.getAttribute !== "function") return;
    var trig = elt.getAttribute("hx-trigger") || "";
    if (trig.indexOf("every ") !== -1) {
      evt.preventDefault();
    }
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
