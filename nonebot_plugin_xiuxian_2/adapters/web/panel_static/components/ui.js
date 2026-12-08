/**
 * Shared frontend UI components for Xiuxian Web console.
 * - No new/changed backend APIs; only progressive enhancement of existing DOM.
 * - Hooks: DOMContentLoaded + custom event `xiuxian:page-load` (SPA navigations).
 */
(function () {
  "use strict";

  const BP = { sm: 640, md: 768, lg: 900, xl: 1280 };

  function mq(max) {
    return window.matchMedia(`(max-width: ${max}px)`).matches;
  }

  function isMobile() {
    return mq(BP.md);
  }

  function isDrawerMode() {
    return mq(BP.lg);
  }

  /* ---------- Sidebar helpers (works with base.html classes) ---------- */
  function setSidebarOpen(open) {
    if (open) window.XiuxianWeb?.openSidebar();
    else window.XiuxianWeb?.closeSidebar();
  }

  function closeSidebar() {
    setSidebarOpen(false);
  }

  function openSidebar() {
    setSidebarOpen(true);
  }

  /* ---------- Responsive tables: table → cards on mobile ---------- */
  function textOf(el) {
    return (el && (el.textContent || "").trim()) || "";
  }

  function enhanceTable(table) {
    if (!table) return;
    const headCells = Array.from(table.querySelectorAll("thead th")).map(textOf);
    if (!headCells.length) return;
    table.classList.add("ui-responsive-table");
    // Keep the original controls and their listeners in both layouts.
    table.querySelectorAll("tbody tr").forEach((tr) => {
      const cells = Array.from(tr.querySelectorAll(":scope > td"));
      let primary = 0;
      cells.forEach((td, i) => {
        td.dataset.label = headCells[i] || "";
        const control = td.querySelector("a, button, input, select, textarea");
        td.classList.toggle("ui-cell-control", !!control);
        td.classList.toggle("ui-cell-detail", !control && (td.hasAttribute("data-summary") ? td.dataset.summary !== "true" : ++primary > 3));
      });
      if (!tr.querySelector(".ui-cell-detail") || tr.querySelector(".ui-row-toggle")) return;
      const toggleCell = document.createElement("td");
      toggleCell.className = "ui-row-toggle-cell";
      const toggle = document.createElement("button");
      toggle.type = "button";
      toggle.className = "btn btn-secondary btn-sm ui-row-toggle";
      const sync = () => {
        const expanded = tr.classList.contains("ui-row-expanded");
        toggle.innerHTML = `<i class="fas fa-chevron-${expanded ? 'up' : 'down'}" aria-hidden="true"></i> ${expanded ? '收起详情' : '展开详情'}`;
        toggle.setAttribute("aria-expanded", String(expanded));
      };
      toggle.addEventListener("click", () => { tr.classList.toggle("ui-row-expanded"); sync(); });
      sync();
      toggleCell.append(toggle);
      tr.append(toggleCell);
    });
  }

  function enhanceAllTables(root) {
    const scope = root || document;
    scope.querySelectorAll(".table-scroll table, table.js-responsive-table").forEach(enhanceTable);
  }

  /* ---------- Collapsible filters ---------- */
  function enhanceFilters(root) {
    const scope = root || document;
    scope.querySelectorAll(".ui-filter-bar[data-collapsible='true']").forEach((bar) => {
      if (bar.dataset.uiFilterReady === "1") return;
      let fields = bar.querySelector(".ui-filter-fields");
      if (!fields) {
        // wrap existing children except toggle
        fields = document.createElement("div");
        fields.className = "ui-filter-fields";
        Array.from(bar.children).forEach((ch) => {
          if (!ch.classList.contains("ui-filter-toggle")) fields.appendChild(ch);
        });
        bar.appendChild(fields);
      }
      let toggle = bar.querySelector(".ui-filter-toggle");
      if (!toggle) {
        toggle = document.createElement("button");
        toggle.type = "button";
        toggle.className = "btn btn-secondary ui-filter-toggle";
        toggle.innerHTML = '<i class="fas fa-filter"></i> <span>筛选</span>';
        bar.insertBefore(toggle, bar.firstChild);
      }
      const label = toggle.querySelector("span") || toggle;
      const sync = () => {
        const open = bar.classList.contains("is-open");
        if (label.tagName === "SPAN") label.textContent = open ? "收起筛选" : "筛选";
        toggle.setAttribute("aria-expanded", open ? "true" : "false");
      };
      toggle.addEventListener("click", () => {
        bar.classList.toggle("is-open");
        sync();
      });
      // auto-open if any field has non-empty value
      const hasValue = Array.from(fields.querySelectorAll("input,select,textarea")).some((el) => {
        if (el.type === "checkbox" || el.type === "radio") return el.checked;
        return String(el.value || "").trim() !== "";
      });
      if (hasValue) bar.classList.add("is-open");
      sync();
      bar.dataset.uiFilterReady = "1";
    });

    // Auto-mark search-form as collapsible filter on mobile density pages
    scope.querySelectorAll("form.search-form").forEach((form) => {
      form.classList.add("ui-filter-bar");
      // don't force collapsible wrapper if already many controls — layout CSS handles stack
    });
  }

  /* ---------- Messages: list/chat pane class for mobile ---------- */
  let messageObserver = null;
  function cleanupPage() {
    messageObserver?.disconnect();
    messageObserver = null;
    hideActionSheet();
    document.body.classList.remove("ui-msg-chat-open");
  }

  function enhanceMessages() {
    if (!document.body.classList.contains("messages-layout")) {
      document.body.classList.remove("ui-msg-chat-open");
      return;
    }
    const shell = document.getElementById("qqShell") || document.querySelector(".qq-shell");
    if (!shell) return;

    const syncChatOpen = () => {
      // Prefer existing messages.html class: mobile-chat-open
      let open = false;
      if (isMobile()) {
        if (
          shell.classList.contains("mobile-chat-open") ||
          shell.classList.contains("chat-open") ||
          shell.classList.contains("show-chat") ||
          document.body.classList.contains("chat-open")
        ) {
          open = true;
        }
      }
      document.body.classList.toggle("ui-msg-chat-open", open);
    };

    messageObserver?.disconnect();
    messageObserver = new MutationObserver(syncChatOpen);
    messageObserver.observe(shell, {
      attributes: true,
      attributeFilter: ["class", "data-chat-open"],
    });
    syncChatOpen();
  }

  /* ---------- Action sheet API ---------- */
  let sheetEl = null;
  function ensureSheet() {
    if (sheetEl && document.body.contains(sheetEl)) return sheetEl;
    sheetEl = document.createElement("div");
    sheetEl.className = "ui-action-sheet";
    sheetEl.innerHTML =
      '<div class="ui-action-sheet-panel" role="dialog" aria-modal="true">' +
      '<div class="ui-action-sheet-title"></div>' +
      '<div class="ui-action-sheet-actions"></div>' +
      "</div>";
    sheetEl.addEventListener("click", (e) => {
      if (e.target === sheetEl) hideActionSheet();
    });
    document.body.appendChild(sheetEl);
    return sheetEl;
  }

  function showActionSheet({ title = "操作", actions = [] } = {}) {
    const el = ensureSheet();
    el.querySelector(".ui-action-sheet-title").textContent = title;
    const box = el.querySelector(".ui-action-sheet-actions");
    box.innerHTML = "";
    actions.forEach((act) => {
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "ui-action-sheet-btn" + (act.danger ? " is-danger" : "") + (act.cancel ? " is-cancel" : "");
      btn.textContent = act.label || "操作";
      btn.addEventListener("click", async () => {
        hideActionSheet();
        if (typeof act.onClick === "function") await act.onClick();
      });
      box.appendChild(btn);
    });
    // default cancel
    if (!actions.some((a) => a.cancel)) {
      const cancel = document.createElement("button");
      cancel.type = "button";
      cancel.className = "ui-action-sheet-btn is-cancel";
      cancel.textContent = "取消";
      cancel.addEventListener("click", hideActionSheet);
      box.appendChild(cancel);
    }
    el.classList.add("is-open");
  }

  function hideActionSheet() {
    if (sheetEl) sheetEl.classList.remove("is-open");
  }

  /* ---------- Page init ---------- */
  function initPage(root) {
    enhanceAllTables(root || document);
    enhanceFilters(root || document);
    enhanceMessages();
    // keep drawer closed after SPA page swap on small screens
    if (isDrawerMode()) closeSidebar();
  }

  function boot() {
    // Expose on XiuxianWeb without breaking existing API surface
    const api = {
      breakpoints: BP,
      isMobile,
      isDrawerMode,
      openSidebar,
      closeSidebar,
      setSidebarOpen,
      enhanceAllTables,
      enhanceFilters,
      showActionSheet,
      hideActionSheet,
      initPage,
    };
    window.XiuxianUI = api;
    if (window.XiuxianWeb) {
      Object.assign(window.XiuxianWeb, {
        ui: api,
      });
    }

    // Patch closeSidebar used by base if present after load
    document.addEventListener("xiuxian:page-load", () => {
      const main = document.querySelector("main.container");
      initPage(main || document);
    });
    document.addEventListener("xiuxian:page-unload", cleanupPage);
    window.addEventListener("pagehide", cleanupPage);

    if (document.readyState === "loading") {
      document.addEventListener("DOMContentLoaded", () => initPage(document));
    } else {
      initPage(document);
    }

    // Resize: re-sync messages class; tables already dual-rendered
    let resizeTimer = null;
    window.addEventListener("resize", () => {
      clearTimeout(resizeTimer);
      resizeTimer = setTimeout(() => {
        if (!isDrawerMode()) closeSidebar();
        enhanceMessages();
      }, 120);
    });
  }

  boot();
})();
