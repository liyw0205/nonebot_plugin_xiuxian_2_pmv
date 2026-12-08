/**
 * Shared frontend UI components for Xiuxian Web console.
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
    openDialogs.forEach((_, dialog) => dialog.close());
    clearToasts();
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

  /* ---------- Dialogs and nonblocking feedback ---------- */
  const openDialogs = new Map();
  const dialogBindings = new WeakSet();
  const toasts = new Map();

  function openDialog(target) {
    const dialog = typeof target === "string" ? document.getElementById(target) : target;
    if (!dialog || dialog.open) return;
    if (!dialogBindings.has(dialog)) {
      let pressedBackdrop = false;
      const outside = event => {
        const rect = dialog.getBoundingClientRect();
        return event.clientX < rect.left || event.clientX > rect.right ||
          event.clientY < rect.top || event.clientY > rect.bottom;
      };
      dialog.addEventListener("pointerdown", event => { pressedBackdrop = event.target === dialog && outside(event); });
      dialog.addEventListener("click", event => {
        if ((event.target === dialog && pressedBackdrop && outside(event)) || event.target.closest("[data-dialog-close]")) dialog.close();
        pressedBackdrop = false;
      });
      dialog.addEventListener("close", () => {
        const invoker = openDialogs.get(dialog);
        openDialogs.delete(dialog);
        document.body.classList.toggle("ui-dialog-open", openDialogs.size > 0);
        if (invoker?.isConnected) invoker.focus({preventScroll: true});
      });
      dialogBindings.add(dialog);
    }
    dialog.returnValue = "cancel";
    openDialogs.set(dialog, document.activeElement);
    dialog.showModal();
    document.body.classList.add("ui-dialog-open");
  }

  function closeDialog(target) {
    const dialog = typeof target === "string" ? document.getElementById(target) : target;
    if (dialog?.open) dialog.close();
  }

  async function confirmAction({title = "确认操作", message = "", confirmText = "确认", danger = false} = {}) {
    if (document.querySelector(".ui-confirm-dialog[open]")) return false;
    const dialog = document.createElement("dialog");
    dialog.className = "ui-dialog ui-confirm-dialog";
    dialog.setAttribute("aria-labelledby", "uiConfirmTitle");
    dialog.setAttribute("aria-describedby", "uiConfirmMessage");
    dialog.innerHTML = '<div class="ui-dialog-header"><h2 id="uiConfirmTitle"></h2>' +
      '<button type="button" class="icon-button" data-dialog-close aria-label="关闭"><i class="fas fa-times" aria-hidden="true"></i></button></div>' +
      '<div class="ui-dialog-body"><p id="uiConfirmMessage" class="ui-confirm-message"></p></div>' +
      '<div class="ui-dialog-footer"><button type="button" class="btn btn-secondary" data-dialog-close autofocus>取消</button>' +
      '<button type="button" class="btn ui-confirm-submit"></button></div>';
    dialog.querySelector("h2").textContent = title;
    dialog.querySelector("p").textContent = message;
    const submit = dialog.querySelector(".ui-confirm-submit");
    submit.classList.add(danger ? "btn-danger" : "btn-primary");
    submit.textContent = confirmText;
    submit.addEventListener("click", () => dialog.close("confirm"));
    document.body.append(dialog);
    const result = new Promise(resolve => dialog.addEventListener("close", () => {
      resolve(dialog.returnValue === "confirm");
      dialog.remove();
    }, {once: true}));
    openDialog(dialog);
    return result;
  }

  function clearToasts() {
    toasts.forEach((timer, el) => { clearTimeout(timer); el.remove(); });
    toasts.clear();
    document.querySelectorAll(".ui-toast-stack").forEach(el => el.remove());
  }

  async function copyText(value) {
    const text = String(value || "");
    if (navigator.clipboard?.writeText && window.isSecureContext) {
      await navigator.clipboard.writeText(text);
      return;
    }
    const invoker = document.activeElement;
    const input = document.createElement("textarea");
    input.value = text;
    input.style.cssText = "position:fixed;opacity:0;pointer-events:none;";
    (Array.from(openDialogs.keys()).at(-1) || document.body).append(input);
    try {
      input.select();
      if (!document.execCommand("copy")) throw new Error("复制失败，请手动选择文本");
    } finally {
      input.remove();
      if (invoker?.isConnected) invoker.focus({preventScroll: true});
    }
  }

  function toast(message, {kind = "info", duration = kind === "error" ? 8000 : 3500} = {}) {
    const parent = Array.from(openDialogs.keys()).at(-1) || document.body;
    let stack = parent.querySelector(":scope > .ui-toast-stack");
    if (!stack) {
      stack = document.createElement("div"); stack.className = "ui-toast-stack"; parent.append(stack);
    }
    const el = document.createElement("div");
    el.className = "ui-toast";
    el.dataset.kind = kind;
    el.setAttribute("role", kind === "error" ? "alert" : "status");
    el.innerHTML = '<i class="fas" aria-hidden="true"></i><span></span>' +
      '<button type="button" aria-label="关闭提示"><i class="fas fa-times" aria-hidden="true"></i></button>';
    el.querySelector(".fas").classList.add(kind === "error" ? "fa-circle-exclamation" : kind === "success" ? "fa-circle-check" : "fa-circle-info");
    el.querySelector("span").textContent = String(message);
    const remove = () => { clearTimeout(toasts.get(el)); toasts.delete(el); el.remove(); if (!stack.children.length) stack.remove(); };
    el.querySelector("button").addEventListener("click", remove);
    stack.append(el);
    toasts.set(el, setTimeout(remove, duration));
    if (toasts.size > 3) {
      const oldest = toasts.keys().next().value;
      oldest.querySelector("button").click();
    }
  }

  /* ---------- In-page navigation ---------- */
  const tabGroups = new WeakMap();

  function enhanceTabs(nav) {
    if (tabGroups.has(nav)) return tabGroups.get(nav);
    const tabs = Array.from(nav.querySelectorAll('[data-ui-tab]'));
    const panels = tabs.map(tab => document.getElementById(tab.dataset.uiTab));
    if (!tabs.length || panels.some(panel => !panel)) return null;
    const storageKey = `xiuxian:tabs:${location.pathname}:${nav.id}`;
    nav.setAttribute('role', 'tablist');
    tabs.forEach((tab, index) => {
      tab.id ||= `${nav.id}-tab-${index}`;
      tab.setAttribute('role', 'tab');
      tab.setAttribute('aria-controls', panels[index].id);
      panels[index].setAttribute('role', 'tabpanel');
      panels[index].setAttribute('aria-labelledby', tab.id);
      panels[index].tabIndex = 0;
    });
    const select = (id, {focus = false, remember = true} = {}) => {
      const selected = panels.findIndex(panel => panel.id === id);
      if (selected < 0) return false;
      const changed = nav.dataset.activePanel !== id;
      tabs.forEach((tab, index) => {
        const active = index === selected;
        tab.setAttribute('aria-selected', String(active));
        tab.tabIndex = active ? 0 : -1;
        tab.classList.toggle('active', active);
        panels[index].hidden = !active;
        panels[index].classList.toggle('active', active);
      });
      nav.dataset.activePanel = id;
      if (remember) {
        try { sessionStorage.setItem(storageKey, id); } catch (_) {}
      }
      if (focus) {
        tabs[selected].focus({preventScroll: true});
        // Reveal only the horizontal tab strip; do not jump the page vertically.
        const strip = nav.getBoundingClientRect();
        const button = tabs[selected].getBoundingClientRect();
        if (button.left < strip.left) nav.scrollLeft += button.left - strip.left;
        if (button.right > strip.right) nav.scrollLeft += button.right - strip.right;
        if (nav.getAttribute('aria-orientation') === 'vertical') {
          if (button.top < strip.top) nav.scrollTop += button.top - strip.top;
          if (button.bottom > strip.bottom) nav.scrollTop += button.bottom - strip.bottom;
        }
      }
      if (changed) nav.dispatchEvent(new CustomEvent('xiuxian:tab-change', {detail: {id}}));
      return true;
    };
    tabGroups.set(nav, select);
    tabs.forEach((tab, index) => {
      tab.addEventListener('click', () => select(panels[index].id));
      tab.addEventListener('keydown', event => {
        let next;
        const vertical = nav.getAttribute('aria-orientation') === 'vertical';
        if (event.key === 'ArrowRight' || (vertical && event.key === 'ArrowDown')) next = (index + 1) % tabs.length;
        else if (event.key === 'ArrowLeft' || (vertical && event.key === 'ArrowUp')) next = (index + tabs.length - 1) % tabs.length;
        else if (event.key === 'Home') next = 0;
        else if (event.key === 'End') next = tabs.length - 1;
        else return;
        event.preventDefault();
        select(panels[next].id, {focus: true});
      });
    });
    let initial = panels.find(panel => !panel.hidden)?.id || panels[0].id;
    try {
      const saved = sessionStorage.getItem(storageKey);
      if (panels.some(panel => panel.id === saved)) initial = saved;
    } catch (_) {}
    select(initial, {remember: false});
    return select;
  }

  function selectTab(navId, panelId, options) {
    const nav = document.getElementById(navId);
    return nav ? enhanceTabs(nav)?.(panelId, options) : false;
  }

  /* ---------- Page init ---------- */
  function initPage(root) {
    (root || document).querySelectorAll('[data-ui-tabs]').forEach(enhanceTabs);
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
      openDialog,
      closeDialog,
      confirm: confirmAction,
      toast,
      clearToasts,
      copyText,
      selectTab,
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
