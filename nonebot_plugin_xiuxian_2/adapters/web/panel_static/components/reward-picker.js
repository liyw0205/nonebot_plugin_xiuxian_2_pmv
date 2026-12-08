(function () {
    'use strict';

    const units = [['1', '个'], ['10000', '万'], ['1000000', '百万'], ['100000000', '亿']];

    function quantityAmount(value, unit = '1') {
        const text = String(value).trim();
        if (!/^\d+(?:\.\d+)?$/.test(text) || !units.some(row => row[0] === String(unit))) {
            throw new Error('数量须为正数，不能使用负数或科学计数法。');
        }
        const [whole, fraction = ''] = text.split('.');
        const denominator = 10n ** BigInt(fraction.length);
        const numerator = BigInt(whole + fraction) * BigInt(unit);
        if (numerator % denominator !== 0n || numerator <= 0n) {
            throw new Error('换算后的数量须为大于 0 的整数。');
        }
        return String(numerator / denominator);
    }

    function unitQuantity(amount, unit) {
        const number = BigInt(amount), divisor = BigInt(unit);
        const remainder = number % divisor;
        const fraction = remainder ? '.' + String(remainder).padStart(String(unit).length - 1, '0').replace(/0+$/, '') : '';
        return String(number / divisor) + fraction;
    }

    function parseRewards(value) {
        return String(value || '').split(/[,，]/).map(text => text.trim()).filter(Boolean).map(raw => {
            const match = /^(.*?)x\s*\+?(\d+)$/u.exec(raw);
            const identifier = (match ? match[1] : raw).trim();
            if ((!match && raw.includes('x')) || !identifier || (match && BigInt(match[2]) <= 0n)) return {raw};
            const amount = match ? String(BigInt(match[2])) : '1';
            const kind = identifier === '灵石' ? 'stone' : 'item';
            const unit = kind === 'stone' && BigInt(amount) >= 10000n ? '10000' : '1';
            return {identifier, name: identifier, kind, quantity: unitQuantity(amount, unit), unit};
        });
    }

    function serializeRewards(rows) {
        return rows.map(row => {
            if (row.raw !== undefined) return row.raw;
            const quantity = quantityAmount(row.quantity, row.kind === 'stone' ? row.unit : '1');
            return `${row.identifier}x${quantity}`;
        }).join(',');
    }

    function normalizeCatalog(data) {
        if (!Array.isArray(data?.items)) throw new Error('物品目录格式异常，请重试。');
        const items = data.items.filter(row => /^\d+$/.test(row.id) && typeof row.name === 'string' && row.name && typeof row.type === 'string')
            .map(row => ({id: String(row.id), name: row.name, type: row.type, selectable: row.selectable !== false}));
        const byId = new Map(items.map(row => [row.id, row]));
        const byName = new Map(), nameCounts = new Map();
        for (const row of items) {
            if (!byName.has(row.name)) byName.set(row.name, row);
            nameCounts.set(row.name, (nameCounts.get(row.name) || 0) + 1);
        }
        return {items, byId, byName, nameCounts, types: [...new Set(items.filter(row => row.selectable).map(row => row.type))]};
    }

    function choiceIdentifier(choice, catalog) {
        return catalog.nameCounts.get(choice.name) === 1 && !/[x,，]/.test(choice.name) && !/^\d+$/.test(choice.name) ? choice.name : choice.id;
    }

    const api = {quantityAmount, parseRewards, serializeRewards, normalizeCatalog, choiceIdentifier};
    if (typeof document === 'undefined') {
        if (typeof module !== 'undefined') module.exports = api;
        return;
    }
    if (window.XiuxianRewardPicker) return;

    const cacheKey = 'xiuxian:reward-catalog:v1', cacheTtl = 30 * 60 * 1000;
    const buttons = new WeakMap(), inputs = new WeakSet();
    let catalogCache = null, pendingCatalog = null, active = null, observer = null, fieldSeq = 0;

    function cachedCatalog() {
        if (catalogCache && catalogCache.expiresAt > Date.now()) return catalogCache.catalog;
        try {
            const saved = JSON.parse(sessionStorage.getItem(cacheKey) || 'null');
            if (saved && saved.expiresAt > Date.now() && saved.expiresAt <= Date.now() + cacheTtl) {
                catalogCache = {catalog: normalizeCatalog(saved.data), expiresAt: saved.expiresAt};
                return catalogCache.catalog;
            }
        } catch (_) { /* Storage is optional; the in-memory cache remains available. */ }
        return null;
    }

    async function loadCatalog() {
        const cached = cachedCatalog();
        if (cached) return cached;
        if (pendingCatalog) return pendingCatalog;
        pendingCatalog = (async () => {
            const data = await window.XiuxianWeb.requestJson('/api/rewards/items', {cache: 'no-store', signal: AbortSignal.timeout(15000)});
            const catalog = normalizeCatalog(data), expiresAt = Date.now() + cacheTtl;
            catalogCache = {catalog, expiresAt};
            try { sessionStorage.setItem(cacheKey, JSON.stringify({data, expiresAt})); } catch (_) {}
            return catalog;
        })();
        try { return await pendingCatalog; } finally { pendingCatalog = null; }
    }

    function element(tag, className, text) {
        const node = document.createElement(tag);
        if (className) node.className = className;
        if (text !== undefined) node.textContent = text;
        return node;
    }

    function resolveChoice(row, catalog) {
        return catalog && row.kind === 'item' ? catalog.byId.get(row.identifier) || catalog.byName.get(row.identifier) : null;
    }

    function selected(state, choice) {
        return state.rows.some(row => choice.id === 'stone' ? row.kind === 'stone' : resolveChoice(row, state.catalog)?.id === choice.id);
    }

    function updateChecks(state) {
        state.list.querySelectorAll('input[data-choice-id]').forEach(input => {
            input.checked = selected(state, {id: input.dataset.choiceId});
        });
    }

    function renderSelected(state) {
        const scrollTop = state.selection.scrollTop;
        state.selectionTitle.textContent = `已选奖励 · ${state.rows.length} 项`;
        state.selection.replaceChildren();
        if (!state.rows.length) state.selection.append(element('p', 'reward-picker-status', '暂无奖励'));
        for (const row of state.rows) {
            const wrapper = element('div', 'reward-selected-row');
            const head = element('div', 'reward-selected-head');
            const choice = resolveChoice(row, state.catalog);
            const name = element('span', '', row.raw !== undefined ? row.raw : choice?.name || row.name);
            name.dataset.selectionName = ''; head.append(name);
            const remove = element('button', 'icon-button');
            remove.type = 'button'; remove.title = '移除奖励'; remove.setAttribute('aria-label', '移除奖励');
            remove.innerHTML = '<i class="fas fa-trash" aria-hidden="true"></i>';
            remove.addEventListener('click', () => {
                state.rows = state.rows.filter(item => item !== row);
                renderSelected(state); updateChecks(state);
            });
            head.append(remove); wrapper.append(head);
            if (row.raw === undefined) {
                const controls = element('div', 'reward-selected-controls'); controls.dataset.kind = row.kind;
                const label = element('label', '', '数量');
                const quantity = element('input'); quantity.type = 'text'; quantity.inputMode = row.kind === 'stone' ? 'decimal' : 'numeric';
                quantity.id = `rewardQuantity-${++fieldSeq}`; label.htmlFor = quantity.id;
                quantity.required = true; quantity.maxLength = 128; quantity.value = row.quantity;
                quantity.addEventListener('input', () => { row.quantity = quantity.value; quantity.setCustomValidity(''); });
                label.append(quantity); controls.append(label);
                if (row.kind === 'stone') {
                    const unitLabel = element('label', '', '单位'), select = element('select');
                    select.id = `rewardUnit-${++fieldSeq}`; unitLabel.htmlFor = select.id;
                    for (const [value, name] of units) select.add(new Option(name, value));
                    select.value = row.unit;
                    select.addEventListener('change', () => { row.unit = select.value; quantity.setCustomValidity(''); });
                    unitLabel.append(select); controls.append(unitLabel);
                }
                wrapper.append(controls);
            }
            state.selection.append(wrapper);
        }
        state.selection.scrollTop = scrollTop;
    }

    const skillTypes = new Set(['功法', '辅修功法', '神通', '身法', '瞳术']);
    function renderChoices(state, preserveScroll = false) {
        const scrollTop = preserveScroll ? state.list.scrollTop : 0;
        state.list.replaceChildren(); state.list.setAttribute('aria-busy', 'false');
        if (state.type.value !== 'stone' && !state.catalog) {
            state.list.setAttribute('aria-busy', state.error ? 'false' : 'true');
            state.list.append(element('p', 'reward-picker-status', state.error || '正在加载物品…'));
            if (state.error) {
                const retry = element('button', 'btn btn-secondary btn-sm', '重新加载'); retry.type = 'button';
                retry.addEventListener('click', () => fetchChoices(state)); state.list.append(retry);
            }
            return;
        }
        const query = state.search.value.trim().toLocaleLowerCase(), category = state.type.value;
        const candidates = category === 'stone' ? [{id: 'stone', name: '灵石', type: '货币', selectable: true}] : state.catalog.items;
        const rows = candidates.filter(row => row.selectable && (category === 'stone' || category === 'all' || category === row.type ||
            (category === 'consumable' && !skillTypes.has(row.type) && !['法器', '防具', '饰品'].includes(row.type))))
            .filter(row => !query || `${row.name} ${row.id} ${row.type}`.toLocaleLowerCase().includes(query));
        state.catalogTitle.textContent = `可选奖励 · ${rows.length} 项`;
        if (!rows.length) state.list.append(element('p', 'reward-picker-status', '没有匹配的物品'));
        for (const choice of rows.slice(0, state.limit)) {
            const label = element('label', 'reward-choice'), checkbox = element('input');
            checkbox.type = 'checkbox'; checkbox.dataset.choiceId = choice.id; checkbox.checked = selected(state, choice);
            const copy = element('span', 'reward-choice-copy'); copy.append(element('strong', '', choice.name));
            copy.append(element('small', '', choice.id === 'stone' ? '货币' : `${choice.type} · ID ${choice.id}`));
            checkbox.addEventListener('change', () => {
                if (!checkbox.checked) state.rows = state.rows.filter(row => choice.id === 'stone' ? row.kind !== 'stone' : resolveChoice(row, state.catalog)?.id !== choice.id);
                else state.rows.push({kind: choice.id === 'stone' ? 'stone' : 'item', name: choice.name,
                    identifier: choice.id === 'stone' ? '灵石' : choiceIdentifier(choice, state.catalog), quantity: '1', unit: choice.id === 'stone' ? '10000' : '1'});
                renderSelected(state); updateChecks(state);
            });
            label.append(checkbox, copy); state.list.append(label);
        }
        if (rows.length > state.limit) {
            const more = element('button', 'btn btn-secondary reward-picker-more', `加载更多 · 剩余 ${rows.length - state.limit} 项`); more.type = 'button';
            more.addEventListener('click', () => { state.limit += 40; renderChoices(state, true); }); state.list.append(more);
        }
        state.list.scrollTop = scrollTop;
    }

    async function fetchChoices(state) {
        state.error = ''; renderChoices(state);
        try {
            const catalog = await loadCatalog();
            if (active !== state) return;
            state.catalog = catalog;
            appendTypes(state);
            state.selection.querySelectorAll('[data-selection-name]').forEach((node, index) => {
                const row = state.rows[index];
                node.textContent = row.raw !== undefined ? row.raw : resolveChoice(row, catalog)?.name || row.name;
            });
            renderChoices(state);
        } catch (error) {
            if (active !== state) return;
            state.error = `物品加载失败：${error.message}`; renderChoices(state);
        }
    }

    function appendTypes(state) {
        if (!state.catalog) return;
        const existing = new Set([...state.type.options].map(option => option.value));
        for (const type of state.catalog.types) if (!existing.has(type)) state.type.add(new Option(type, type));
    }

    function openPicker(input) {
        if (active || input.disabled || input.readOnly || !input.isConnected) return;
        const dialog = element('dialog', 'ui-dialog reward-picker'); dialog.id = 'rewardPicker';
        dialog.setAttribute('aria-labelledby', 'rewardPickerTitle');
        dialog.innerHTML = '<div class="ui-dialog-header"><h2 id="rewardPickerTitle">选择奖励</h2><button type="button" class="icon-button" data-dialog-close title="关闭" aria-label="关闭"><i class="fas fa-times" aria-hidden="true"></i></button></div>' +
            '<form class="reward-picker-form" data-no-progress="true"><div class="ui-dialog-body reward-picker-body">' +
            '<section class="reward-picker-catalog" aria-label="可选奖励"><h3 data-catalog-title>可选奖励</h3><div class="reward-picker-controls">' +
            '<label for="rewardPickerType">类型<select id="rewardPickerType"><option value="stone">灵石</option><option value="consumable">道具</option><option value="法器">法器</option><option value="防具">防具</option><option value="丹药">丹药</option><option value="功法">功法</option><option value="神通">神通</option><option value="all">全部物品</option></select></label>' +
            '<input id="rewardPickerSearch" type="search" placeholder="搜索名称或 ID" aria-label="搜索物品"></div><div class="reward-picker-list" aria-live="polite"></div></section>' +
            '<section class="reward-picker-selection" aria-label="已选奖励"><h3 data-selection-title>已选奖励</h3><div class="reward-picker-selected"></div></section></div>' +
            '<p class="reward-picker-error" role="alert" hidden></p><div class="ui-dialog-footer"><button type="button" class="btn btn-secondary" data-dialog-close>取消</button>' +
            '<button type="submit" class="btn btn-primary"><i class="fas fa-check" aria-hidden="true"></i> 确认奖励</button></div></form>';
        const state = {dialog, input, rows: parseRewards(input.value), catalog: cachedCatalog(), error: '', limit: 40,
            list: dialog.querySelector('.reward-picker-list'), selection: dialog.querySelector('.reward-picker-selected'),
            type: dialog.querySelector('#rewardPickerType'), search: dialog.querySelector('#rewardPickerSearch'),
            catalogTitle: dialog.querySelector('[data-catalog-title]'), selectionTitle: dialog.querySelector('[data-selection-title]')};
        active = state;
        const filter = () => { state.limit = 40; renderChoices(state); };
        state.type.addEventListener('change', filter); state.search.addEventListener('input', filter);
        dialog.querySelector('form').addEventListener('submit', event => {
            event.preventDefault();
            const error = dialog.querySelector('.reward-picker-error'); error.hidden = true;
            try {
                if (!input.isConnected) { dialog.close(); return; }
                input.value = serializeRewards(state.rows);
                input.dispatchEvent(new Event('input', {bubbles: true}));
                input.dispatchEvent(new Event('change', {bubbles: true}));
                dialog.close('confirm');
            } catch (failure) { error.textContent = failure.message; error.hidden = false; }
        });
        dialog.addEventListener('close', () => { if (active === state) active = null; dialog.remove(); });
        document.body.append(dialog); appendTypes(state); renderSelected(state); renderChoices(state);
        window.XiuxianUI.openDialog(dialog);
        if (!state.catalog) fetchChoices(state);
    }

    function enhance(root) {
        const candidates = root.matches?.('input[data-reward-input]') ? [root] : [];
        candidates.push(...(root.querySelectorAll?.('input[data-reward-input]') || []));
        for (const input of candidates) {
            if (inputs.has(input)) continue;
            inputs.add(input);
            const wrapper = element('div', 'reward-input-group'), button = element('button', 'icon-button reward-input-add');
            button.type = 'button'; button.title = '选择奖励'; button.setAttribute('aria-label', '选择奖励');
            button.innerHTML = '<i class="fas fa-plus" aria-hidden="true"></i>'; buttons.set(button, input);
            input.before(wrapper); wrapper.append(input, button);
        }
    }

    function cleanupPage() {
        observer?.disconnect(); observer = null;
        if (active) active.dialog.close('cancel');
    }

    function initPage() {
        cleanupPage();
        const root = document.getElementById('pageContent');
        if (!root) return;
        enhance(root);
        observer = new MutationObserver(records => {
            for (const record of records) for (const node of record.addedNodes) if (node.nodeType === 1) enhance(node);
            if (active && !active.input.isConnected) active.dialog.close('cancel');
        });
        observer.observe(root, {childList: true, subtree: true});
    }

    document.addEventListener('click', event => {
        const button = event.target.closest('.reward-input-add');
        if (button && buttons.has(button)) openPicker(buttons.get(button));
    });
    document.addEventListener('xiuxian:page-load', initPage);
    document.addEventListener('xiuxian:page-unload', cleanupPage);
    window.addEventListener('pagehide', cleanupPage);
    if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', initPage);
    else initPage();
    window.XiuxianRewardPicker = {...api, enhance};
})();
