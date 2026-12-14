'use strict';
const track = window.trackLeaderboard ?? (() => {});
const $ = id => document.getElementById(id);
const data = JSON.parse($('results').textContent);
const selectors = [$('spark'), $('compare-spark')];
const esc = s => String(s).replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;').replaceAll('"', '&quot;');
const icon = id => `<svg aria-hidden="true"><use href="#${id}"/></svg>`;
const num = n => n.toLocaleString('en-US');
const pct = (n, total) => total ? (100*n/total).toFixed(2) + '%' : 'n/a';
const profiles = {data: 'Data', schema: 'Schema', full: 'Full'};
const colors = {data: 'var(--blue)', schema: 'var(--orange)', full: 'var(--third)'};
const suites = {registered: 'Tables', documented: 'Functions', apache: 'Apache', regressions: 'Regressions'};
const reasons = {P:'Pass', N:'Column name only', V:'Value mismatch', T:'Type mismatch', E:'SQL outcome mismatch',
    I:'Input error', X:'Engine error', U:'Unsupported', R:'Runner error', W:'Timeout'};
let spark, date, runs, cases, mode, profile, group;
let expanded = '', rows, ids, buckets, page = 0;

function setReference(version) {
    spark = Object.hasOwn(data.versions, version) ? version : data.default;
    const selected = data.versions[spark];
    runs = selected.runs;
    cases = selected.cases.map(i => data.cases[i]);
    date = selected.date;
    for (const control of selectors) control.value = spark;
    $('stamp').textContent = 'Tested ' + new Date(date+'T00:00:00Z').toLocaleDateString('en-US', {month:'short',day:'numeric',year:'numeric',timeZone:'UTC'});
    document.title = `Spark ${spark} leaderboard | Spark SQL Conformance`;
    page = 0;
    expanded = '';
}

function restore() {
    const options = new URLSearchParams(location.search);
    mode = options.get('inputs') === 'arrow' ? 'arrow' : 'sql';
    profile = Object.hasOwn(profiles, options.get('profile')) ? options.get('profile') : 'data';
    group = /^[0-3]$/.test(options.get('group')) ? +options.get('group') : 1;
    $('suite').value = Object.hasOwn(suites, options.get('suite')) ? options.get('suite') : 'all';
    setReference(options.get('spark'));
    const engine = key => options.get(key) === 'spark42' ? 'spark' : options.get(key);
    render(engine('a'), engine('b'));
}
const include = (c, p) => p === 'full' || !c[3];
const pass = (code, p) => code === 'P' || (p === 'data' && code === 'N');
const brief = r => ({
    dar: 'DAR staging', 'dar-release': 'DAR release', 'datafusion-spark-56.1': 'DataFusion Spark', datafusion: 'DataFusion',
    spark: 'Spark ' + r.version, 'spark-3.5': 'Spark 3.5'
})[r.id] || (r.role === 'version' ? 'Spark ' + r.version : r.name);
const label = r => {
    if (r.id === 'dar') return 'DAR staging';
    if (r.id === 'dar-release') return 'DAR ' + r.version;
    return r.name === 'Apache Spark' ? r.name + ' ' + r.version : r.name;
};
const baseline = r => ['control','translation'].includes(r.role);
const ranked = r => r.role === 'engine' && !r.status.includes('R');
const notes = {
    dar: 'The staging adapter runs the Spark SQL planner over in-memory tables. It registers mixed-case names under both their original spelling and a lowercase alias.',
    'dar-release': 'The published delta-arrow-reader-py package uses Session.sql with its bundled DataFusion engine. Both ANSI settings use the same public session defaults. The adapter writes inputs to temporary Delta tables. Unsupported input types count as failures.',
    'spark-rust': 'This alpha build runs SQL through a Python binding and returns Arrow tables.',
    sail: 'Sail runs the queries through Spark Connect.',
    'datafusion-spark-56.1': 'DataFusion runs with the Spark dialect and Spark functions enabled.',
    datafusion: 'Native DataFusion provides a baseline for the Spark extension.',
    duckdb: 'Native DuckDB provides a baseline for the SQLGlot translation.',
    sqlglot: 'SQLGlot translates Spark SQL to DuckDB SQL before execution.',
    spark: 'Apache Spark supplies the expected results.',
};
function score(run, scope, p) {
    let total = 0, passed = 0;
    const counts = {};
    cases.forEach((c, i) => {
        if ((scope !== 'all' && c[0] !== scope) || !include(c, p)) return;
        total++;
        const code = run.status[i];
        if (pass(code, p)) passed++;
        else counts[code] = (counts[code] || 0) + 1;
    });
    return {total, passed, counts, percent: pct(passed, total)};
}
function render(left = $('left').value, right = $('right').value) {
    const scope = $('suite').value;
    $('tip').hidden = true;
    ids = cases.flatMap((c,i) => (scope === 'all' || scope === c[0]) && include(c, profile) ? [i] : []);
    rows = runs.filter(r => r.mode === mode).map(r => {
        const scores = {};
        for (const p in profiles) scores[p] = score(r, scope, p);
        for (const suite in suites) scores[suite] = score(r, suite, profile);
        return {...r, scores};
    });
    rows.sort((a,b) => ranked(b) - ranked(a) || baseline(b) - baseline(a) || b.scores[profile].passed - a.scores[profile].passed || a.name.localeCompare(b.name));
    rows.forEach((r,i) => {
        const tie = i && rows[i-1].scores[profile].passed === r.scores[profile].passed;
        r.rank = ranked(r) ? (tie ? rows[i-1].rank : i+1) : '';
    });
    for (const b of $('modes').children) b.setAttribute('aria-pressed', b.dataset.mode === mode);
    $('subtitle').textContent = `${num(rows[0].scores.full.total)} cases`;
    $('key').innerHTML = Object.keys(profiles).map(p =>
        `<button data-p="${p}" aria-pressed="${profile === p}"><i style="--color:${colors[p]}"></i>${profiles[p]}</button>`).join('');
    sparkComparisons();
    chart();
    table();
    const choices = rows.map(r => `<option value="${r.id}">${esc(label(r))}</option>`).join('');
    for (const [id, wanted, initial] of [['left',left,'dar'], ['right',right,'dar-release']]) {
        const sel = $(id);
        sel.innerHTML = choices;
        sel.value = rows.some(r => r.id === wanted) ? wanted : initial;
    }
    compare();
}

function sparkComparisons() {
    const list = $('extras').checked ? rows.filter(r => r.actual) : [];
    $('spark-comparisons').innerHTML = list.map(r => {
        const metrics = Object.entries(profiles).map(([p, name]) => {
            const s = r.scores[p];
            return `<button data-profile="${p}" aria-label="Spark ${r.version} ${name} ${s.percent}, compare SQL">
                <span><i style="background:${colors[p]}"></i>${name}</span>
                <b>${s.percent}</b><small>${num(s.passed)} / ${num(s.total)}</small></button>`;
        }).join('');
        return `<div class="spark-run" data-runtime="${r.id}">
            <div><strong>Spark ${r.version}</strong><span>Against Spark ${spark}</span></div>
            ${metrics}<button class="inspect">Compare SQL ${icon('arrow')}</button></div>`;
    }).join('');
}

function chart() {
    const grid = [0,25,50,75,100].map(v => `<div class="axis ${v ? '' : 'base'}" style="--y:${v/100}"><span>${v}%</span></div>`).join('');
    const included = rows.filter(r => ranked(r) || ($('extras').checked && baseline(r) && !r.status.includes('R')));
    const clusters = included.map((r, index) => {
        const bars = Object.keys(profiles).map(p => {
            const {passed, total, percent} = r.scores[p];
            const tip = esc(`${label(r)}, ${profiles[p]} ${percent} (${num(passed)} / ${num(total)})`);
            return `<button class="stick ${profile === p ? 'active' : ''}" data-p="${p}" data-id="${r.id}"
                aria-label="${tip}" style="--color:${colors[p]};--h:${percent};--min:${passed ? 1 : 0}px">
                <i></i><span>${(100*passed/total).toFixed(1)}</span></button>`;
        }).join('');
        const first = baseline(r) && !baseline(included[index-1] || {});
        const name = brief(r);
        return `<div class="cluster${baseline(r) ? ' baseline' : ''}${first ? ' divider' : ''}">
            ${bars}<div class="clabel">${esc(name)}</div></div>`;
    });
    $('chart').innerHTML = grid + `<div class="groups" style="grid-template-columns:repeat(${clusters.length},1fr)">${clusters.join('')}</div>`;
}

function breakdown(r) {
    const {passed, total, counts} = r.scores[profile];
    const stats = Object.entries({P:passed, ...counts}).map(([code, count]) =>
        `<div><b>${num(count)}</b>${reasons[code]}</div>`).join('');
    const errors = ids.filter(i => cases[i][3]);
    const matched = errors.filter(i => r.status[i] === 'P').length;
    const conditions = errors.length ? ` Matched ${num(matched)} of ${num(errors.length)} expected errors.` : '';
    const note = r.role === 'version' ? `Spark ${r.version} ran the Spark ${spark} SQL suite.` : notes[r.id];
    return `<tr class="more"><td colspan="10"><p>${esc(note)} ${profiles[profile]} covers ${num(total)} cases.${conditions}</p>
        <div class="stats">${stats}</div><button data-compare="${r.id}">Compare queries ${icon('arrow')}</button></td></tr>`;
}
function visibleRows() {
    const q = $('filter').value.trim().toLowerCase();
    return rows.filter(r => (ranked(r) || $('extras').checked) && `${r.name} ${r.id} ${brief(r)} ${r.version}`.toLowerCase().includes(q));
}
function table() {
    const names = {...profiles, ...suites};
    const head = Object.keys(names).map(k => {
        const selected = k === profile || k === $('suite').value;
        return `<th scope="col" class="${profiles[k] ? 'rating' : 'subscore'} ${selected ? 'selected' : ''} ${profile === k ? 'primary' : ''}"
            ${profile === k ? 'aria-sort="descending"' : ''}><button data-order="${k}">${names[k]}${profile === k ? icon('sort') : ''}</button></th>`;
    }).join('');
    const list = visibleRows();
    const body = list.map((r, i) => {
        const section = ranked(r) ? '' : baseline(r) ? 'Baselines' :
            r.status.includes('R') ? 'Incomplete runs' : 'Spark references';
        const start = !i || ranked(list[i-1]) || baseline(list[i-1]) !== baseline(r);
        const header = section && start ? `<tr class="group"><th colspan="10" scope="rowgroup">${section} <span>Unranked</span></th></tr>` : '';
        const open = expanded === r.id;
        const cells = Object.keys(names).map(k => {
            const {passed, total, percent} = r.scores[k];
            const title = `${num(passed)} / ${num(total)}`;
            const hue = profiles[k] ? '86,76,243' : '16,174,153';
            const opacity = profiles[k] ? (k === profile ? .045 + .25*passed/total : 0) : .03 + .26*(passed/total)**2;
            return `<td class="metric ${profiles[k] ? 'rating' : 'subscore'} ${k === profile ? 'selected' : ''}"
                title="${title}" style="background:rgba(${hue},${opacity.toFixed(3)})">
                ${k === profile ? `<b>${percent}</b><small>${title}</small>` : percent}</td>`;
        }).join('');
        const tag = ranked(r) ? '' : ` / ${r.status.includes('R') ? 'Runner error' : r.role}`;
        const chip = r.id === 'dar' ? '<span class="channel preview">Preview</span>' :
            r.id === 'dar-release' ? '<span class="channel stable">Release</span>' : '';
        return `${header}<tr class="data ${open ? 'open' : ''}" data-id="${r.id}"><td class="rank">${r.rank || '-'}</td>
            <td class="engine"><button class="identity" aria-expanded="${open}">
                <strong>${esc(r.name)}</strong>${chip}<small>${esc(r.version + tag)}</small>
            </button></td>${cells}
            <td class="peek">${icon('chev')}</td></tr>${open ? breakdown(r) : ''}`;
    }).join('');
    $('table').innerHTML = `<table aria-label="Spark SQL pass rates"><thead>
        <tr class="bands"><th colspan="2"></th><th colspan="3">${esc($('suite').selectedOptions[0].text)} by profile</th>
        <th colspan="4">${profiles[profile]} by suite</th><th></th></tr>
        <tr><th class="rank">#</th><th class="engine">Engine</th>${head}
        <th class="peek"></th></tr></thead><tbody>${body || '<tr><td class="empty" colspan="10">No matching engines. Try a different name or show unranked results.</td></tr>'}</tbody></table>`;
    $('explain').textContent = `${profiles[profile]} compares ${num(ids.length)} ${profile === 'full' ? 'cases including expected errors' : 'queries where Spark returns rows'}. Select an engine for details.`;
}

function compare() {
    const a = rows.find(r => r.id === $('left').value);
    if ($('right').value === a.id) $('right').value = rows.find(r => r.id !== a.id).id;
    const b = rows.find(r => r.id === $('right').value);
    $('context').textContent = `${mode === 'sql' ? 'SQL' : 'Arrow'} inputs / ${$('suite').selectedOptions[0].text} / ${profiles[profile]}`;
    const pair = [a.id, b.id];
    $('dar-paths').hidden = !(pair.includes('dar') && pair.includes('dar-release'));
    buckets = [[],[],[],[]];
    for (const i of ids) {
        const n = (pass(a.status[i], profile) ? 0 : 2) + (pass(b.status[i], profile) ? 0 : 1);
        buckets[n].push(i);
    }
    const labels = ['Both pass', `Only ${brief(a)} passes`, `Only ${brief(b)} passes`, 'Both fail'];
    const shades = ['var(--third)', 'var(--blue)', 'var(--orange)', '#a5a7b7'];
    $('line').innerHTML = buckets.map((set,i) =>
        set.length ? `<span style="flex:${set.length};background:${shades[i]}" title="${esc(labels[i])} ${pct(set.length,ids.length)}"></span>` : '').join('');
    $('sets').innerHTML = buckets.map((set,i) =>
        `<button data-group="${i}"><i style="--color:${shades[i]}"></i>${esc(labels[i])}<b>${num(set.length)}</b></button>`).join('');
    examples();
}
function examples() {
    const q = $('lookup').value.trim().toLowerCase();
    const found = buckets[group].filter(i => !q || `${cases[i][1]} ${cases[i][4]}`.toLowerCase().includes(q));
    const [a,b] = ['left','right'].map(id => rows.find(r => r.id === $(id).value));
    const size = 5, start = page * size;
    for (const el of $('sets').children) el.setAttribute('aria-pressed', +el.dataset.group === group);
    $('counter').textContent = found.length ? `${num(start+1)}-${num(Math.min(start+size, found.length))} of ${num(found.length)} cases` : '0 cases';
    $('examples').innerHTML = found.slice(start,start+size).map(i => {
        const [suite,id,ansi,error,sql,details] = cases[i];
        const status = [a,b].map(r => {
            const code = r.status[i], ok = pass(code, profile);
            let why = reasons[code];
            if (code === 'N' && ok) why = 'Pass (name differs)';
            if (code === 'E' && !error) why = 'Error instead of rows';
            return `<span class="verdict ${ok ? 'good' : 'bad'}"><strong>${esc(brief(r))}</strong> ${why}</span>`;
        }).join('');
        const observed = [a,b].filter(r => r.actual?.[i]).map(r =>
            `<details><summary>View Spark ${r.version} result</summary><pre>${esc(r.actual[i])}</pre></details>`
        ).join('');
        return `<article><button class="copy" data-case="${i}">Copy SQL</button><span>${suites[suite]} / ${esc(id)}</span><span>ANSI ${ansi ? 'on' : 'off'}</span>
            <span>Spark expects ${error ? 'an error' : 'rows'}</span><pre>${esc(sql)}</pre>${status}
            <details><summary>View Spark ${spark} reference</summary><pre>${esc(details)}</pre></details>${observed}</article>`;
    }).join('') || '<div class="empty">No queries match this selection. Try a different outcome or search.</div>';
    $('back').disabled = !page;
    $('more').disabled = start + size >= found.length;
    if (['https:', 'http:'].includes(location.protocol)) {
        const params = new URLSearchParams({spark, inputs:mode, profile, suite:$('suite').value, a:a.id, b:b.id, group});
        history.replaceState(null,'','?' + params + location.hash);
    }
}

function selectOrder(key) {
    if (Object.hasOwn(profiles, key) && profile !== key) {
        profile = key;
        track('change_profile', {profile});
    } else if (Object.hasOwn(suites, key) && $('suite').value !== key) {
        $('suite').value = key;
        track('change_suite', {suite: key});
    }
    page = 0;
    render();
}
for (const control of selectors) {
    for (const version of Object.keys(data.versions)) control.add(new Option('Spark ' + version, version));
    control.onchange = () => {
        if (['https:', 'http:'].includes(location.protocol)) history.pushState(null, '', location.href);
        // When the chosen runtime becomes the reference, compare in reverse.
        const previous = spark;
        setReference(control.value);
        const keep = id => id === 'spark-' + spark ? 'spark-' + previous : id;
        render(keep($('left').value), keep($('right').value));
        track('change_spark', {spark});
    };
}
window.onpopstate = () => {
    if (['https:', 'http:'].includes(location.protocol)) restore();
};
$('modes').onclick = e => {
    if (!e.target.dataset.mode) return;
    if (mode !== e.target.dataset.mode) track('change_inputs', {inputs: e.target.dataset.mode});
    mode = e.target.dataset.mode;
    page = 0;
    expanded = '';
    render();
};
$('suite').onchange = () => {
    selectOrder(profile);
    track('change_suite', {suite: $('suite').value});
};
$('key').onclick = e => {
    const btn = e.target.closest('button');
    if (!btn) return;
    selectOrder(btn.dataset.p);
    $('key').querySelector('[aria-pressed=true]').focus({preventScroll:true});
};
$('chart').onclick = e => {
    const btn = e.target.closest('button') || e.target.closest('.cluster')?.querySelector('.active');
    if (!btn) return;
    expanded = btn.dataset.id;
    $('filter').value = '';
    selectOrder(btn.dataset.p);
    $('table').querySelector('.open .identity').focus({preventScroll:true});
    $('table').querySelector('.more').scrollIntoView({block:'nearest'});
};
$('filter').oninput = table;
$('extras').onchange = () => {
    $('tip').hidden = true;
    sparkComparisons();
    chart();
    table();
};
// Record explicit comparisons only. Rendering also computes a default pair.
function trackComparison() {
    const pair = [$('left').value, $('right').value]
        .map(id => id === 'spark' ? 'spark-' + spark : id).sort().join(' vs ');
    track('compare_engines', {pair, spark, inputs: mode, profile});
}
document.querySelector('nav a[href="#compare"]')?.addEventListener('click', trackComparison);
function inspectSpark(id, selected = profile) {
    profile = selected;
    group = 1;
    page = 0;
    $('lookup').value = '';
    render('spark', id);
    trackComparison();
    location.hash = 'compare';
    $('compare').scrollIntoView();
    $('left').focus({preventScroll:true});
}
$('spark-comparisons').onclick = e => {
    const btn = e.target.closest('button');
    if (btn) inspectSpark(btn.closest('[data-runtime]').dataset.runtime, btn.dataset.profile);
};
$('table').onclick = e => {
    const btn = e.target.closest('button');
    const row = e.target.closest('tr.data');
    if (btn?.dataset.order) {
        selectOrder(btn.dataset.order);
        $('table').querySelector('[data-order="' + btn.dataset.order + '"]').focus({preventScroll:true});
    } else if (btn?.dataset.compare) {
        if (rows.find(r => r.id === btn.dataset.compare).role === 'version') return inspectSpark(btn.dataset.compare);
        if ($('right').value === btn.dataset.compare) $('right').value = $('left').value;
        $('left').value = btn.dataset.compare;
        page = 0;
        $('lookup').value = '';
        compare();
        trackComparison();
        location.hash = 'compare';
        $('compare').scrollIntoView();
        $('left').focus({preventScroll:true});
    } else if (row) {
        expanded = expanded === row.dataset.id ? '' : row.dataset.id;
        table();
        if (btn) $('table').querySelector(`tr[data-id="${row.dataset.id}"] .identity`).focus({preventScroll:true});
    }
};
for (const id of ['left', 'right']) {
    $(id).onchange = () => {
        const other = id === 'left' ? 'right' : 'left';
        if ($(id).value === $(other).value) $(other).value = rows.find(r => r.id !== $(id).value).id;
        page = 0;
        compare();
        trackComparison();
    };
}
$('swap').onclick = () => {
    [$('left').value, $('right').value] = [$('right').value, $('left').value];
    if ([1,2].includes(group)) group = 3-group;
    compare();
    trackComparison();
};
$('sets').onclick = e => {
    const b = e.target.closest('button');
    if (b) {
        group = +b.dataset.group;
        page = 0;
        examples();
    }
};
$('lookup').oninput = () => {page = 0; examples();};
for (const id of ['back','more']) {
    $(id).onclick = () => {
        page += id === 'more' ? 1 : -1;
        examples();
        $('counter').scrollIntoView({block:'start'});
    };
}
$('why').onclick = $('method').onclick = () => $('info').showModal();
$('about').onclick = () => $('sources').showModal();

$('examples').onclick = async e => {
    if (!e.target.matches('.copy')) return;
    try {
        await navigator.clipboard.writeText(cases[e.target.dataset.case][4]);
        e.target.textContent = 'Copied';
        track('copy_sql');
        setTimeout(() => {e.target.textContent = 'Copy SQL';}, 1300);
    } catch {
        const range = document.createRange();
        range.selectNodeContents(e.target.parentElement.querySelector('pre'));
        const selection = window.getSelection();
        selection.removeAllRanges();
        selection.addRange(range);
        e.target.textContent = 'SQL selected';
    }
};
function tooltip(e) {
    const btn = e.target.closest('.stick');
    const tip = $('tip');
    tip.hidden = !btn;
    if (!btn) return;
    const row = rows.find(r => r.id === btn.dataset.id);
    tip.innerHTML = `<strong>${esc(label(row))}</strong>` + Object.keys(profiles).map(k => {
        const s = row.scores[k];
        return `<div><i style="background:${colors[k]}"></i>${profiles[k]}
            <small>${num(s.passed)} / ${num(s.total)}</small><b>${s.percent}</b></div>`;
    }).join('');
    const rect = btn.getBoundingClientRect();
    const x = rect.left + rect.width/2;
    tip.style.left = Math.max(6, Math.min(innerWidth-tip.offsetWidth-6, x-tip.offsetWidth/2))+'px';
    const y = btn.firstElementChild.getBoundingClientRect().top;
    tip.style.top = (y < tip.offsetHeight + 32 ? rect.bottom+8 : y-tip.offsetHeight-28)+'px';
}
$('chart').onpointerover = $('chart').onfocusin = tooltip;
$('chart').onpointerleave = $('chart').onfocusout = window.onscroll = () => {$('tip').hidden = true;};
$('export').onclick = () => {
    const data = [['date','spark_version','inputs','suite','profile','engine','version','role','rank','rank_profile','rank_suite','passed','total','percent']];
    for (const r of visibleRows()) {
        for (const [k, score] of Object.entries(r.scores)) {
            const p = profiles[k] ? k : profile;
            const suite = profiles[k] ? $('suite').value : k;
            if (suites[k] && $('suite').value === k) continue;
            data.push([date,spark,mode,suite,p,r.name,r.version,r.role,r.rank,profile,$('suite').value,score.passed,score.total,score.percent]);
        }
    }
    const csv = data.map(row => row.map(v => `"${String(v).replaceAll('"', '""')}"`).join(',')).join('\r\n');
    const link = document.createElement('a');
    link.href = URL.createObjectURL(new Blob([csv], {type:'text/csv;charset=utf-8'}));
    link.download = `spark-${spark}-${mode}-${$('suite').value}.csv`;
    link.click();
    setTimeout(() => URL.revokeObjectURL(link.href), 1000);
    track('export_csv', {spark, inputs: mode, profile});
};
restore();
