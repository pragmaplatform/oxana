// Oxana supplies aligned, evenly spaced time buckets, including empty minutes.
const palette = ['orange', 'blue', 'green', 'purple', 'gold', 'pink', 'teal', 'slate'];
const clock = new Intl.DateTimeFormat(undefined, { hour: '2-digit', minute: '2-digit', hourCycle: 'h23' });

function chartData(plot) {
    const data = JSON.parse(plot.dataset.chart);
    switch (plot.id) {
        case 'average-chart':
            return {
                timestamps: data[0],
                series: [{ label: 'Avg', data: data[1] }],
                format: (n, scale = n) => (scale >= 1000 ? (n / 1000).toFixed(2) + 's' : n.toFixed(0) + 'ms'),
            };
        case 'executions-chart':
            return {
                timestamps: data[0],
                stacked: true,
                series: [
                    { label: 'Succeeded', data: data[1], color: 'var(--success)' },
                    { label: 'Failed', data: data[2], color: 'var(--failure)' },
                    { label: 'Panicked', data: data[3], color: 'var(--panic)' },
                ],
            };
        case 'execution-chart':
            return {
                ...data,
                format: (n, scale = n) => {
                    if (scale < 1) return Number((n * 1000).toFixed(2)) + 'ms';
                    return scale >= 60 ? (n / 60).toFixed(2) + 'm' : Number(n.toFixed(2)) + 's';
                },
            };
        case 'processed-chart':
            return { ...data, stacked: true };
        default:
            return data;
    }
}

function svgElement(parent, tag, attributes) {
    const node = document.createElementNS('http://www.w3.org/2000/svg', tag);
    for (const [key, value] of Object.entries(attributes)) node.setAttribute(key, value);
    parent.append(node);
    return node;
}

export function stackedBar(series, index, top) {
    const segments = [];
    const markers = [];
    let total = 0;
    for (const { data, color } of series) {
        const value = data[index];
        if (!value) continue;
        total += value;
        const height = (value * 160) / top;
        segments.push({ y: 160 - (total * 160) / top, height, fill: color });
        if (height < 1) markers.push(color);
    }
    return { segments, markers };
}

export function tooltipRows(id, series, index, total) {
    const rows = series.map((s) => ({ ...s, value: s.data[index] ?? 0 }));
    const singleQueue = id === 'queue-length-chart' && series.length === 1;
    const summary = !singleQueue && id !== 'executions-chart' && id !== 'average-chart';
    if (summary) rows.sort((a, b) => b.value - a.value);
    if (total !== undefined) rows.push({ label: 'Total', value: total });
    return summary ? rows.filter((row) => row.value) : rows;
}

function renderChart(plot) {
    const { timestamps, series, stacked, format = (n) => n.toLocaleString() } = chartData(plot);
    if (!timestamps.length || !series.length) {
        plot.className = 'empty';
        plot.textContent = 'No samples in this window';
        return;
    }
    const last = timestamps.length - 1;
    const heights = timestamps.map((_, i) =>
        series.reduce((height, s) => {
            const value = s.data[i] ?? 0;
            return stacked ? height + value : Math.max(height, value);
        }, 0),
    );
    const peak = Math.max(...heights);
    const top =
        plot.id === 'execution-chart' && peak > 0 && peak < 4 ? peak : Math.max(4, Math.ceil(peak / 4) * 4);
    const step = 1000 / timestamps.length;
    const x = (i) => (stacked || !last ? (i + 0.5) * step : (i * 1000) / last);
    const y = (value) => 160 - (value * 160) / top;

    for (let i = 0; i <= 4; i++) {
        const tick = document.createElement('div');
        tick.className = 'tick';
        tick.style.top = i * 25 + '%';
        const label = document.createElement('span');
        label.textContent = format(top * (1 - i / 4), top);
        tick.append(label);
        plot.append(tick);
    }
    const axis = document.createElement('div');
    axis.className = 'axis row';
    for (let i = 0; i <= 4; i++) {
        const label = document.createElement('span');
        label.textContent = clock.format(timestamps[Math.round((i * last) / 4)] * 1000);
        axis.append(label);
    }
    plot.append(axis);

    const svg = svgElement(plot, 'svg', {
        viewBox: '0 0 1000 160',
        preserveAspectRatio: 'none',
        'aria-hidden': true,
    });
    series.forEach((s, index) => {
        s.color ??= `var(--chart-${palette[index % palette.length]})`;
    });
    if (stacked) {
        svg.setAttribute('overflow', 'visible');
        const width = Math.min(18, step * 0.72);
        timestamps.forEach((_, i) => {
            const left = x(i) - width / 2;
            const { segments, markers } = stackedBar(series, i, top);
            for (const segment of segments) svgElement(svg, 'rect', { x: left, width, ...segment });
            // Share the space below the baseline without adding height to the stack.
            markers.forEach((fill, j) => {
                const size = width / markers.length;
                svgElement(svg, 'rect', { x: left + j * size, y: 163, width: size, height: 3, fill });
            });
        });
    } else {
        series.forEach((s, index) => {
            const gradientId = plot.id + '-fade-' + index;
            const fade = svgElement(svg, 'linearGradient', { id: gradientId, x2: 0, y2: 1 });
            const fill = index ? s.color : 'var(--chart-fill)';
            svgElement(fade, 'stop', { 'stop-color': fill, 'stop-opacity': 0.28 });
            svgElement(fade, 'stop', { offset: '100%', 'stop-color': fill, 'stop-opacity': 0.01 });
            const points = s.data.map((value, i) => x(i) + ',' + y(value)).join(' ');
            svgElement(svg, 'polygon', {
                points: '0,160 ' + points + ' 1000,160',
                fill: 'url(#' + gradientId + ')',
            });
            svgElement(svg, 'polyline', {
                points,
                fill: 'none',
                stroke: s.color,
                'stroke-width': 2.25,
                'stroke-linejoin': 'round',
                'vector-effect': 'non-scaling-stroke',
            });
        });
    }

    const cursor = document.createElement('div');
    const tooltip = document.createElement('div');
    cursor.className = 'cursor';
    tooltip.className = 'tooltip';
    tooltip.role = 'status';
    plot.tabIndex = 0;
    plot.setAttribute('role', 'group');
    plot.setAttribute(
        'aria-label',
        plot.closest('section').querySelector('h2').textContent + '. Use arrow keys to inspect values.',
    );
    plot.append(cursor, tooltip);

    let selected = last;
    function show(i) {
        const next = Math.max(0, Math.min(last, i));
        if (next === selected && !tooltip.hidden) return;
        selected = next;
        const left = (x(selected) / 1000) * plot.clientWidth;
        cursor.style.left = left + 'px';
        cursor.hidden = tooltip.hidden = false;
        tooltip.textContent = new Date(timestamps[selected] * 1000).toLocaleString();
        const rows = tooltipRows(plot.id, series, selected, stacked ? heights[selected] : undefined);
        for (const row of rows) {
            const line = document.createElement('div');
            if (row.color) {
                const dot = document.createElement('i');
                dot.style.background = row.color;
                line.append(dot);
            }
            line.append((row.fullLabel || row.label) + ': ' + format(row.value));
            tooltip.append(line);
        }
        tooltip.style.left = '0';
        const width = tooltip.offsetWidth;
        tooltip.style.left = Math.max(0, Math.min(left + 6, plot.clientWidth - width)) + 'px';
    }
    function hide() {
        cursor.hidden = tooltip.hidden = true;
    }
    hide();
    function point(event) {
        const rect = plot.getBoundingClientRect();
        const ratio = (event.clientX - rect.left) / rect.width;
        show(stacked ? Math.floor(ratio * timestamps.length) : Math.round(ratio * last));
    }
    plot.addEventListener('pointermove', point);
    plot.addEventListener('pointerdown', point);
    plot.addEventListener('pointerleave', (event) => {
        if (event.pointerType === 'mouse') hide();
    });
    plot.addEventListener('focus', () => show(selected));
    plot.addEventListener('blur', hide);
    plot.addEventListener('keydown', (event) => {
        if (event.key === 'ArrowLeft') show(selected - 1);
        else if (event.key === 'ArrowRight') show(selected + 1);
        else if (event.key === 'Escape') hide();
        else return;
        event.preventDefault();
    });
}

globalThis.document?.querySelectorAll('[data-chart]').forEach(renderChart);
