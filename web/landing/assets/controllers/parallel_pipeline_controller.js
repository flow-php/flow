/* stimulusFetch: 'lazy' */
import {Controller} from '@hotwired/stimulus';

const MAX_WORKERS = 10;
/* Seconds between two joined rows of one worker. More workers deliver more rows in the same time. */
const PACE = 2.4;
const JOIN_WAIT = PACE / 2;
const PARTS = 8;
const SPEED = .085;
const COLUMNS = { lane: .165, worker: .205, filter: .3, total: .385, shuffleFrom: .43, shuffleTo: .6, join: .635, due: .715, select: .792, write: .835 };
const STEPS = [[COLUMNS.filter, 'filter'], [COLUMNS.total, 'withColumn'], [COLUMNS.join, 'join'], [COLUMNS.due, 'withColumn'], [COLUMNS.select, 'select']];
const FONT = '"Paper Mono Variable", ui-monospace, monospace';
const COLORS = {
    dark: { surface: '#262431', border: '#4a4757', line: '#3b3847', faint: '#2f2c3a', ink: '#ffffff', muted: '#a5a2b0', order: '#806dfe', payment: '#ff5547', added: '#cfc6ff', empty: '#3b3847' },
    light: { surface: '#ffffff', border: '#b9c4d6', line: '#b9c4d6', faint: '#d0d9e7', ink: '#0f172a', muted: '#475569', order: '#6d59f0', payment: '#ff5547', added: '#b6a9ff', empty: '#dde4ef' },
};
const ROWS = {
    order: ['order', 'order', 'order'],
    orderWithTotal: ['order', 'order', 'order', 'added'],
    payment: ['payment', 'payment'],
    joined: ['order', 'order', 'order', 'added', 'payment', 'payment'],
    joinedWithDue: ['order', 'order', 'order', 'added', 'payment', 'payment', 'added'],
    selected: ['order', 'order', 'added', 'payment', 'added'],
};
const ease = (value) => { const v = Math.min(1, Math.max(0, value)); return v * v * (3 - 2 * v); };
const mix = (from, to, value) => from + (to - from) * value;
const approach = (from, to, seconds) => Math.abs(to - from) < .002 ? to : mix(from, to, Math.min(1, seconds * 7));

export default class extends Controller
{
    static targets = ['canvas', 'button', 'count', 'less', 'more', 'title', 'code'];
    static values = { workers: { type: Number, default: 4 } };

    connect() {
        this.canvas = this.canvasTarget;
        this.screen = this.canvas.getContext('2d');
        this.brush = this.screen;
        this.lines = document.createElement('canvas');
        this.nodes = document.createElement('canvas');
        this.visible = false;
        this.frame = this.frame.bind(this);

        const redraw = () => {
            if (this.canvas.clientWidth === 0) {
                return;
            }
            this.layout();
            this.draw();
        };

        this.motion = matchMedia('(prefers-reduced-motion: reduce)');
        this.playing = !this.motion.matches;
        this.time = 0;
        this.shown = Array.from({ length: MAX_WORKERS }, (_, worker) => worker < this.workersValue ? 1 : 0);
        this.parts = Array.from({ length: MAX_WORKERS }, (_, worker) => ({ done: 2 + (worker * 3) % 5, width: 2 + (worker * 3) % 5 }));
        this.read = 14;
        this.seed();
        this.motionChanged = () => {
            this.playing = !this.motion.matches;
            this.update();
        };
        this.motion.addEventListener('change', this.motionChanged);
        this.resizes = new ResizeObserver(redraw);
        this.resizes.observe(this.canvas);
        this.themes = new MutationObserver(redraw);
        this.themes.observe(document.documentElement, { attributes: true, attributeFilter: ['data-theme'] });
        this.visibility = new IntersectionObserver((entries) => {
            this.visible = entries.at(-1).isIntersecting;
            this.update();
        });
        this.visibility.observe(this.canvas);
        document.fonts.load(`500 13px ${FONT}`).then(redraw);
        redraw();
    }

    disconnect() {
        cancelAnimationFrame(this.request);
        this.resizes.disconnect();
        this.themes.disconnect();
        this.visibility.disconnect();
        this.motion.removeEventListener('change', this.motionChanged);
    }

    toggle() {
        this.playing = !this.playing;
        this.update();
    }

    add() { this.change(this.workersValue + 1); }

    remove() { this.change(this.workersValue - 1); }

    change(workers) {
        if (workers < 1 || workers > MAX_WORKERS) {
            return;
        }
        for (let worker = this.workersValue; worker < workers; worker++) {
            this.parts[worker] = { done: 0, width: 0 };
        }
        this.workersValue = workers;

        const label = `${workers} ${workers === 1 ? 'worker' : 'workers'}`, box = this.codeTarget.querySelector('[data-clipboard-text]');
        this.countTarget.textContent = label;
        this.titleTarget.textContent = label;
        this.lessTarget.disabled = workers === 1;
        this.moreTarget.disabled = workers === MAX_WORKERS;
        box.dataset.clipboardText = box.dataset.clipboardText.replace(/slots: \d+/, `slots: ${workers}`);

        if (this.playing) {
            this.replan();
        } else {
            this.shown = this.shown.map((_, worker) => worker < workers ? 1 : 0);
            this.seed();
            this.layers();
            this.draw();
        }
    }

    seed() {
        this.rows = [];
        this.next = this.time - 6;
        this.worker = 0;
        this.plan();
    }

    /* Rows that are on their way stay. Rows that lost their worker, or did not leave the file yet, are planned again. */
    replan() {
        const visible = this.time + (COLUMNS.join - this.card.width / this.width) / SPEED, kept = (lane) => lane < this.workersValue;
        this.rows = this.rows.filter((row) => row.at <= visible && kept(row.target) && (row.kind === 'dropped' || this.time > row.at + JOIN_WAIT || (kept(row.orderLane) && kept(row.paymentLane))));
        this.next = Math.max(visible, ...this.rows.map((row) => row.at + PACE / this.workersValue));
        this.worker %= this.workersValue;
        this.plan();
    }

    plan() {
        while (this.next < this.time + COLUMNS.join / SPEED + 1) {
            const target = this.worker, at = Math.max(this.next, ...this.rows.filter((row) => row.kind === 'row' && row.target === target).map((row) => row.at + PACE * .9));
            this.rows.push({ kind: 'row', at, target, orderLane: this.freeLane(at), paymentLane: this.freeLane(at + JOIN_WAIT) });
            this.worker = (target + 1) % this.workersValue;
            this.next = at + PACE / this.workersValue;
            if (Math.random() < .3) {
                const gap = at + PACE / this.workersValue / 2, lane = this.freeLane(gap);
                if (this.distance(lane, gap) > .5) {
                    this.rows.push({ kind: 'dropped', at: gap, target: lane, source: Math.random() < .5 ? 'order' : 'payment' });
                }
            }
        }
    }

    distance(lane, at) {
        let nearest = PACE;
        for (const row of this.rows) {
            const times = row.kind === 'dropped' ? (row.target === lane ? [row.at] : []) : [...(row.orderLane === lane ? [row.at] : []), ...(row.paymentLane === lane ? [row.at + JOIN_WAIT] : [])];
            for (const time of times) {
                nearest = Math.min(nearest, Math.abs(time - at));
            }
        }

        return nearest;
    }

    freeLane(at) {
        const lanes = Array.from({ length: this.workersValue }, (_, lane) => ({ lane, distance: this.distance(lane, at) }));
        const free = lanes.filter(({ distance }) => distance >= .85);

        return free.length > 0 ? free[Math.floor(Math.random() * free.length)].lane : lanes.sort((a, b) => b.distance - a.distance)[0].lane;
    }

    update() {
        this.buttonTarget.textContent = this.playing ? 'Pause animation' : 'Play animation';
        cancelAnimationFrame(this.request);
        this.last = null;
        if (this.visible && this.playing) {
            this.request = requestAnimationFrame(this.frame);
        }
    }

    frame(now) {
        if (this.last !== null) {
            this.advance(Math.min(.05, (now - this.last) / 1000));
        }
        this.last = now;
        this.draw();
        this.request = requestAnimationFrame(this.frame);
    }

    advance(seconds) {
        this.time += seconds;
        this.read += seconds * this.workersValue / PACE;
        this.plan();

        const travel = (1 - this.card.width / this.width - COLUMNS.join) / SPEED;
        this.rows = this.rows.filter((row) => {
            if (row.kind === 'dropped') {
                return this.time < row.at;
            }
            if (this.time < row.at + JOIN_WAIT + travel) {
                return true;
            }
            if (!row.written) {
                row.written = true;
                const parts = this.parts[row.target];
                parts.done = parts.done === PARTS ? 1 : parts.done + 1;
            }

            return this.time < row.at + JOIN_WAIT + travel + .4;
        });
        this.parts.forEach((parts) => { parts.width = approach(parts.width, parts.done, seconds); });

        const shown = this.shown.map((value, worker) => approach(value, worker < this.workersValue ? 1 : 0, seconds));
        if (shown.some((value, worker) => value !== this.shown[worker])) {
            this.shown = shown;
            this.layers();
        }
    }

    layout() {
        this.width = this.canvas.clientWidth;
        this.height = this.canvas.clientHeight;
        this.ratio = Math.min(2, window.devicePixelRatio || 1);
        this.colors = COLORS[document.documentElement.dataset.theme === 'dark' ? 'dark' : 'light'];
        this.fontSize = this.width < 1000 ? 11 : 13;
        this.card = { width: this.width < 1000 ? 96 : 146, height: 104 };
        this.canvas.width = Math.round(this.width * this.ratio);
        this.canvas.height = Math.round(this.height * this.ratio);
        this.screen.setTransform(this.ratio, 0, 0, this.ratio, 0, 0);
        this.layers();
    }

    layers() {
        for (const canvas of [this.lines, this.nodes]) {
            canvas.width = this.canvas.width;
            canvas.height = this.canvas.height;
        }
        this.on(this.lines, () => this.drawLines());
        this.on(this.nodes, () => this.drawNodes());
    }

    on(canvas, paint) {
        this.brush = canvas.getContext('2d');
        this.brush.setTransform(this.ratio, 0, 0, this.ratio, 0, 0);
        paint();
        this.brush = this.screen;
    }

    column(name) { return COLUMNS[name] * this.width; }

    pitch() { return (this.height - 64) / Math.max(1, this.shown.reduce((sum, value) => sum + value, 0)); }

    lane(worker) {
        return 56 + this.pitch() * (this.shown.slice(0, worker).reduce((sum, value) => sum + value, 0) + this.shown[worker] / 2);
    }

    lanes() { return [...this.shown.keys()].filter((worker) => this.shown[worker] > 0); }

    cardY(index) { return 56 + (this.height - 64) * (index * 2 + 1) / 4; }

    text(text, x, y, color, align = 'center', size = this.fontSize) {
        this.brush.font = `500 ${size}px ${FONT}`;
        this.brush.textAlign = align;
        this.brush.fillStyle = color;
        this.brush.fillText(text, x, y);
    }

    panel(x, y, width, height, radius) {
        this.brush.beginPath();
        this.brush.roundRect(x, y, width, height, radius);
        this.brush.fillStyle = this.colors.surface;
        this.brush.fill();
        this.brush.strokeStyle = this.colors.border;
        this.brush.lineWidth = 1;
        this.brush.stroke();
    }

    curve(x0, y0, x1, y1, color) {
        this.brush.beginPath();
        this.brush.moveTo(x0, y0);
        for (let step = 1; step <= 24; step++) {
            this.brush.lineTo(mix(x0, x1, step / 24), mix(y0, y1, ease(step / 24)));
        }
        this.brush.strokeStyle = color;
        this.brush.lineWidth = 1;
        this.brush.stroke();
    }

    drawLines() {
        const right = this.width - this.card.width;
        for (const worker of this.lanes()) {
            const y = this.lane(worker);
            this.brush.globalAlpha = this.shown[worker];
            for (let file = 0; file < 2; file++) {
                this.curve(this.card.width, this.cardY(file), this.column('lane'), y, this.colors.faint);
                this.curve(this.column('write'), y, right, this.cardY(file), this.colors.faint);
            }
            this.curve(this.column('lane'), y, this.column('shuffleFrom'), y, this.colors.line);
            this.curve(this.column('shuffleTo'), y, this.column('write'), y, this.colors.line);
            for (const target of this.lanes()) {
                this.brush.globalAlpha = this.shown[worker] * this.shown[target] * Math.min(1, 5 / this.workersValue);
                this.curve(this.column('shuffleFrom'), y, this.column('shuffleTo'), this.lane(target), this.colors.line);
            }
        }
        this.brush.globalAlpha = 1;
        for (const [x, name] of STEPS) {
            this.text(name, x * this.width, 24, this.colors.ink);
        }
        this.text('shuffle', (this.column('shuffleFrom') + this.column('shuffleTo')) / 2, 24, this.colors.ink);
        this.text('read', (this.card.width + this.column('lane')) / 2, 24, this.colors.ink);
        this.text('write', (this.column('write') + right) / 2, 24, this.colors.ink);
    }

    drawNodes() {
        const pill = this.fontSize * 5.9, node = Math.min(30, this.pitch() * .8), pillHeight = Math.min(26, this.pitch() * .72);
        for (const worker of this.lanes()) {
            const y = this.lane(worker);
            this.brush.globalAlpha = this.shown[worker];
            this.panel(this.column('worker') - pill / 2, y - pillHeight / 2, pill, pillHeight, pillHeight / 2);
            this.text(`worker ${worker + 1}`, this.column('worker'), y + this.fontSize * .33, this.colors.muted, 'center', this.fontSize - 1);
            for (const [x, name] of STEPS) {
                this.panel(x * this.width - node / 2, y - node / 2, node, node, 7);
                this.icon(name, x * this.width, y);
            }
        }
        this.brush.globalAlpha = 1;
        for (const [index, name] of ['orders.csv', 'payments.csv'].entries()) {
            this.fileCard(0, index, name);
        }
        for (const [index, name] of ['parquet/', 'csv/'].entries()) {
            this.fileCard(this.width - this.card.width, index, name);
        }
    }

    fileCard(x, index, name) {
        const y = this.cardY(index) - this.card.height / 2;
        this.panel(x + .5, y, this.card.width - 1, this.card.height, 10);
        this.text(name, x + 11, y + 22, this.colors.ink, 'left', this.fontSize - (this.width < 1000 ? 1 : 0));
    }

    icon(name, x, y) {
        const c = this.brush;
        c.beginPath();
        if (name === 'filter') {
            [6, 4, 1.5].forEach((half, row) => { c.moveTo(x - half, y - 4.5 + row * 4.5); c.lineTo(x + half, y - 4.5 + row * 4.5); });
        } else if (name === 'withColumn') {
            c.moveTo(x - 5, y); c.lineTo(x + 5, y); c.moveTo(x, y - 5); c.lineTo(x, y + 5);
        } else if (name === 'join') {
            c.arc(x - 2.8, y, 4.8, 0, Math.PI * 2); c.moveTo(x + 7.6, y); c.arc(x + 2.8, y, 4.8, 0, Math.PI * 2);
        } else {
            c.moveTo(x - 5, y - 5); c.lineTo(x - 5, y + 5); c.moveTo(x, y - 5); c.lineTo(x, y + 5); c.moveTo(x + 5, y + 4); c.lineTo(x + 5, y + 5);
        }
        c.strokeStyle = this.colors.muted;
        c.lineWidth = 1.5;
        c.lineCap = 'round';
        c.lineJoin = 'round';
        c.stroke();
    }

    row(columns, x, y, alpha = 1) {
        const c = this.brush, size = this.width < 1000 ? 4 : 5, left = x - (columns.length * (size + 1) - 1) / 2;
        c.globalAlpha = alpha;
        columns.forEach((color, index) => {
            c.fillStyle = this.colors[color];
            c.fillRect(left + index * (size + 1), y - 7, size, 14);
        });
        c.globalAlpha = 1;
    }

    /* Left of the shuffle every block moves at one speed, so its place follows from the time it reaches the join. */
    source(kind, lane, target, arrival, dropped = false) {
        const x = this.column('join') + Math.min(0, this.time - arrival) * SPEED * this.width;
        if (x < this.card.width - 20) {
            return;
        }
        const read = ease((x - this.card.width) / (this.column('lane') - this.card.width));
        const shuffled = ease((x - this.column('shuffleFrom')) / (this.column('shuffleTo') - this.column('shuffleFrom')));
        const y = mix(mix(this.cardY(kind === 'order' ? 0 : 1), this.lane(lane), read), this.lane(target), shuffled);
        if (dropped && x > this.column('filter')) {
            const gone = (x - this.column('filter')) / (.05 * this.width);
            if (gone < 1) {
                this.row(ROWS[kind], this.column('filter'), y + 8 + ease(gone) * 26, 1 - gone);
            }

            return;
        }
        this.row(kind === 'order' && x > this.column('total') ? ROWS.orderWithTotal : ROWS[kind], x, y);
    }

    joined(worker, x) {
        const right = this.width - this.card.width;
        if (x > right + 24) {
            return;
        }
        const columns = x > this.column('select') ? ROWS.selected : x > this.column('due') ? ROWS.joinedWithDue : ROWS.joined;
        if (x < this.column('write')) {
            this.row(columns, x, this.lane(worker));

            return;
        }
        for (let file = 0; file < 2; file++) {
            this.row(columns, x, mix(this.lane(worker), this.cardY(file), ease((x - this.column('write')) / (right - this.column('write')))));
        }
    }

    drawInputs() {
        const perRow = this.width < 1000 ? 6 : 10, cells = perRow * 4, read = this.read;
        for (const [index, kind] of ['order', 'payment'].entries()) {
            const size = (this.card.width - 22 + 3) / perRow, position = (read + index * cells / 2) % (cells + 4);
            for (let cell = 0; cell < cells; cell++) {
                const full = position > cells ? ease((position - cells) / 4 * 2 - cell / cells) : 1 - ease(position - cell);
                const x = 11 + (cell % perRow) * size, y = this.cardY(index) - this.card.height / 2 + 36 + Math.floor(cell / perRow) * 14;
                this.brush.fillStyle = this.colors.empty;
                this.brush.fillRect(x, y, size - 3, 10);
                this.brush.globalAlpha = full;
                this.brush.fillStyle = this.colors[kind];
                this.brush.fillRect(x, y, size - 3, 10);
                this.brush.globalAlpha = 1;
            }
        }
    }

    drawOutputs() {
        const left = this.width - this.card.width + 11, width = this.card.width - 22, pitch = 56 / Math.max(4, this.shown.reduce((sum, value) => sum + value, 0));
        let offset = 0;
        for (const worker of this.lanes()) {
            const filled = this.parts[worker].width / PARTS, height = pitch * .72;
            this.brush.globalAlpha = this.shown[worker];
            for (let file = 0; file < 2; file++) {
                const y = this.cardY(file) - this.card.height / 2 + 36 + offset;
                this.brush.fillStyle = this.colors.empty;
                this.brush.fillRect(left, y, width, height);
                this.brush.fillStyle = this.colors.order;
                this.brush.fillRect(left, y, width * filled * .6, height);
                this.brush.fillStyle = this.colors.payment;
                this.brush.fillRect(left + width * filled * .6, y, width * filled * .4, height);
            }
            offset += pitch * this.shown[worker];
        }
        this.brush.globalAlpha = 1;
    }

    draw() {
        this.brush.clearRect(0, 0, this.width, this.height);
        this.brush.drawImage(this.lines, 0, 0, this.width, this.height);

        for (const row of this.rows) {
            const paid = row.at + JOIN_WAIT;
            if (row.kind === 'dropped') {
                this.source(row.source, row.target, row.target, row.at, true);
            } else if (this.time < paid) {
                this.source('order', row.orderLane, row.target, row.at);
                this.source('payment', row.paymentLane, row.target, paid);
            } else {
                this.joined(row.target, this.column('join') + (this.time - paid) * SPEED * this.width);
            }
        }

        this.brush.drawImage(this.nodes, 0, 0, this.width, this.height);
        this.drawInputs();
        this.drawOutputs();
    }
}
