import assert from 'node:assert/strict';
import test from 'node:test';
import { stackedBar, tooltipRows } from '../assets/charts.js';

test('a single queue shows zero while multi-queue summaries omit empty queues', () => {
    const empty = { label: 'default', data: [0] };
    const busy = { label: 'emails', data: [3] };
    assert.deepEqual(tooltipRows('queue-length-chart', [empty], 0), [{ ...empty, value: 0 }]);
    assert.deepEqual(tooltipRows('queue-length-chart', [empty, busy], 0), [{ ...busy, value: 3 }]);
    assert.deepEqual(tooltipRows('processed-chart', [empty], 0, 0), []);
    assert.deepEqual(tooltipRows('executions-chart', [empty], 0, 0), [
        { ...empty, value: 0 },
        { label: 'Total', value: 0 },
    ]);
});

test('twenty one-job segments stay shorter than a single 1,000-job segment', () => {
    const workers = Array.from({ length: 20 }, (_, i) => ({
        color: `worker-${i}`,
        data: [1, i === 0 ? 1000 : 0],
    }));
    const small = stackedBar(workers, 0, 10000);
    const large = stackedBar(workers, 1, 10000);
    assert.ok(small.segments.every((segment) => segment.height === 0.016));
    assert.equal(small.segments.at(-1).y, 160 - 0.32);
    assert.equal(large.segments[0].height, 16);
    assert.equal(large.segments.at(-1).y, 160 - 16);
    assert.deepEqual(small.markers, workers.map((worker) => worker.color));
    assert.deepEqual(large.markers, []);
});
