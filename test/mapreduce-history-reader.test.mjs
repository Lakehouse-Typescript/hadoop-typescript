import avro from 'avsc';
import { expect, it } from 'vitest';
import { readHadoopJobHistory } from '../src/mapreduce/history/hadoop-history-format.js';

const schema = {
  type: 'record', name: 'Event', fields: [
    { name: 'type', type: 'string' },
    { name: 'event', type: [{ type: 'record', name: 'Task', fields: [{ name: 'msg', type: 'string' }] }] },
  ],
};
const codec = avro.Type.forSchema(schema, { wrapUnions: 'always' });

async function read(data, size) {
  let offset = 0;
  let closed = false;
  const fs = {
    async open() {
      return {
        async read(buffer) {
          if (offset === data.length) {return -1;}
          const count = data.copy(buffer, 0, offset, offset + size);
          offset += count;
          return count;
        },
        async close() { closed = true; },
      };
    },
  };
  const events = [];
  try {
    for await (const event of readHadoopJobHistory(fs, 'history')) {events.push(event.datum.msg);}
    return events;
  } finally {
    expect(closed).toBe(true);
  }
}

for (const format of ['Json', 'Binary']) {
  it('keeps fragmented Avro-' + format + ' events across history buffer boundaries', async () => {
    const messages = ['first', '🌍'.repeat(70_000), 'last'];
    const records = messages.map((msg) => {
      const row = { type: 'TASK', event: { Task: { msg } } };
      return format === 'Binary' ? codec.toBuffer(row) : Buffer.from(JSON.stringify(row) + '\n');
    });
    const data = Buffer.concat([Buffer.from('Avro-' + format + '\n' + JSON.stringify(schema) + '\n'), ...records]);
    for (const size of [97, 65536]) {expect(await read(data, size)).toEqual(messages);}
    await expect(read(data.subarray(0, -1), 4096)).rejects.toThrow('Truncated');
  });
}

it('bounds fragmented headers and closes stalled streams', async () => {
  await expect(read(Buffer.alloc(1024 * 1024 + 1, 97), 4096)).rejects.toThrow('size limit');
  await expect(read(Buffer.from('Avro-Json\n'), 0)).rejects.toThrow('no progress');
});
