import assert from 'node:assert/strict';
import { test } from 'vitest';
import {
  FSDataInputStream,
  FSDataOutputStream,
  HadoopRpcClient,
  HadoopRpcServer,
} from 'hadoop-typescript';

for (const Resource of [FSDataInputStream, FSDataOutputStream, HadoopRpcServer]) {
  test(`${Resource.name} forwards close failures on disposal`, async () => {
    const resource = Object.create(Resource.prototype);
    const failure = new Error('Cleanup failed');
    let calls = 0;
    resource.close = async () => {
      calls++;
      throw failure;
    };
    await assert.rejects(resource[Symbol.asyncDispose](), error => error === failure);
    assert.equal(calls, 1);
  });
}

test('HadoopRpcClient forwards close failures on disposal', () => {
  const resource = Object.create(HadoopRpcClient.prototype);
  const failure = new Error('Cleanup failed');
  let calls = 0;
  resource.close = () => {
    calls++;
    throw failure;
  };
  assert.throws(() => resource[Symbol.dispose](), error => error === failure);
  assert.equal(calls, 1);
});
