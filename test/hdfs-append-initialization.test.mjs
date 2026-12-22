import { afterEach, expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HdfsNameNodeClient } from '../src/hdfs/client/name-node-client.js';

function client() {
  return HdfsNameNodeClient.fromTransport({ transport: { callProtobuf: vi.fn(), close() {} },
    configuration: new HdfsConfiguration(), effectiveUser: 'user03', tokenEndpoint: { host: 'localhost', port: 8020 } });
}

function status({ directory = false, striped = false, length = 20n } = {}) {
  return { isDirectory: () => directory, isErasureCoded: () => striped, isEncrypted: () => false,
    getLen: () => length, getFileId: () => 12n, getBlockSize: () => 1024n };
}

afterEach(() => vi.restoreAllMocks());

it('rejects append requests for missing files, directories and incomplete striped options', async () => {
  const fs = client();
  const info = vi.spyOn(fs, 'getFileInfo').mockResolvedValueOnce(undefined)
    .mockResolvedValueOnce(status({ directory: true })).mockResolvedValueOnce(status({ striped: true }));
  const append = vi.spyOn(fs, 'append');
  try {
    await expect(fs.appendOutputStream('/missing')).rejects.toThrow(/does not exist/);
    await expect(fs.appendOutputStream('/directory')).rejects.toThrow(/directory/);
    await expect(fs.appendOutputStream('/striped', { newBlock: false })).rejects.toThrow(/new block group/);
    expect(append).not.toHaveBeenCalled();
  } finally { info.mockRestore(); append.mockRestore(); fs.close(); }
});

it('closes an append lease when initialization cannot resolve the last block', async () => {
  const fs = client();
  vi.spyOn(fs, 'getFileInfo').mockResolvedValue(status());
  vi.spyOn(fs, 'append').mockResolvedValue({ fileStatus: status() });
  vi.spyOn(fs, 'getBlockLocations').mockResolvedValue(undefined);
  const complete = vi.spyOn(fs, 'complete').mockResolvedValueOnce(true).mockResolvedValueOnce(false);
  try {
    await expect(fs.appendOutputStream('/file')).rejects.toThrow(/no last block/);
    const error = await fs.appendOutputStream('/file').catch(value => value);
    expect(error.message).toMatch(/could not be closed/);
    expect(error.cause.errors).toHaveLength(2);
    expect(complete).toHaveBeenCalledTimes(2);
  } finally { fs.close(); }
});
