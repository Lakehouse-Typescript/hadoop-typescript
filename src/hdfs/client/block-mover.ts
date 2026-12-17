import { openHdfsDataTransfer, type HdfsDataTransferProtection } from '../protocol/data-transfer-sasl.js';
import { writeDataNodeSocket } from '../protocol/data-node-transport.js';
import { checkHdfsBlockMoveResponse, encodeHdfsReplaceBlockRequest } from '../protocol/block-move.js';
import type { HdfsDataNodeInfo, HdfsLocatedBlock, HdfsStorageType } from '../protocol/block-locations.js';

export interface HdfsBlockMoveOptions {
  readonly connectTimeoutMs?: number;
  readonly socketTimeoutMs?: number;
  readonly signal?: AbortSignal;
  readonly dataTransferProtection?: HdfsDataTransferProtection;
  readonly useDataNodeHostName?: boolean;
}

/** Requests a target DataNode to copy a replica from its source storage. */
export async function moveHdfsBlock(
  block: HdfsLocatedBlock, source: HdfsDataNodeInfo, target: HdfsDataNodeInfo,
  storageType: HdfsStorageType, storageId: string | undefined, options: HdfsBlockMoveOptions = {},
): Promise<void> {
  const { socket, input } = await openHdfsDataTransfer({
    host: options.useDataNodeHostName ? target.hostName : target.ipAddress, port: target.xferPort,
    connectTimeoutMs: options.connectTimeoutMs ?? 20_000, socketTimeoutMs: options.socketTimeoutMs ?? 60_000,
    ...(options.signal === undefined ? {} : { signal: options.signal }),
  }, block.blockToken, options.dataTransferProtection);
  try {
    await writeDataNodeSocket(socket, encodeHdfsReplaceBlockRequest(block, source, storageType, storageId));
    while (checkHdfsBlockMoveResponse(await input.readDelimitedMessage(1024 * 1024)) === 'inProgress') {
      // DataNodes can send progress responses during a long copy.
    }
  } finally {
    socket.destroy();
  }
}
