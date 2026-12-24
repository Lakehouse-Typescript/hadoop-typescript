import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import { decodeHdfsErasureCodingPolicyProto, type HdfsErasureCodingPolicy } from './erasure-coding-policy.js';
import { getHdfsStripedInternalBlockId, getHdfsStripedInternalBlockLength } from './erasure-coding-codec.js';
import { decodeHdfsFileEncryptionInfo, type HdfsFileEncryptionInfo } from './file-encryption-info.js';

export interface HdfsDataNodeInfo {
  readonly ipAddress: string;
  readonly hostName: string;
  readonly datanodeUuid: string;
  readonly xferPort: number;
  readonly infoPort: number;
  readonly ipcPort: number;
  readonly networkLocation?: string;
  readonly upgradeDomain?: string;
}

export enum HdfsStorageType {
  DISK = 1,
  SSD = 2,
  ARCHIVE = 3,
  RAM_DISK = 4,
  PROVIDED = 5,
  NVDIMM = 6,
}

export interface HdfsBlockToken {
  readonly identifier: Buffer;
  readonly password: Buffer;
  readonly kind: string;
  readonly service: string;
}

export interface HdfsLocatedBlock {
  readonly blockPoolId: string;
  readonly blockId: bigint;
  readonly generationStamp: bigint;
  readonly numBytes: bigint;
  readonly fileOffset: bigint;
  readonly corrupt: boolean;
  readonly blockToken: HdfsBlockToken;
  readonly blockIndices?: Buffer;
  readonly blockTokens?: readonly HdfsBlockToken[];
  readonly locations: readonly HdfsDataNodeInfo[];
  readonly cachedLocations?: readonly boolean[];
  readonly storageTypes: readonly number[];
  readonly storageIds: readonly string[];
}

export interface HdfsLocatedBlocks {
  readonly fileLength: bigint;
  readonly underConstruction: boolean;
  readonly isLastBlockComplete: boolean;
  readonly blocks: readonly HdfsLocatedBlock[];
  readonly lastBlock?: HdfsLocatedBlock;
  readonly fileEncryptionInfo?: HdfsFileEncryptionInfo;
  readonly erasureCodingPolicy?: HdfsErasureCodingPolicy;
}

export function decodeGetBlockLocationsResponse(data: Uint8Array): HdfsLocatedBlocks | undefined {
  const reader = new ProtobufReader(data);
  let locatedBlocks: HdfsLocatedBlocks | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) locatedBlocks = decodeLocatedBlocks(reader.readMessage(field));
    else reader.skipField(field);
  }
  return locatedBlocks;
}

export function decodeLocatedBlock(data: Uint8Array): HdfsLocatedBlock {
  return decodeLocatedBlockMessage(new ProtobufReader(data));
}

export function expandHdfsStripedBlockGroup(
  blockGroup: HdfsLocatedBlock,
  policy: HdfsErasureCodingPolicy,
): readonly (HdfsLocatedBlock | undefined)[] {
  if (blockGroup.blockIndices === undefined) {
    throw new IOException(`HDFS block ${blockGroup.blockId} does not contain striped block indexes`);
  }
  if (blockGroup.blockIndices.byteLength !== blockGroup.locations.length
    || (blockGroup.blockTokens !== undefined && blockGroup.blockTokens.length !== blockGroup.locations.length)
    || (blockGroup.storageTypes.length !== 0 && blockGroup.storageTypes.length !== blockGroup.locations.length)
    || (blockGroup.storageIds.length !== 0 && blockGroup.storageIds.length !== blockGroup.locations.length)) {
    throw new IOException(`HDFS striped block group ${blockGroup.blockId} has inconsistent location metadata`);
  }
  const internalBlocks: (HdfsLocatedBlock | undefined)[] = Array.from({
    length: policy.schema.dataUnits + policy.schema.parityUnits,
  });
  for (let locationIndex = 0; locationIndex < blockGroup.blockIndices.byteLength; locationIndex += 1) {
    const internalBlockIndex = blockGroup.blockIndices[locationIndex]!;
    if (internalBlockIndex >= internalBlocks.length) {
      throw new IOException(`HDFS striped block group ${blockGroup.blockId} has invalid internal block index ${internalBlockIndex}`);
    }
    const token = blockGroup.blockTokens?.[locationIndex] ?? blockGroup.blockToken;
    const storageType = blockGroup.storageTypes[locationIndex];
    const storageId = blockGroup.storageIds[locationIndex];
    const previous = internalBlocks[internalBlockIndex];
    if (previous !== undefined) {
      internalBlocks[internalBlockIndex] = {
        ...previous,
        blockTokens: [...(previous.blockTokens ?? [previous.blockToken]), token],
        locations: [...previous.locations, blockGroup.locations[locationIndex]!],
        ...(blockGroup.cachedLocations === undefined ? {} : {
          cachedLocations: [...(previous.cachedLocations ?? []), blockGroup.cachedLocations[locationIndex] ?? false],
        }),
        storageTypes: storageType === undefined ? previous.storageTypes : [...previous.storageTypes, storageType],
        storageIds: storageId === undefined ? previous.storageIds : [...previous.storageIds, storageId],
      };
      continue;
    }
    internalBlocks[internalBlockIndex] = {
      blockPoolId: blockGroup.blockPoolId,
      blockId: getHdfsStripedInternalBlockId(blockGroup.blockId, internalBlockIndex, policy),
      generationStamp: blockGroup.generationStamp,
      numBytes: getHdfsStripedInternalBlockLength(blockGroup.numBytes, policy, internalBlockIndex),
      fileOffset: blockGroup.fileOffset,
      corrupt: blockGroup.corrupt,
      blockToken: token,
      blockTokens: [token],
      locations: [blockGroup.locations[locationIndex]!],
      ...(blockGroup.cachedLocations === undefined ? {} : { cachedLocations: [blockGroup.cachedLocations[locationIndex] ?? false] }),
      storageTypes: storageType === undefined ? [] : [storageType],
      storageIds: storageId === undefined ? [] : [storageId],
    };
  }
  return internalBlocks;
}

export function encodeExtendedBlock(block: Pick<HdfsLocatedBlock,
  'blockPoolId' | 'blockId' | 'generationStamp' | 'numBytes'>): Buffer {
  return new ProtobufWriter()
    .writeString(1, block.blockPoolId)
    .writeUInt64(2, block.blockId)
    .writeUInt64(3, block.generationStamp)
    .writeUInt64(4, block.numBytes)
    .toBuffer();
}

export function encodeLocatedBlockProto(block: HdfsLocatedBlock): Buffer {
  const writer = new ProtobufWriter().writeMessage(1, encodeExtendedBlock(block)).writeUInt64(2, block.fileOffset);
  for (const location of block.locations) writer.writeMessage(3, encodeDatanodeInfo(location));
  writer.writeBool(4, block.corrupt).writeMessage(5, encodeBlockToken(block.blockToken));
  if (block.cachedLocations !== undefined && block.cachedLocations.length > 0) {
    writer.writeBytes(6, Buffer.from(block.cachedLocations.map((cached) => cached ? 1 : 0)));
  }
  for (const type of block.storageTypes) writer.writeEnum(7, type);
  for (const id of block.storageIds) writer.writeString(8, id);
  if (block.blockIndices !== undefined) writer.writeBytes(9, block.blockIndices);
  for (const token of block.blockTokens ?? []) writer.writeMessage(10, encodeBlockToken(token));
  return writer.toBuffer();
}

export function encodeBlockToken(token: HdfsBlockToken): Buffer {
  return new ProtobufWriter().writeBytes(1, token.identifier).writeBytes(2, token.password)
    .writeString(3, token.kind).writeString(4, token.service).toBuffer();
}

export function encodeDatanodeId(node: HdfsDataNodeInfo): Buffer {
  return new ProtobufWriter()
    .writeString(1, node.ipAddress)
    .writeString(2, node.hostName)
    .writeString(3, node.datanodeUuid)
    .writeUInt32(4, node.xferPort)
    .writeUInt32(5, node.infoPort)
    .writeUInt32(6, node.ipcPort)
    .toBuffer();
}

export function encodeDatanodeInfo(node: HdfsDataNodeInfo): Buffer {
  const writer = new ProtobufWriter().writeMessage(1, encodeDatanodeId(node));
  if (node.networkLocation !== undefined) writer.writeString(8, node.networkLocation);
  if (node.upgradeDomain !== undefined) writer.writeString(14, node.upgradeDomain);
  return writer.toBuffer();
}

export function decodeLocatedBlocks(reader: ProtobufReader): HdfsLocatedBlocks {
  let fileLength: bigint | undefined;
  let underConstruction: boolean | undefined;
  let isLastBlockComplete: boolean | undefined;
  let erasureCodingPolicy: HdfsErasureCodingPolicy | undefined;
  let fileEncryptionInfo: HdfsFileEncryptionInfo | undefined;
  const blocks: HdfsLocatedBlock[] = [];
  let lastBlock: HdfsLocatedBlock | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: fileLength = reader.readUInt64(field); break;
      case 2: blocks.push(decodeLocatedBlockMessage(reader.readMessage(field))); break;
      case 3: underConstruction = reader.readBool(field); break;
      case 4: lastBlock = decodeLocatedBlockMessage(reader.readMessage(field)); break;
      case 5: isLastBlockComplete = reader.readBool(field); break;
      case 6: fileEncryptionInfo = decodeHdfsFileEncryptionInfo(reader.readBytes(field)); break;
      case 7: erasureCodingPolicy = decodeHdfsErasureCodingPolicyProto(reader.readBytes(field)); break;
      default: reader.skipField(field);
    }
  }
  if (fileLength === undefined || underConstruction === undefined || isLastBlockComplete === undefined) {
    throw new IOException('LocatedBlocksProto is missing required fields');
  }
  return {
    fileLength,
    underConstruction,
    isLastBlockComplete,
    blocks,
    ...(lastBlock === undefined ? {} : { lastBlock }),
    ...(fileEncryptionInfo === undefined ? {} : { fileEncryptionInfo }),
    ...(erasureCodingPolicy === undefined ? {} : { erasureCodingPolicy }),
  };
}

function decodeLocatedBlockMessage(reader: ProtobufReader): HdfsLocatedBlock {
  let block: { blockPoolId: string; blockId: bigint; generationStamp: bigint; numBytes: bigint } | undefined;
  let fileOffset: bigint | undefined;
  let corrupt: boolean | undefined;
  let blockToken: HdfsBlockToken | undefined;
  let blockIndices: Buffer | undefined;
  const locations: HdfsDataNodeInfo[] = [];
  const cachedLocations: boolean[] = [];
  const blockTokens: HdfsBlockToken[] = [];
  const storageTypes: number[] = [];
  const storageIds: string[] = [];
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: block = decodeExtendedBlock(reader.readMessage(field)); break;
      case 2: fileOffset = BigInt.asIntN(64, reader.readUInt64(field)); break;
      case 3: locations.push(decodeDatanodeInfo(reader.readMessage(field))); break;
      case 4: corrupt = reader.readBool(field); break;
      case 5: blockToken = decodeToken(reader.readMessage(field)); break;
      case 6: {
        if (field.wireType === 2) {
          const packed = new ProtobufReader(reader.readBytes(field));
          while (!packed.isAtEnd) cachedLocations.push(packed.readRawVarint() !== 0n);
        } else cachedLocations.push(reader.readBool(field));
        break;
      }
      case 7: storageTypes.push(reader.readEnum(field)); break;
      case 8: storageIds.push(reader.readString(field)); break;
      case 9: blockIndices = reader.readBytes(field); break;
      case 10: blockTokens.push(decodeToken(reader.readMessage(field))); break;
      default: reader.skipField(field);
    }
  }
  if (block === undefined || fileOffset === undefined || corrupt === undefined || blockToken === undefined) {
    throw new IOException('LocatedBlockProto is missing required fields');
  }
  if (blockIndices !== undefined && (blockIndices.byteLength !== locations.length
    || (blockTokens.length !== 0 && blockTokens.length !== blockIndices.byteLength))) {
    throw new IOException('Striped LocatedBlockProto has inconsistent block indices, tokens, and locations');
  }
  return {
    ...block,
    fileOffset,
    corrupt,
    blockToken,
    ...(blockIndices === undefined ? {} : { blockIndices }),
    ...(blockTokens.length === 0 ? {} : { blockTokens }),
    locations,
    ...(cachedLocations.length === 0 ? {} : { cachedLocations }),
    storageTypes,
    storageIds,
  };
}

export function decodeExtendedBlock(reader: ProtobufReader): {
  blockPoolId: string;
  blockId: bigint;
  generationStamp: bigint;
  numBytes: bigint;
} {
  let blockPoolId: string | undefined;
  let blockId: bigint | undefined;
  let generationStamp: bigint | undefined;
  let numBytes = 0n;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: blockPoolId = reader.readString(field); break;
      case 2: blockId = reader.readUInt64(field); break;
      case 3: generationStamp = reader.readUInt64(field); break;
      case 4: numBytes = reader.readUInt64(field); break;
      default: reader.skipField(field);
    }
  }
  if (blockPoolId === undefined || blockId === undefined || generationStamp === undefined) {
    throw new IOException('ExtendedBlockProto is missing required fields');
  }
  return { blockPoolId, blockId, generationStamp, numBytes };
}

export function decodeDatanodeInfo(reader: ProtobufReader): HdfsDataNodeInfo {
  let id: HdfsDataNodeInfo | undefined;
  let networkLocation: string | undefined;
  let upgradeDomain: string | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) id = decodeDatanodeId(reader.readMessage(field));
    else if (field.fieldNumber === 8) networkLocation = reader.readString(field);
    else if (field.fieldNumber === 14) upgradeDomain = reader.readString(field);
    else reader.skipField(field);
  }
  if (id === undefined) throw new IOException('DatanodeInfoProto is missing required field id');
  return {
    ...id,
    ...(networkLocation === undefined ? {} : { networkLocation }),
    ...(upgradeDomain === undefined ? {} : { upgradeDomain }),
  };
}

export function decodeDatanodeId(reader: ProtobufReader): HdfsDataNodeInfo {
  let ipAddress: string | undefined;
  let hostName: string | undefined;
  let datanodeUuid: string | undefined;
  let xferPort: number | undefined;
  let infoPort: number | undefined;
  let ipcPort: number | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: ipAddress = reader.readString(field); break;
      case 2: hostName = reader.readString(field); break;
      case 3: datanodeUuid = reader.readString(field); break;
      case 4: xferPort = reader.readUInt32(field); break;
      case 5: infoPort = reader.readUInt32(field); break;
      case 6: ipcPort = reader.readUInt32(field); break;
      default: reader.skipField(field);
    }
  }
  if (ipAddress === undefined || hostName === undefined || datanodeUuid === undefined
    || xferPort === undefined || infoPort === undefined || ipcPort === undefined) {
    throw new IOException('DatanodeIDProto is missing required fields');
  }
  return { ipAddress, hostName, datanodeUuid, xferPort, infoPort, ipcPort };
}

function decodeToken(reader: ProtobufReader): HdfsBlockToken {
  let identifier: Buffer | undefined;
  let password: Buffer | undefined;
  let kind: string | undefined;
  let service: string | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: identifier = reader.readBytes(field); break;
      case 2: password = reader.readBytes(field); break;
      case 3: kind = reader.readString(field); break;
      case 4: service = reader.readString(field); break;
      default: reader.skipField(field);
    }
  }
  if (identifier === undefined || password === undefined || kind === undefined || service === undefined) {
    throw new IOException('TokenProto is missing required fields');
  }
  return { identifier, password, kind, service };
}
