import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';

export interface YarnReservationId {
  readonly id: bigint;
  readonly clusterTimestamp: bigint;
}

export function encodeReservationId(reservationId: YarnReservationId): Buffer {
  validateReservationId(reservationId);
  return new ProtobufWriter()
    .writeInt64(1, reservationId.id)
    .writeInt64(2, reservationId.clusterTimestamp)
    .toBuffer();
}

export function decodeReservationId(bytes: Uint8Array): YarnReservationId {
  const reader = new ProtobufReader(bytes);
  let id: bigint | undefined;
  let clusterTimestamp: bigint | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) id = reader.readInt64(field);
    else if (field.fieldNumber === 2) clusterTimestamp = reader.readInt64(field);
    else reader.skipField(field);
  }
  if (id === undefined || clusterTimestamp === undefined) {
    throw new IOException('ReservationIdProto is missing id or cluster_timestamp');
  }
  const reservationId = { id, clusterTimestamp };
  validateReservationId(reservationId);
  return reservationId;
}

export function validateReservationId(reservationId: YarnReservationId): void {
  if (reservationId.id < -0x8000000000000000n || reservationId.id > 0x7fffffffffffffffn) {
    throw new RangeError(`YARN reservation ID number is outside the signed 64-bit range: ${reservationId.id}`);
  }
  if (reservationId.clusterTimestamp < -0x8000000000000000n
    || reservationId.clusterTimestamp > 0x7fffffffffffffffn) {
    throw new RangeError('YARN reservation cluster timestamp is outside the signed 64-bit range');
  }
}
