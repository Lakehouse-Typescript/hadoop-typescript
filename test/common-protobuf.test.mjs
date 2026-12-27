import { describe, expect, it } from 'vitest';
import {
  DataInputBuffer, DataOutputBuffer, EOFException, IOException, ProtobufReader,
  ProtobufWireType, ProtobufWriter, decodeDelimitedMessage, encodeDelimitedMessage,
} from '../src/common/io/index.js';

describe('protobuf wire format', () => {
  it('round trips every scalar and nested message using protobuf byte order', () => {
    const fields = [
      ['Int32', -2147483648], ['UInt32', 0xffffffff], ['Int64', -(1n << 63n)],
      ['UInt64', (1n << 64n) - 1n], ['SInt32', -2147483648], ['SInt64', -(1n << 63n)],
      ['Enum', -3], ['Bool', true], ['Fixed32', 0xffffffff], ['SFixed32', -123],
      ['Fixed64', (1n << 64n) - 1n], ['SFixed64', -42n], ['Float', 1.5], ['Double', Math.PI],
      ['String', '\uFEFFhéllo 😀'], ['Bytes', Buffer.from([0, 255])],
    ];
    const writer = new ProtobufWriter();
    fields.forEach(([type, value], index) => writer['write' + type](index + 1, value));
    writer.writeMessage(20, new ProtobufWriter().writeString(1, 'nested'));
    writer.writeMessage(21, new ProtobufWriter().writeBool(1, false).toBuffer());
    const reader = new ProtobufReader(writer.toBuffer());
    fields.forEach(([type, value], index) => {
      const tag = reader.nextField();
      expect(tag.fieldNumber).toBe(index + 1);
      expect(reader['read' + type](tag)).toEqual(value);
    });
    const nested = reader.readMessage(reader.nextField());
    expect(nested.readString(nested.nextField())).toBe('nested');
    const nestedRaw = reader.readMessage(reader.nextField());
    expect(nestedRaw.readBool(nestedRaw.nextField())).toBe(false);
    expect(reader.isAtEnd).toBe(true);
    expect(reader.remaining).toBe(0);
    expect(reader.position).toBe(writer.getLength());
    expect(reader.nextField()).toBeNull();
    expect(writer.toBuffer().length).toBe(writer.getLength());
    expect(new ProtobufWriter().writeFixed32(1, 0x01020304).toBuffer().toString('hex')).toBe('0d04030201');
  });

  it('skips unknown fields and nested groups', () => {
    const bytes = new ProtobufWriter().writeInt32(1, 3).writeDouble(2, 4)
      .writeString(3, 'abc').writeFloat(4, 1).writeRaw(Buffer.from([0x2b, 0x33, 0x38, 0x01, 0x34, 0x2c]))
      .writeBool(6, true).toBuffer();
    const reader = new ProtobufReader(bytes);
    for (let index = 1; index <= 5; index += 1) {
      const tag = reader.nextField();
      expect(tag.fieldNumber).toBe(index);
      reader.skipField(tag);
    }
    expect(reader.readBool(reader.nextField())).toBe(true);
    expect(reader.readRemainingBytes()).toHaveLength(0);
    expect(new ProtobufReader(Buffer.from([1, 2])).readRemainingBytes()).toEqual(Buffer.from([1, 2]));
  });

  it('checks field numbers, scalar ranges, wire types, and malformed messages', () => {
    const writer = new ProtobufWriter();
    for (const invoke of [
      () => writer.writeBool(0, true), () => writer.writeBool(0x20000000, true),
      () => writer.writeInt32(1, 2 ** 31), () => writer.writeUInt32(1, -1),
      () => writer.writeInt64(1, 1n << 63n), () => writer.writeUInt64(1, -1n),
      () => writer.writeSInt64(1, 0.5), () => writer.writeFixed64(1, 1n << 64n),
    ]) expect(invoke).toThrow(RangeError);
    expect(() => new ProtobufReader(Buffer.from([0])).nextField()).toThrow(IOException);
    expect(() => new ProtobufReader(Buffer.from([0x0f])).nextField()).toThrow(IOException);
    expect(() => new ProtobufReader(Buffer.from([0x80])).nextField()).toThrow(EOFException);
    expect(() => new ProtobufReader(Buffer.alloc(10, 0xff)).readRawVarint()).toThrow(IOException);
    const mismatched = new ProtobufReader(Buffer.from([0x0a, 0x01, 0x61]));
    expect(() => mismatched.readInt32(mismatched.nextField())).toThrow(IOException);
    const truncated = new ProtobufReader(Buffer.from([0x0a, 0x03, 0x61]));
    expect(() => truncated.readBytes(truncated.nextField())).toThrow(EOFException);
    const invalidUtf = new ProtobufReader(Buffer.from([0x0a, 0x01, 0xff]));
    expect(() => invalidUtf.readString(invalidUtf.nextField())).toThrow(IOException);
    const oversized = new ProtobufReader(new ProtobufWriter().writeUInt64(1, 1n << 40n).toBuffer());
    expect(() => oversized.readUInt32(oversized.nextField())).toThrow(IOException);
    const zigzag = new ProtobufReader(new ProtobufWriter().writeUInt64(1, 1n << 40n).toBuffer());
    expect(() => zigzag.readSInt32(zigzag.nextField())).toThrow(IOException);
    for (const bytes of [[0x0c], [0x0b], [0x0b, 0x14], [0x0d, 1]]) {
      const r = new ProtobufReader(Buffer.from(bytes));
      expect(() => r.skipField(r.nextField())).toThrow(IOException);
    }
    expect(() => new ProtobufReader(Buffer.alloc(0)).skipField({ fieldNumber: 1, wireType: 7 })).toThrow(IOException);
    const fixed = new ProtobufReader(Buffer.from([0x0d, 1]));
    expect(() => fixed.readFixed32(fixed.nextField())).toThrow(EOFException);
  });

  it('reads concatenated delimited messages and detects damaged lengths', () => {
    const first = new ProtobufWriter().writeString(1, 'one').toBuffer();
    const second = new ProtobufWriter().writeBool(1, true).toBuffer();
    const stream = Buffer.concat([encodeDelimitedMessage(first), encodeDelimitedMessage(second)]);
    const decoded = decodeDelimitedMessage(stream);
    expect(decoded.message).toEqual(first);
    expect(decodeDelimitedMessage(stream, decoded.nextOffset).message).toEqual(second);
    expect(decodeDelimitedMessage(stream, stream.length)).toBeUndefined();
    const nested = new ProtobufReader(encodeDelimitedMessage(first)).readDelimitedMessage();
    expect(nested.readString(nested.nextField())).toBe('one');
    expect(() => decodeDelimitedMessage(stream, -1)).toThrow(RangeError);
    expect(() => decodeDelimitedMessage(Buffer.from([0x80]))).toThrow(EOFException);
    expect(() => decodeDelimitedMessage(Buffer.from([0x02, 1]))).toThrow(EOFException);
    expect(() => decodeDelimitedMessage(Buffer.from([255, 255, 255, 255, 8]))).toThrow(IOException);
    expect(ProtobufWriter.prototype.toDelimitedBuffer.call(new ProtobufWriter())).toEqual(Buffer.from([0]));
  });
});
