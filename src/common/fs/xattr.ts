import { IllegalArgumentException } from './errors.js';

export enum XAttrNamespace {
  USER = 'user',
  TRUSTED = 'trusted',
  SECURITY = 'security',
  SYSTEM = 'system',
  RAW = 'raw',
}

export enum XAttrSetFlag {
  CREATE = 1,
  REPLACE = 2,
}

export interface XAttrName {
  readonly namespace: XAttrNamespace;
  readonly name: string;
}

export interface XAttr extends XAttrName {
  readonly value?: Buffer;
}

export const defaultXAttrSetFlags: readonly XAttrSetFlag[] = Object.freeze([
  XAttrSetFlag.CREATE,
  XAttrSetFlag.REPLACE,
]);

export function validateXAttrName(xAttr: XAttrName): XAttrName {
  if (!Object.values(XAttrNamespace).includes(xAttr.namespace)) {
    throw new IllegalArgumentException(`Invalid XAttr namespace: ${xAttr.namespace}`);
  }
  if (xAttr.name.length === 0 || xAttr.name.includes('\0') || xAttr.name.includes('/')) {
    throw new IllegalArgumentException(`Invalid XAttr name: ${xAttr.name}`);
  }
  return { namespace: xAttr.namespace, name: xAttr.name };
}

export function validateXAttr(xAttr: XAttr): XAttr {
  const name = validateXAttrName(xAttr);
  return {
    ...name,
    ...(xAttr.value === undefined ? {} : { value: Buffer.from(xAttr.value) }),
  };
}

export function validateXAttrSetFlags(flags: readonly XAttrSetFlag[]): readonly XAttrSetFlag[] {
  if (flags.length === 0) throw new IllegalArgumentException('A flag must be specified.');
  const seen = new Set<XAttrSetFlag>();
  for (const flag of flags) {
    if (!Object.values(XAttrSetFlag).includes(flag)) throw new IllegalArgumentException(`Invalid XAttr set flag: ${flag}`);
    seen.add(flag);
  }
  return [...seen];
}

export function xAttrKey(xAttr: XAttrName): string {
  return `${xAttr.namespace}\0${xAttr.name}`;
}
