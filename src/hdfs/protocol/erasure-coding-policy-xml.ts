import { SaxesParser } from 'saxes';
import { IOException } from '../../common/io/errors.js';
import {
  createHdfsErasureCodingPolicyDefinition,
  type HdfsErasureCodingPolicyDefinition,
} from './erasure-coding-policy.js';

interface Element {
  readonly name: string;
  readonly attributes: Readonly<Record<string, string>>;
  readonly children: Element[];
  text: string;
}

/** Read the Hadoop user EC policy configuration format. */
export function parseHdfsErasureCodingPoliciesXml(xml: string): readonly HdfsErasureCodingPolicyDefinition[] {
  if (Buffer.byteLength(xml, 'utf8') > 1_048_576) throw new IOException('HDFS erasure coding policy XML exceeds 1 MiB');
  const stack: Element[] = [];
  let root: Element | undefined;
  let elements = 0;
  const parser = new SaxesParser({ xmlns: false });
  parser.on('doctype', () => { throw new IOException('Document types are not supported in erasure coding policy XML'); });
  parser.on('opentag', (tag) => {
    if (++elements > 4096 || stack.length >= 12) throw new IOException('HDFS erasure coding policy XML is too complex');
    const attributes = Object.create(null) as Record<string, string>;
    for (const [key, value] of Object.entries(tag.attributes)) {
      if (typeof value !== 'string') throw new IOException('Invalid erasure coding policy XML attribute');
      attributes[key] = value;
    }
    const element: Element = { name: tag.name, attributes, children: [], text: '' };
    if (stack.length === 0) root = element;
    else stack.at(-1)!.children.push(element);
    stack.push(element);
  });
  parser.on('text', (value) => { if (stack.length > 0) stack.at(-1)!.text += value; });
  parser.on('cdata', (value) => { if (stack.length > 0) stack.at(-1)!.text += value; });
  parser.on('closetag', () => { stack.pop(); });
  try { parser.write(xml).close(); }
  catch (error) { throw new IOException('Invalid HDFS erasure coding policy XML', { cause: error }); }
  if (root === undefined || root.name !== 'configuration') throw new IOException('Expected a configuration element');
  const child = (parent: Element, name: string): Element => {
    const matches = parent.children.filter((entry) => entry.name === name);
    if (matches.length !== 1) throw new IOException(`Expected one ${name} element in ${parent.name}`);
    return matches[0]!;
  };
  const text = (entry: Element): string => {
    if (entry.children.length > 0 || entry.text.trim().length === 0) throw new IOException(`Invalid ${entry.name} value`);
    return entry.text.trim();
  };
  const integer = (value: string, name: string): number => {
    if (!/^\d+$/.test(value)) throw new IOException(`Invalid ${name}: ${value}`);
    const number = Number(value);
    if (!Number.isSafeInteger(number) || number < 1) throw new IOException(`Invalid ${name}: ${value}`);
    return number;
  };
  if (text(child(root, 'layoutversion')) !== '1') throw new IOException('Unsupported erasure coding policy XML layout version');
  const schemas = new Map<string, HdfsErasureCodingPolicyDefinition['schema']>();
  for (const schema of child(root, 'schemas').children) {
    const id = schema.attributes.id;
    if (schema.name !== 'schema' || id === undefined || id.length === 0 || schemas.has(id)) {
      throw new IOException('Invalid or duplicate erasure coding schema');
    }
    const fields = new Map<string, string>();
    for (const field of schema.children) {
      if (field.name === 'options' && field.children.length === 0 && field.text.trim().length === 0) continue;
      const name = field.name === 'k' ? 'numDataUnits' : field.name === 'm' ? 'numParityUnits' : field.name;
      if (fields.has(name)) throw new IOException(`Duplicate erasure coding schema field: ${name}`);
      fields.set(name, text(field));
    }
    const codecName = fields.get('codec');
    if (codecName === undefined) throw new IOException(`Erasure coding schema ${id} is missing codec`);
    const dataUnits = integer(fields.get('numDataUnits') ?? '', 'numDataUnits');
    const parityUnits = integer(fields.get('numParityUnits') ?? '', 'numParityUnits');
    fields.delete('codec');
    fields.delete('numDataUnits');
    fields.delete('numParityUnits');
    schemas.set(id, { codecName, dataUnits, parityUnits, ...(fields.size === 0 ? {} : { options: Object.fromEntries(fields) }) });
  }
  const policies: HdfsErasureCodingPolicyDefinition[] = [];
  const names = new Set<string>();
  for (const policy of child(root, 'policies').children) {
    if (policy.name !== 'policy') throw new IOException(`Unexpected erasure coding policy element: ${policy.name}`);
    const schemaName = text(child(policy, 'schema'));
    const schema = schemas.get(schemaName);
    if (schema === undefined) throw new IOException(`Unknown erasure coding schema: ${schemaName}`);
    const definition = { schema, cellSize: integer(text(child(policy, 'cellsize')), 'cellsize') };
    let name: string;
    try { name = createHdfsErasureCodingPolicyDefinition(definition).name; }
    catch (error) { throw new IOException('Invalid erasure coding policy definition', { cause: error }); }
    if (!names.has(name)) { names.add(name); policies.push(definition); }
  }
  return policies;
}
