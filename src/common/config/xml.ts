import { SaxesParser } from 'saxes';
import type { ParsedConfigurationProperty } from './types.js';

interface PendingProperty {
  name: string | undefined;
  value: string | undefined;
  final: boolean;
  sources: string[];
}

export interface IncludedConfigurationResource {
  readonly name: string;
  readonly path: string;
  readonly xml: string;
}

export type ConfigurationIncludeResolver = (
  href: string,
  resourcePath: string,
) => IncludedConfigurationResource | undefined;

interface IncludeState {
  readonly found: boolean;
  fallbackEntered: boolean;
  fallbackUsed: boolean;
}

const tokenNames = new Set(['name', 'value', 'final', 'source', 'tag']);
const maximumIncludeDepth = 32;

export function parseConfigurationXml(
  xml: string,
  resourceName: string,
  resolveInclude?: ConfigurationIncludeResolver,
  resourcePath = resourceName,
  includeDepth = 0,
): ParsedConfigurationProperty[] {
  if (includeDepth > maximumIncludeDepth) {
    throw new Error(`Configuration XInclude nesting exceeds ${maximumIncludeDepth} resources at ${resourceName}`);
  }

  const parser = new SaxesParser({ xmlns: false, fileName: resourceName });
  const elements: string[] = [];
  const properties: ParsedConfigurationProperty[] = [];
  const includeStates: IncludeState[] = [];
  let pending: PendingProperty | undefined;
  let pendingToken = '';
  let rootSeen = false;

  const shouldParseContents = (): boolean =>
    includeStates.every((state) => !state.found && state.fallbackEntered);

  parser.on('opentag', (tag) => {
    const localName = localTagName(tag.name);
    if (!rootSeen) {
      rootSeen = true;
      if (localName !== 'configuration') {
        throw new Error(
          `Expected <configuration> root in ${resourceName}, found <${tag.name}>`,
        );
      }
    }

    elements.push(localName);
    if (localName === 'property') {
      if (!shouldParseContents()) return;
      if (pending !== undefined) {
        throw new Error(`Nested <property> in ${resourceName}`);
      }
      const attrs = tag.attributes;
      const name = attrs.name;
      const value = attrs.value;
      const final = attrs.final;
      const source = attrs.source;
      pending = {
        name,
        value,
        final: final === 'true',
        sources: source === undefined ? [] : [source],
      };
      return;
    }

    if (localName === 'include') {
      const href = tag.attributes.href;
      const parentCanInclude = shouldParseContents();
      const included = parentCanInclude && href !== undefined
        ? resolveInclude?.(href, resourcePath)
        : undefined;
      if (included !== undefined) {
        properties.push(
          ...parseConfigurationXml(
            included.xml,
            included.name,
            resolveInclude,
            included.path,
            includeDepth + 1,
          ),
        );
      }
      includeStates.push({
        found: !parentCanInclude || included !== undefined,
        fallbackEntered: false,
        fallbackUsed: false,
      });
      return;
    }

    if (localName === 'fallback') {
      const include = includeStates.at(-1);
      if (include === undefined) {
        throw new Error(`<fallback> must be inside <include> in ${resourceName}`);
      }
      if (!include.found) include.fallbackEntered = true;
    }
  });

  const appendToken = (text: string): void => {
    const element = elements.at(-1);
    if (pending !== undefined && element !== undefined && tokenNames.has(element)) {
      pendingToken += text;
    }
  };

  parser.on('text', appendToken);
  parser.on('cdata', appendToken);
  parser.on('closetag', (tag) => {
    const element = elements.pop();
    const localName = localTagName(tag.name);
    if (element !== localName) {
      throw new Error(`Unexpected closing tag </${tag.name}> in ${resourceName}`);
    }

    if (pending !== undefined && tokenNames.has(localName)) {
      if (localName === 'name' && pendingToken.length > 0) {
        pending.name = pendingToken.trim();
      } else if (localName === 'value' && pendingToken.length > 0) {
        pending.value = pendingToken;
      } else if (localName === 'final') {
        pending.final = pendingToken === 'true';
      } else if (localName === 'source') {
        pending.sources.push(pendingToken);
      }
    }

    if (localName === 'property' && pending !== undefined) {
      if (pending.name !== undefined && pending.value !== undefined) {
        properties.push({
          name: pending.name,
          value: pending.value,
          final: pending.final,
          sources: [...pending.sources, resourceName],
        });
      }
      pending = undefined;
    }

    if (localName === 'fallback') {
      const include = includeStates.at(-1);
      if (include !== undefined && !include.found && include.fallbackEntered) {
        include.fallbackEntered = false;
        include.fallbackUsed = true;
      }
    }

    if (localName === 'include') {
      const include = includeStates.pop();
      if (include !== undefined && !include.found && !include.fallbackUsed) {
        throw new Error(
          `Unable to resolve XInclude resource in ${resourceName} without an <fallback>`,
        );
      }
    }

    pendingToken = '';
  });

  try {
    parser.write(xml).close();
  } catch (error) {
    const detail = error instanceof Error ? error.message : String(error);
    throw new Error(
      `Unable to parse Hadoop configuration ${resourceName} at ${parser.line}:${parser.column}: ${detail}`,
      { cause: error },
    );
  }

  if (!rootSeen) {
    throw new Error(`Configuration resource ${resourceName} is empty`);
  }

  return properties;
}

function localTagName(name: string): string {
  const separator = name.lastIndexOf(':');
  return separator === -1 ? name : name.slice(separator + 1);
}
