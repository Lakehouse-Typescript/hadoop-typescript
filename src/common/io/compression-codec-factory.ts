import { Configuration } from '../config/configuration.js';
import { Path } from '../fs/path.js';
import { IOException } from './errors.js';
import {
  BZip2Codec,
  DefaultCodec,
  DeflateCodec,
  GzipCodec,
  Lz4Codec,
  SnappyCodec,
  ZStandardCodec,
} from './compression-codec.js';
import type { CompressionCodec } from './compression-codec.js';

const compressionCodecsKey = 'io.compression.codecs';

/** Resolves Hadoop codecs by filename suffix, class name, and case-insensitive alias. */
export class CompressionCodecFactory {
  readonly #codecsByExtension = new Map<string, CompressionCodec>();
  readonly #codecsByClassName = new Map<string, CompressionCodec>();
  readonly #codecsByName = new Map<string, CompressionCodec>();

  constructor(
    configuration: Configuration = new Configuration(),
    providers: readonly CompressionCodec[] = [],
  ) {
    const discovered = [
      new BZip2Codec(),
      new DefaultCodec(),
      new DeflateCodec(),
      new GzipCodec(),
      new Lz4Codec(),
      new SnappyCodec(),
      new ZStandardCodec(),
      ...providers,
    ];
    for (const codec of discovered) {
      codec.setConf?.(configuration);
      this.addCodec(codec);
    }

    for (const className of configuration.getTrimmedStrings(compressionCodecsKey)) {
      const codec = [...discovered].reverse().find((candidate) => candidate.className === className);
      if (codec === undefined) {
        throw new IOException(`Compression codec ${className} is not registered`);
      }
      this.addCodec(codec);
    }
  }

  getCodec(path: string | Path): CompressionCodec | undefined {
    const filename = (typeof path === 'string' ? new Path(path) : path).getName().toLowerCase();
    let longestExtension: string | undefined;
    let result: CompressionCodec | undefined;
    for (const [extension, codec] of this.#codecsByExtension) {
      if (filename.endsWith(extension)
        && (longestExtension === undefined || extension.length > longestExtension.length)) {
        longestExtension = extension;
        result = codec;
      }
    }
    return result;
  }

  getCodecByClassName(className: string): CompressionCodec | undefined {
    return this.#codecsByClassName.get(className);
  }

  getCodecByName(name: string): CompressionCodec | undefined {
    return this.#codecsByClassName.get(name) ?? this.#codecsByName.get(name.toLowerCase());
  }

  static setCodecClasses(configuration: Configuration, codecs: readonly CompressionCodec[]): void {
    configuration.setStrings(compressionCodecsKey, ...codecs.map((codec) => codec.className));
  }

  static removeSuffix(filename: string, suffix: string): string {
    return filename.endsWith(suffix) ? filename.slice(0, -suffix.length) : filename;
  }

  private addCodec(codec: CompressionCodec): void {
    if (codec.className.trim().length === 0) throw new IOException('Compression codec class name must not be empty');
    const extension = codec.getDefaultExtension();
    if (!extension.startsWith('.') || extension.length < 2) {
      throw new IOException(`Compression codec ${codec.className} must provide an extension starting with a dot`);
    }

    this.#codecsByExtension.set(extension.toLowerCase(), codec);
    this.#codecsByClassName.set(codec.className, codec);

    const shortName = codec.className.slice(codec.className.lastIndexOf('.') + 1);
    this.#codecsByName.set(shortName.toLowerCase(), codec);
    if (shortName.endsWith('Codec')) {
      this.#codecsByName.set(shortName.slice(0, -'Codec'.length).toLowerCase(), codec);
    }
    for (const alias of codec.aliases ?? []) this.#codecsByName.set(alias.toLowerCase(), codec);
  }
}
