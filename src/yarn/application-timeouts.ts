import { YarnApplicationTimeoutType, type YarnApplicationTimeout } from './protocol/application-client-protocol.js';
import { YarnApplicationTimeoutError } from '../error-definitions.js';


const maximumFormattedTime = 253_402_300_799_999n;

export { YarnApplicationTimeoutError } from '../error-definitions.js';

export function yarnApplicationLifetimeExpiry(submitTime: bigint, seconds: bigint): bigint {
  const expiry = submitTime + seconds * 1000n;
  if (seconds <= 0n || expiry < 0n || expiry > maximumFormattedTime) {
    throw new YarnApplicationTimeoutError('Application lifetime is outside the supported date range');
  }
  return expiry;
}

/** Parses the timestamp format used by Hadoop's Times utility. */
export function parseYarnApplicationTimeout(value: string): bigint {
  const match = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})\.(\d{3})(Z|[+-]\d{2}:?\d{2})$/u.exec(value);
  const invalid = (): never => {
    throw new YarnApplicationTimeoutError('Invalid application timeout timestamp. Expected yyyy-MM-ddTHH:mm:ss.SSSZ');
  };
  if (match === null) return invalid();
  const [year, month, day, hour, minute, second, millisecond] = match.slice(1, 8).map(Number);
  if (year === undefined || month === undefined || day === undefined || hour === undefined || minute === undefined
    || second === undefined || millisecond === undefined || year < 1) return invalid();
  const date = new Date(0);
  date.setUTCFullYear(year, month - 1, day);
  date.setUTCHours(hour, minute, second, millisecond);
  if (date.getUTCFullYear() !== year || date.getUTCMonth() !== month - 1 || date.getUTCDate() !== day
    || date.getUTCHours() !== hour || date.getUTCMinutes() !== minute || date.getUTCSeconds() !== second) return invalid();
  const offset = match[8]!;
  const digits = offset.slice(1).replace(':', '');
  const offsetHours = offset === 'Z' ? 0 : Number(digits.slice(0, 2));
  const offsetMinutes = offset === 'Z' ? 0 : Number(digits.slice(2));
  if (offsetHours > 18 || offsetMinutes > 59 || (offsetHours === 18 && offsetMinutes !== 0)) return invalid();
  const minutes = (offsetHours * 60 + offsetMinutes) * (offset.startsWith('-') ? -1 : 1);
  const epoch = BigInt(date.getTime() - minutes * 60_000);
  if (epoch < 0n || epoch > maximumFormattedTime) return invalid();
  return epoch;
}

export function formatYarnApplicationTimeout(expiry: bigint): string {
  if (expiry < 0n || expiry > maximumFormattedTime) throw new YarnApplicationTimeoutError('Application timeout is outside the supported date range');
  const date = new Date(Number(expiry));
  const pad = (value: number, width = 2): string => String(value).padStart(width, '0');
  const offset = -date.getTimezoneOffset();
  const zone = (offset < 0 ? '-' : '+') + pad(Math.floor(Math.abs(offset) / 60)) + pad(Math.abs(offset) % 60);
  return pad(date.getFullYear(), 4) + '-' + pad(date.getMonth() + 1) + '-' + pad(date.getDate()) + 'T'
    + pad(date.getHours()) + ':' + pad(date.getMinutes()) + ':' + pad(date.getSeconds()) + '.'
    + pad(date.getMilliseconds(), 3) + zone;
}

export function yarnApplicationTimeout(expiry: bigint | undefined, now: bigint, finished: boolean): YarnApplicationTimeout {
  return {
    type: YarnApplicationTimeoutType.LIFETIME,
    expiryTime: expiry === undefined ? 'UNLIMITED' : formatYarnApplicationTimeout(expiry),
    remainingTime: expiry === undefined ? -1n : finished || expiry <= now ? 0n : (expiry - now) / 1000n,
  };
}
