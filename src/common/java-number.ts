const maximumFloatDigits = 9;
const maximumExponentialDigits = 100;

/** Formats a value as Java's `Double.toString` does. */
export function formatJavaDouble(value: number): string {
  return formatFloatingPoint(value, value.toExponential(), (candidate) => candidate === Math.abs(value));
}

/** Formats a value as Java's `Float.toString` does. */
export function formatJavaFloat(value: number): string {
  const single = Math.fround(value);
  const magnitude = Math.abs(single);
  const isSame = (candidate: number): boolean => Math.fround(candidate) === magnitude;
  let scientific = magnitude.toExponential();
  for (let digits = 1; digits <= maximumFloatDigits; digits += 1) {
    const closest = magnitude.toExponential(digits - 1);
    // Floats just above a power of two are packed twice as densely below it, so only the next decimal up may match.
    const separator = closest.indexOf('e');
    const step = Number('1' + closest.slice(separator)) * 10 ** (1 - digits);
    const next = (Number(closest) + step).toExponential(digits - 1);
    const candidate = [closest, next].find((text) => isSame(Number(text)));
    if (candidate !== undefined) {
      scientific = candidate;
      break;
    }
  }
  return formatFloatingPoint(single, scientific, isSame);
}

function formatFloatingPoint(value: number, shortest: string, isSame: (candidate: number) => boolean): string {
  if (Number.isNaN(value)) return 'NaN';
  if (!Number.isFinite(value)) return value < 0 ? '-Infinity' : 'Infinity';
  const sign = value < 0 || Object.is(value, -0) ? '-' : '';
  const magnitude = Math.abs(value);
  if (magnitude === 0) return `${sign}0.0`;

  // Java picks the closest two-digit decimal when one digit is enough.
  const rounded = /^-?\de/.test(shortest) ? magnitude.toExponential(1) : shortest.replace(/^-/, '');
  const scientific = roundTieToEven(magnitude, rounded, isSame);
  const separator = scientific.indexOf('e');
  const digits = scientific.slice(0, separator).replace('.', '');
  const exponent = Number(scientific.slice(separator + 1));
  if (magnitude < 1e-3 || magnitude >= 1e7) {
    return `${sign}${digits[0]}.${trimZeros(digits.slice(1))}E${exponent}`;
  }
  if (exponent < 0) return `${sign}0.${'0'.repeat(-exponent - 1)}${trimZeros(digits)}`;
  const padded = digits.padEnd(exponent + 1, '0');
  return `${sign}${padded.slice(0, exponent + 1)}.${trimZeros(padded.slice(exponent + 1))}`;
}

/** Java picks the even digit when two shortest decimals are equally close. JavaScript may pick the larger one. */
function roundTieToEven(magnitude: number, rounded: string, isSame: (candidate: number) => boolean): string {
  const exact = magnitude.toExponential(maximumExponentialDigits);
  const length = rounded.indexOf('e');
  const exponent = exact.slice(exact.indexOf('e'));
  if (!/^50*$/.test(exact.slice(length, exact.indexOf('e')))) return rounded;
  const lower = exact.slice(0, length) + exponent;
  const isEven = Number(lower[length - 1]) % 2 === 0;
  return isEven && isSame(Number(lower)) ? lower : rounded;
}

function trimZeros(fraction: string): string {
  return fraction.replace(/0+$/, '') || '0';
}
