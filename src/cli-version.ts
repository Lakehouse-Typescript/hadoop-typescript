import { createRequire } from 'node:module';

export function printVersion(args: readonly string[]): boolean {
  if (args.length !== 1 || args[0] !== '--version') return false;
  const { version } = createRequire(import.meta.url)('../package.json') as { version: string };
  console.log(version);
  return true;
}

export function globalOptions(example: string): string {
  return `
Options:
  -h, -help, --help  Show this help
  --version          Print the installed version

Example:
  ${example}
`;
}
