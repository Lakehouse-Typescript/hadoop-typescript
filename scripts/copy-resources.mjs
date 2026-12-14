import { cpSync, mkdirSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const projectRoot = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const source = resolve(projectRoot, 'src/common/config/resources');
const destination = resolve(projectRoot, 'dist/common/config/resources');

mkdirSync(dirname(destination), { recursive: true });
cpSync(source, destination, { recursive: true });
