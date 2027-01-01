// The one test file: it registers the flows that this run was given.
import fs from 'node:fs';
import path from 'node:path';
import { load } from './kit/flow.ts';
import { register } from './kit/register.ts';
import { product } from './product.ts';

const { made, units } = JSON.parse(fs.readFileSync(process.env.FLOWS_GIVEN!, 'utf8'));
const measure = process.env.FLOWS_REACH ? (await import('./reach/measure.ts')).measure : undefined;
register(product, await load(product, path.join(import.meta.dirname, 'flows'), path.join(product.root, 'ui/src')), made, units, measure);
