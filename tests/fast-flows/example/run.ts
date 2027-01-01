import path from 'node:path';
import { main } from '../kit/main.ts';
import { product } from './product.ts';

const dir = import.meta.dirname;
process.exit(await main({ dir, product, flows: path.join(dir, 'flows'), sources: path.join(product.root, 'ui/src'), times: path.join(dir, 'times.json') }, process.argv.slice(2)));
