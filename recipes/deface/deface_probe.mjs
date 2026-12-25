// Runs the registration of the allineate method with any mask, for the check in deface.py.
//
//   node deface_probe.mjs IMAGE TEMPLATE OUTPUT.nii [MASK.nii]
//
// Without MASK this is the face mask of the command line.
import { readFile, writeFile } from 'node:fs/promises';
import { basename } from 'node:path';
import { createFaceMask } from './app/src/face-mask.js';
import { niimath } from './app/src/node.js';

const [image, template, output, mask] = process.argv.slice(2);
const read = async (path) => new Uint8Array(await readFile(path));
const inputs = {
  [basename(image)]: await read(image),
  [basename(template)]: await read(template),
  'mask.nii': mask ? await read(mask) : createFaceMask(),
};
const args = [basename(image), '-gz', '0', '-deface', basename(template), 'mask.nii', 'masked.nii', '-odt', 'input'];
await writeFile(output, await niimath.run(args, { inputs, output: 'masked.nii' }));
