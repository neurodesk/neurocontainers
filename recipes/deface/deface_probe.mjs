// Gives the check in deface.py the face mask and the registration of the allineate method.
//
//   node deface_probe.mjs FACE_MASK.nii                       write the face mask
//   node deface_probe.mjs OUTPUT.nii IMAGE TEMPLATE MASK.nii  -deface with another mask
import { readFile, writeFile } from 'node:fs/promises';
import { basename } from 'node:path';
import { createFaceMask } from './app/src/face-mask.js';
import { niimath } from './app/src/node.js';

const [output, image, template, mask] = process.argv.slice(2);

async function defaceWithMask() {
  const inputs = {};
  for (const [name, path] of [[basename(image), image], [basename(template), template], ['mask.nii', mask]]) {
    inputs[name] = new Uint8Array(await readFile(path));
  }
  const args = [basename(image), '-gz', '0', '-deface', basename(template), 'mask.nii', 'masked.nii', '-odt', 'input'];
  return niimath.run(args, { inputs, output: 'masked.nii' });
}

await writeFile(output, image ? await defaceWithMask() : createFaceMask());
