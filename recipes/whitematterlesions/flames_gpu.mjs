#!/usr/bin/env node
import { spawnSync } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { createReadStream, existsSync } from 'node:fs';
import { mkdir, readFile, readdir, rename, rm, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { availableParallelism } from 'node:os';
import { basename, dirname, join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { parseArgs } from 'node:util';

// ONNX Runtime otherwise writes telemetry state under the user's home directory.
process.env.ORT_DISABLE_TELEMETRY ??= '1';

const FLAMES_APP_DIR = process.env.FLAMES_APP_DIR || '/opt/flames/app';
const DEFAULT_MODEL_DIR = process.env.NEURODESK_FLAMES_MODEL_DIR || '/opt/flames/models';
// Distinct exit code (EX_TEMPFAIL) for CUDA/environment/runtime failures so the
// OpenRecon adapter only retries on CPU for GPU failures, not bad input scans.
const CUDA_UNAVAILABLE_EXIT_CODE = 75;
const DEFAULT_MIN_FREE_GPU_MIB = 6144;
const CUDA_PROBE_TIMEOUT_MS = 10_000;

class CudaRuntimeError extends Error {
  constructor(message) {
    super(message);
    this.name = 'CudaRuntimeError';
    this.exitCode = CUDA_UNAVAILABLE_EXIT_CODE;
  }
}

const require = createRequire(import.meta.url);
const ort = require('onnxruntime-node');

const importApp = (relPath) => import(pathToFileURL(join(FLAMES_APP_DIR, relPath)).href);

const [
  { readVolume },
  { runSynthstrip },
  { ENSEMBLE_SIZES, FLAMES_FOLDS, SYNTHSTRIP },
  { MAX_INPUT_VOXELS, runFolds, toNetworkResolution },
  { lesionResults, outputNames, resampledFlairName },
] = await Promise.all([
  importApp('node_modules/@neurodesk/synthsr/src/index.js'),
  importApp('node_modules/@neurodesk/synthstrip/src/index.js'),
  importApp('src/assets.js'),
  importApp('src/pipeline.js'),
  importApp('src/results.js'),
]);

const packageJson = JSON.parse(await readFile(join(FLAMES_APP_DIR, 'package.json'), 'utf8'));
const MODEL_ASSETS = Object.freeze([SYNTHSTRIP, ...FLAMES_FOLDS]);

// One-node ONNX graph (Identity, float32[1], opset 13) to prove runtime execution.
const IDENTITY_MODEL = Buffer.from(
  'CAc6NwoQCgF4EgF5IghJZGVudGl0eRIBZ1oPCgF4EgoKCAgBEgQKAggBYg8KAXkSCgoICAESBAoCCAFCAhAN',
  'base64',
);

const HELP = `Usage: flames-gpu INPUT.nii[.gz] OUTPUT_DIR [options]
       flames-gpu self-check

Runs the bundled FLAMeS + SynthStrip ONNX pipeline using ONNX Runtime 1.18.0
with the CUDA 11.8 execution provider on CUDA device 0.

Options:
  --device DEV      Execution provider: cuda (default) or cpu
  --folds N         1 (default, fold 0) or 5 (the published five-fold ensemble)
  --skull-stripped  Use nonzero input voxels as the brain mask instead of SynthStrip
  --threads N       CPU ONNX Runtime threads (used only with --device cpu)
  --cache-dir DIR   Model directory (default NEURODESK_FLAMES_MODEL_DIR or /opt/flames/models)
  --offline         Accepted for CLI parity with flames (models are always loaded locally)
  -h, --help        Show this help

Exit codes:
  0   Success
  1   Input, model, or argument error
  75  CUDA GPU unavailable, insufficient free VRAM, or CUDA runtime failure`;

const sha256 = (bytes) => createHash('sha256').update(bytes).digest('hex');
const arrayBuffer = (bytes) => bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength);
const positiveInteger = (value) => (typeof value === 'string' && /^[1-9]\d*$/.test(value) ? Number(value) : value);

function installedSha256(assets) {
  const entries = assets
    .map(({ filename, sha256: digest }) => [filename, digest])
    .sort(([a], [b]) => (a < b ? -1 : 1));
  return sha256(JSON.stringify(Object.fromEntries(entries)));
}

function resolveThreads(value = process.env.SLURM_CPUS_PER_TASK || availableParallelism()) {
  const threads = positiveInteger(value);
  if (!Number.isSafeInteger(threads) || threads < 1) {
    throw new Error(`Threads must be a positive integer, not "${value}".`);
  }
  return threads;
}

function resolveFolds(value = 1) {
  const folds = positiveInteger(value);
  if (!ENSEMBLE_SIZES.includes(folds)) {
    throw new Error(`Folds must be ${ENSEMBLE_SIZES.join(' or ')}, not "${value}".`);
  }
  return folds;
}

function resolveDevice(value = 'cuda') {
  const device = String(value).trim().toLowerCase();
  if (device !== 'cuda' && device !== 'cpu') {
    throw new Error(`Device must be cuda or cpu, not "${value}".`);
  }
  return device;
}

function resolveMinFreeGpuMiB() {
  const raw = process.env.FLAMES_GPU_MIN_FREE_MIB;
  if (raw === undefined || raw.trim() === '') return DEFAULT_MIN_FREE_GPU_MIB;
  const parsed = Number(raw);
  if (!Number.isFinite(parsed) || parsed < 0) {
    throw new Error(`FLAMES_GPU_MIN_FREE_MIB must be a non-negative number, not "${raw}".`);
  }
  return Math.floor(parsed);
}

async function writeAtomically(path, bytes) {
  const partial = `${path}.${randomUUID()}.partial`;
  try {
    await writeFile(partial, bytes, { flag: 'wx' });
    await rename(partial, path);
  } catch (error) {
    await rm(partial, { force: true });
    throw error;
  }
}

async function verifyAssetOnDisk(asset, cacheDir) {
  const path = join(cacheDir, asset.filename);
  const hash = createHash('sha256');
  let size = 0;
  try {
    for await (const chunk of createReadStream(path)) {
      size += chunk.length;
      hash.update(chunk);
    }
  } catch (error) {
    if (error.code === 'ENOENT') {
      throw new Error(`${asset.filename} is missing from model directory ${cacheDir}.`);
    }
    throw error;
  }
  if (size !== asset.bytes || hash.digest('hex') !== asset.sha256) {
    throw new Error(`Model ${asset.filename} failed checksum verification in ${cacheDir}.`);
  }
  return path;
}

async function assertNewOutput(directory) {
  let entries;
  try {
    entries = await readdir(directory);
  } catch (error) {
    if (error.code === 'ENOENT') return;
    throw error;
  }
  if (entries.length) {
    throw new Error(`Output directory ${directory} is not empty. Choose a new or empty directory.`);
  }
}

function probeCudaRuntime() {
  const visible = process.env.CUDA_VISIBLE_DEVICES;
  if (visible !== undefined && ['', '-1', 'none', 'NoDevFiles'].includes(visible.trim())) {
    return { available: false, error: `CUDA disabled via CUDA_VISIBLE_DEVICES=${visible}` };
  }
  const script = [
    'import ctypes, json',
    'try:',
    '    rt = ctypes.CDLL("libcudart.so.11.0")',
    '    rt.cudaGetErrorString.restype = ctypes.c_char_p',
    '    rt.cudaGetErrorString.argtypes = [ctypes.c_int]',
    '    n = ctypes.c_int(0)',
    '    rc = rt.cudaGetDeviceCount(ctypes.byref(n))',
    '    if rc != 0 or n.value < 1:',
    '        msg = rt.cudaGetErrorString(rc).decode("utf-8", "replace") if rc != 0 else "no CUDA device found"',
    '        print(json.dumps({"available": False, "error": f"{msg} (code {rc})"}))',
    '    else:',
    '        free, total = ctypes.c_size_t(0), ctypes.c_size_t(0)',
    '        rc2 = rt.cudaMemGetInfo(ctypes.byref(free), ctypes.byref(total))',
    '        if rc2 != 0:',
    '            msg = rt.cudaGetErrorString(rc2).decode("utf-8", "replace")',
    '            print(json.dumps({"available": False, "error": f"cudaMemGetInfo: {msg} (code {rc2})"}))',
    '        else:',
    '            print(json.dumps({"available": True, "deviceCount": n.value, "freeMiB": free.value // (1024 * 1024), "totalMiB": total.value // (1024 * 1024)}))',
    'except Exception as exc:',
    '    print(json.dumps({"available": False, "error": str(exc)}))',
  ].join('\n');
  const result = spawnSync('python3', ['-c', script], {
    encoding: 'utf8',
    timeout: CUDA_PROBE_TIMEOUT_MS,
  });
  if (result.error) {
    if (result.error.code === 'ETIMEDOUT') {
      return { available: false, error: `CUDA probe timed out after ${CUDA_PROBE_TIMEOUT_MS / 1000} s` };
    }
    return { available: false, error: `CUDA probe failed: ${result.error.message}` };
  }
  if (result.signal) {
    return { available: false, error: `CUDA probe terminated by signal ${result.signal}` };
  }
  const lines = (result.stdout || '').trim().split('\n');
  const last = lines[lines.length - 1];
  try {
    return JSON.parse(last);
  } catch {
    return {
      available: false,
      error: (result.stderr || last || `CUDA probe exited with status ${result.status}`).trim(),
    };
  }
}

async function probeProvider(provider, { minFreeMiB = 0 } = {}) {
  let cudaInfo = null;
  if (provider === 'cuda') {
    // ONNX Runtime 1.18.0 can segfault during CUDA EP teardown when no NVIDIA
    // driver is attached; verify CUDA 11 runtime availability and VRAM first.
    cudaInfo = probeCudaRuntime();
    if (!cudaInfo.available) {
      throw new CudaRuntimeError(`CUDA GPU unavailable: ${cudaInfo.error}`);
    }
    if (minFreeMiB > 0 && cudaInfo.freeMiB < minFreeMiB) {
      throw new CudaRuntimeError(
        `CUDA GPU device 0 has only ${cudaInfo.freeMiB} MiB free of ${cudaInfo.totalMiB} MiB (minimum ${minFreeMiB} MiB required)`,
      );
    }
  }
  let session;
  let input;
  let outputs;
  try {
    session = await ort.InferenceSession.create(IDENTITY_MODEL, {
      executionProviders: [provider],
    });
    input = new ort.Tensor('float32', Float32Array.of(42), [1]);
    outputs = await session.run({ x: input });
    const data = await outputs.y.getData();
    if (data[0] !== 42) {
      throw new Error(`ONNX Runtime ${provider} identity check returned ${data[0]}.`);
    }
  } catch (error) {
    if (provider === 'cuda' && !(error instanceof CudaRuntimeError)) {
      throw new CudaRuntimeError(`CUDA ONNX Runtime check failed: ${error?.message || error}`);
    }
    throw error;
  } finally {
    input?.dispose();
    if (outputs) {
      for (const value of Object.values(outputs)) value.dispose();
    }
    await session?.release();
  }
  return cudaInfo;
}

function cudaProviderLibraryPath() {
  const pkgDir = dirname(require.resolve('onnxruntime-node/package.json'));
  return join(pkgDir, 'bin', 'napi-v3', process.platform, process.arch, 'libonnxruntime_providers_cuda.so');
}

async function checkInstallation(cacheDir) {
  await probeProvider('cpu');
  const providerLib = cudaProviderLibraryPath();
  const cudaProviderInstalled = existsSync(providerLib);
  if (!cudaProviderInstalled) {
    throw new Error(`CUDA execution provider library not found at ${providerLib}.`);
  }
  const backends = ort.listSupportedBackends ? ort.listSupportedBackends() : [];
  const cudaBackendSupported = backends.some((backend) => backend?.name === 'cuda');
  let cudaAvailable = false;
  let cudaInfo = null;
  let cudaError = null;
  try {
    cudaInfo = await probeProvider('cuda', { minFreeMiB: 0 });
    cudaAvailable = true;
  } catch (error) {
    cudaError = error?.message || String(error);
  }
  for (const asset of MODEL_ASSETS) {
    await verifyAssetOnDisk(asset, cacheDir);
  }
  return {
    platform: process.platform,
    arch: process.arch,
    node: process.version,
    executable: process.execPath,
    onnxRuntime: ort.env.versions.node,
    cudaBackendSupported,
    cudaProviderInstalled,
    cudaAvailable,
    minFreeGpuMiB: resolveMinFreeGpuMiB(),
    ...(cudaInfo ? { gpu: { deviceId: 0, deviceCount: cudaInfo.deviceCount, freeMiB: cudaInfo.freeMiB, totalMiB: cudaInfo.totalMiB } } : {}),
    ...(cudaError ? { cudaError } : {}),
    models: {
      directory: resolve(cacheDir),
      count: MODEL_ASSETS.length,
      installedSha256: installedSha256(MODEL_ASSETS),
    },
  };
}

async function segment({
  input,
  output,
  device = 'cuda',
  folds = 1,
  skullStripped = false,
  threads,
  cacheDir = DEFAULT_MODEL_DIR,
  onProgress = () => {},
}) {
  if (!input || !output) throw new Error('An input image and an output directory are required.');
  const executionProvider = resolveDevice(device);
  const foldCount = resolveFolds(folds);
  const intraOpNumThreads = resolveThreads(threads);
  const minFreeMiB = resolveMinFreeGpuMiB();
  const destination = resolve(output);
  await assertNewOutput(destination);

  // Fail fast with exit code 75 if CUDA was requested but cannot initialize or
  // lacks enough free VRAM on this host.
  let gpuInfo = null;
  if (executionProvider === 'cuda') {
    gpuInfo = await probeProvider('cuda', { minFreeMiB });
    onProgress(
      undefined,
      `Using CUDA device 0 (${gpuInfo.freeMiB} MiB free of ${gpuInfo.totalMiB} MiB)`,
    );
  }

  const flair = readVolume(arrayBuffer(await readFile(input)), { maxVoxels: MAX_INPUT_VOXELS });
  const load = async (asset) => {
    const path = await verifyAssetOnDisk(asset, cacheDir);
    const bytes = await readFile(path);
    if (bytes.length !== asset.bytes || sha256(bytes) !== asset.sha256) {
      throw new Error(`Model ${asset.filename} failed checksum verification.`);
    }
    return bytes;
  };

  const sessionOptions =
    executionProvider === 'cuda'
      ? {
          executionProviders: [{ name: 'cuda', deviceId: 0 }],
          graphOptimizationLevel: 'all',
        }
      : {
          executionProviders: ['cpu'],
          graphOptimizationLevel: 'all',
          intraOpNumThreads,
          interOpNumThreads: 1,
        };
  const createSession = async (bytes) => {
    let session;
    try {
      session = await ort.InferenceSession.create(bytes, sessionOptions);
    } catch (error) {
      if (executionProvider === 'cuda') {
        throw new CudaRuntimeError(`CUDA session creation failed: ${error?.message || error}`);
      }
      throw error;
    }
    if (executionProvider !== 'cuda') return session;
    return {
      inputNames: session.inputNames,
      outputNames: session.outputNames,
      release: () => session.release(),
      run: async (...args) => {
        try {
          return await session.run(...args);
        } catch (error) {
          throw new CudaRuntimeError(`CUDA inference failed: ${error?.message || error}`);
        }
      },
    };
  };

  const selected = FLAMES_FOLDS.slice(0, foldCount);
  for (const asset of [...(skullStripped ? [] : [SYNTHSTRIP]), ...selected]) {
    await verifyAssetOnDisk(asset, cacheDir);
  }

  const started = performance.now();
  const { volume, brainMask: nonzero, resampledFrom } = toNetworkResolution(flair, { skullStripped });
  let brainMask = nonzero;
  if (!skullStripped) {
    const stripped = await runSynthstrip({
      volume,
      loadModel: async () => ({ bytes: await load(SYNTHSTRIP), hash: SYNTHSTRIP.sha256 }),
      createSession,
      Tensor: ort.Tensor,
      onProgress: (value, message) => onProgress(0.1 * value, message),
    });
    brainMask = stripped.mask.data;
  }

  const { probability, windows, resampledShape } = await runFolds({
    volume,
    brainMask,
    folds: selected.length,
    loadModel: (n) => load(selected[n]),
    createSession,
    Tensor: ort.Tensor,
    onPatch: (n, total) => onProgress(0.1 + (0.9 * n) / total, `Segmenting lesions · patch ${n} of ${total}`),
  });

  const results = lesionResults(volume, probability, { resampled: Boolean(resampledFrom) });
  const names = outputNames(basename(input));
  const files = [
    names.mask,
    names.probability,
    names.table,
    ...(resampledFrom ? [resampledFlairName(basename(input))] : []),
  ];
  await mkdir(destination, { recursive: true });
  await writeAtomically(join(destination, names.mask), new Uint8Array(results.mask));
  await writeAtomically(join(destination, names.probability), new Uint8Array(results.probability));
  await writeAtomically(join(destination, names.table), results.tsv);
  if (resampledFrom) {
    await writeAtomically(join(destination, files[3]), new Uint8Array(results.resampledFlair));
  }

  return {
    output: destination,
    files,
    ...results.summary,
    provenance: {
      app: `FLAMeS command line ${packageJson.version}`,
      models: selected.map((fold) => ({ file: fold.filename, sha256: fold.sha256 })),
      brainMask: skullStripped ? 'nonzero voxels' : 'SynthStrip',
      inference: 'ONNX Runtime Node',
      onnxruntime: ort.env.versions.node,
      executionProvider,
      ...(gpuInfo ? { gpu: { deviceId: 0, freeMiB: gpuInfo.freeMiB, totalMiB: gpuInfo.totalMiB } } : {}),
      ...(executionProvider === 'cpu' ? { threads: intraOpNumThreads } : {}),
      ...(resampledFrom && { inputResampled: { from: resampledFrom, to: volume.dims } }),
      resampledShape,
      windows,
      seconds: Math.round((performance.now() - started) / 100) / 10,
    },
  };
}

const reportProgress = () => {
  let previous;
  return (fraction, message) => {
    if (!message || message === previous) return;
    previous = message;
    const percent = Number.isFinite(fraction) ? `${Math.round(fraction * 100)}%`.padStart(4) : '    ';
    process.stderr.write(`${percent} ${message}\n`);
  };
};

try {
  const { values, positionals } = parseArgs({
    allowPositionals: true,
    options: {
      help: { type: 'boolean', short: 'h' },
      device: { type: 'string' },
      folds: { type: 'string' },
      'skull-stripped': { type: 'boolean' },
      threads: { type: 'string' },
      'cache-dir': { type: 'string' },
      offline: { type: 'boolean' },
    },
  });
  const [command] = positionals;
  const cacheDir = values['cache-dir'] || DEFAULT_MODEL_DIR;
  if (values.help) {
    console.log(HELP);
  } else if (command === 'self-check') {
    if (positionals.length !== 1) throw new Error('self-check does not accept arguments.');
    console.log(JSON.stringify(await checkInstallation(cacheDir)));
  } else {
    if (positionals.length !== 2) {
      throw new Error('Provide an input image and a new output directory. Use --help for options.');
    }
    const result = await segment({
      input: positionals[0],
      output: positionals[1],
      device: values.device || 'cuda',
      folds: values.folds,
      skullStripped: values['skull-stripped'],
      threads: values.threads,
      cacheDir,
      onProgress: reportProgress(),
    });
    console.log(JSON.stringify(result));
  }
} catch (error) {
  console.error(error?.message || String(error));
  process.exitCode = error instanceof CudaRuntimeError ? error.exitCode : 1;
}
