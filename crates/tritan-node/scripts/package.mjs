// Makes the npm packages as tarballs (npm pack); publishing is a separate step.
//
//   node scripts/package.mjs platform <triple> <addon file> <out dir>
//       @tritandb/<triple>: the native addon for one platform.
//   node scripts/package.mjs main <out dir>
//       tritandb: the JavaScript API, with every platform package as an optional dependency,
//       so npm installs only the one matching the machine.
import { execFileSync } from 'node:child_process'
import { copyFileSync, mkdirSync, readFileSync, writeFileSync, rmSync } from 'node:fs'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

const root = join(dirname(fileURLToPath(import.meta.url)), '..')
const pkg = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'))

/** Every platform the package supports: npm's os, cpu and libc fields. */
export const PLATFORMS = {
  'linux-x64-gnu': { os: 'linux', cpu: 'x64', libc: 'glibc' },
  'linux-arm64-gnu': { os: 'linux', cpu: 'arm64', libc: 'glibc' },
  'linux-x64-musl': { os: 'linux', cpu: 'x64', libc: 'musl' },
  'linux-arm64-musl': { os: 'linux', cpu: 'arm64', libc: 'musl' },
  'darwin-x64': { os: 'darwin', cpu: 'x64' },
  'darwin-arm64': { os: 'darwin', cpu: 'arm64' },
}

const common = {
  version: pkg.version,
  license: pkg.license,
  homepage: pkg.homepage,
  repository: pkg.repository,
  engines: pkg.engines,
}

function pack(dir, out) {
  const file = execFileSync('npm', ['pack', '--pack-destination', out], { cwd: dir, encoding: 'utf8' })
  console.log(join(out, file.trim().split('\n').pop()))
}

function platform(triple, addon, out) {
  const p = PLATFORMS[triple]
  if (!p) throw new Error(`unknown platform ${triple}; known: ${Object.keys(PLATFORMS).join(', ')}`)
  const dir = join(out, 'stage', triple)
  rmSync(dir, { recursive: true, force: true })
  mkdirSync(dir, { recursive: true })
  const file = `tritandb.${triple}.node`
  copyFileSync(addon, join(dir, file))
  writeFileSync(join(dir, 'package.json'), JSON.stringify({
    name: `@tritandb/${triple}`,
    description: `The ${triple} native addon of tritandb`,
    ...common,
    os: [p.os],
    cpu: [p.cpu],
    ...(p.libc ? { libc: [p.libc] } : {}),
    main: file,
    files: [file],
  }, null, 2))
  writeFileSync(join(dir, 'README.md'), `# @tritandb/${triple}\n\nThe ${triple} native addon of [tritandb](https://www.npmjs.com/package/tritandb). Install \`tritandb\`, not this package.\n`)
  pack(dir, out)
}

function main(out) {
  const dir = join(out, 'stage', 'tritandb')
  rmSync(dir, { recursive: true, force: true })
  mkdirSync(dir, { recursive: true })
  for (const f of pkg.files) copyFileSync(join(root, f), join(dir, f))
  const { scripts: _scripts, devDependencies: _dev, ...rest } = pkg
  writeFileSync(join(dir, 'package.json'), JSON.stringify({
    ...rest,
    optionalDependencies: Object.fromEntries(
      Object.keys(PLATFORMS).map((t) => [`@tritandb/${t}`, pkg.version]),
    ),
  }, null, 2))
  pack(dir, out)
}

const [cmd, ...args] = process.argv.slice(2)
if (cmd === 'platform' && args.length === 3) {
  mkdirSync(resolve(args[2]), { recursive: true })
  platform(args[0], resolve(args[1]), resolve(args[2]))
} else if (cmd === 'main' && args.length === 1) {
  mkdirSync(resolve(args[0]), { recursive: true })
  main(resolve(args[0]))
} else if (cmd !== undefined) {
  console.error('usage: package.mjs platform <triple> <addon> <out> | main <out>')
  process.exit(2)
}
