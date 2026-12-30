// Builds the addon with cargo and copies it next to native.js as tritandb.<triple>.node.
// Usage: node scripts/build.mjs [--debug]
import { execFileSync } from 'node:child_process'
import { copyFileSync } from 'node:fs'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'

const root = join(dirname(fileURLToPath(import.meta.url)), '..')
const debug = process.argv.includes('--debug')
execFileSync('cargo', ['build', ...(debug ? [] : ['--release'])], { cwd: root, stdio: 'inherit' })

const lib = {
  darwin: 'libtritan_node.dylib',
  linux: 'libtritan_node.so',
  win32: 'tritan_node.dll',
}[process.platform]
// The triple, computed as native.js does, without loading the addon.
const libc = process.platform !== 'linux'
  ? ''
  : process.report.getReport().header.glibcVersionRuntime ? '-gnu' : '-musl'
const triple = `${process.platform}-${process.arch}${libc}`
const target = process.env.CARGO_TARGET_DIR ?? join(root, 'target')
const from = join(target, debug ? 'debug' : 'release', lib)
const to = join(root, `tritandb.${triple}.node`)
copyFileSync(from, to)
console.log(`built ${to}`)
