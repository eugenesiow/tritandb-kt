// Loads the native addon: a local build (`npm run build`) first, then the platform package
// npm installed as an optional dependency (@tritandb/<platform>-<arch>[-gnu|-musl]).
'use strict'

const { join } = require('node:path')
const { existsSync } = require('node:fs')

function libc() {
  if (process.platform !== 'linux') return ''
  try {
    return process.report.getReport().header.glibcVersionRuntime ? '-gnu' : '-musl'
  } catch {
    return '-gnu'
  }
}

const triple = `${process.platform}-${process.arch}${libc()}`
const local = join(__dirname, `tritandb.${triple}.node`)

function load() {
  if (existsSync(local)) return require(local)
  try {
    return require(`@tritandb/${triple}`)
  } catch (e) {
    throw new Error(
      `tritandb has no native build for ${triple}. Supported: linux-x64 and linux-arm64 ` +
        `(glibc and musl), darwin-x64 and darwin-arm64. To build from source: npm run build ` +
        `(needs Rust). Cause: ${e.message}`,
    )
  }
}

module.exports = load()
module.exports.triple = triple
