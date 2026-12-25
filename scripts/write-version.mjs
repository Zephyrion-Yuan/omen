#!/usr/bin/env node
import { readFileSync, writeFileSync } from 'node:fs'
import { resolve } from 'node:path'

const { version } = JSON.parse(readFileSync(resolve('package.json'), 'utf8'))
if (typeof version !== 'string' || !version.trim()) {
  throw Error('Invalid version in package.json')
}
writeFileSync(resolve('dist/version.json'), JSON.stringify({ version: version.trim() }) + '\n')
