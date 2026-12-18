/**
 * URE/K-37 回归：技能目录无永久缓存（磁盘更新后下一次 load 返回新内容/新 sha256）。
 *
 * 实机背景：磁盘 skills/CATALOG.json 已是 1.1.0 / 14 模板，但 lib 顶部模块级 `cached`
 * 跨 plugin reload 永久返回旧 1.0.0，运行期缺 sk.lead-adaptive / sk.adaptive-worker，
 * 实机编译期 E_SKILL_UNKNOWN。
 *
 * 用例：
 *  ① loadSkillCatalogFile：复制现网 CATALOG.json 到临时目录 → v1.1.0 shaA；改 version→9.9.9
 *     后同进程再调 → shaB!==shaA 且 version=9.9.9、sha 与新字节一致（无永久缓存）；
 *     坏 JSON → {ok:false} 且 reason 不含绝对路径；不存在文件 → {ok:false} 不抛且不含路径。
 *  ② loadBundledSkillCatalog：bundled 入口可用，含 sk.lead-adaptive / sk.adaptive-worker，
 *     version / sha256 与盘上 CATALOG.json 一致。
 *  ③ catalogSummary：ok、templates.length===14、无 promptTemplate 键（摘要不泄漏正文）。
 */

import test from 'node:test'
import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { copyFileSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

import { loadSkillCatalogFile, loadBundledSkillCatalog, catalogSummary } from '../lib/skill-catalog.js'

const BUNDLED_CATALOG = path.join(path.dirname(fileURLToPath(import.meta.url)), '..', 'skills', 'CATALOG.json')

function sha256Of(bytes) {
  return createHash('sha256').update(bytes).digest('hex')
}

test('[K-37] loadSkillCatalogFile：每次读盘，同进程内文件更新后返回新 version 与新 sha256', () => {
  const dir = mkdtempSync(path.join(os.tmpdir(), 'ure-tu37-skill-catalog-'))
  const file = path.join(dir, 'CATALOG.json')
  try {
    copyFileSync(BUNDLED_CATALOG, file)
    const firstBytes = readFileSync(file)
    const first = loadSkillCatalogFile(file)
    assert.equal(first.ok, true, JSON.stringify(first))
    assert.equal(first.record.version, '1.1.0')
    assert.equal(first.sha256, sha256Of(firstBytes), 'sha256 与首次磁盘原始字节一致')
    assert.match(first.sha256, /^[0-9a-f]{64}$/)

    // 同进程内改动临时副本：version → 9.9.9（其余字段合法，仍通过 normalizeSkillCatalog）
    const updated = JSON.parse(firstBytes.toString('utf8'))
    updated.version = '9.9.9'
    writeFileSync(file, JSON.stringify(updated, null, 2), 'utf8')
    const secondBytes = readFileSync(file)
    const second = loadSkillCatalogFile(file)
    assert.equal(second.ok, true, JSON.stringify(second))
    assert.equal(second.record.version, '9.9.9', '无永久缓存：第二次调用读到新内容')
    assert.notEqual(second.sha256, first.sha256, '文件更新后 sha256 必须变化')
    assert.equal(second.sha256, sha256Of(secondBytes), 'sha256 与新磁盘原始字节一致')
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('[K-37] loadSkillCatalogFile：坏 JSON / 缺失文件 → {ok:false} 不抛，reason 不含绝对路径', () => {
  const dir = mkdtempSync(path.join(os.tmpdir(), 'ure-tu37-skill-catalog-bad-'))
  const file = path.join(dir, 'CATALOG.json')
  try {
    writeFileSync(file, '{ this is not valid json', 'utf8')
    const broken = loadSkillCatalogFile(file)
    assert.equal(broken.ok, false)
    assert.equal(typeof broken.reason, 'string')
    assert.ok(broken.reason.length > 0)
    assert.equal(broken.reason.includes(dir), false, '坏 JSON reason 不含临时目录绝对路径')
    assert.equal(broken.reason.includes(file), false, '坏 JSON reason 不含文件绝对路径')
    assert.equal(broken.reason.includes(dir.replaceAll('\\', '/')), false, '正斜杠形式也不泄漏')

    const missingFile = path.join(dir, 'MISSING.json')
    const missing = loadSkillCatalogFile(missingFile)
    assert.equal(missing.ok, false, '缺失文件不抛')
    assert.equal(typeof missing.reason, 'string')
    assert.equal(missing.reason.includes(dir), false, '缺失 reason 不含绝对路径')
    assert.equal(missing.reason.includes(missingFile), false, '缺失 reason 不含文件绝对路径')
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('[K-37] loadBundledSkillCatalog：bundled 入口可用且含自适应两技能，version/sha 与磁盘一致', () => {
  const entry = loadBundledSkillCatalog()
  assert.equal(entry.ok, true, JSON.stringify(entry))
  const templateIds = entry.record.templates.map((template) => template.id)
  assert.ok(templateIds.includes('sk.lead-adaptive'), '含 sk.lead-adaptive')
  assert.ok(templateIds.includes('sk.adaptive-worker'), '含 sk.adaptive-worker')

  const diskBytes = readFileSync(BUNDLED_CATALOG)
  const diskRecord = JSON.parse(diskBytes.toString('utf8'))
  assert.equal(entry.record.version, diskRecord.version, 'version 与盘上一致')
  assert.equal(entry.record.templates.length, diskRecord.templates.length, '模板数与盘上一致')
  assert.equal(entry.sha256, sha256Of(diskBytes), 'sha256 与盘上原始字节一致')
  assert.match(entry.sha256, /^[0-9a-f]{64}$/)

  const second = loadBundledSkillCatalog()
  assert.equal(second.ok, true, JSON.stringify(second))
  assert.equal(second.sha256, entry.sha256)
  assert.notStrictEqual(second, entry, 'bundled 入口无永久引用缓存：每次读盘返回新对象')
})

test('[K-37] catalogSummary：仍 ok，templates.length===14，无 promptTemplate 键', () => {
  const summary = catalogSummary()
  assert.equal(summary.ok, true, JSON.stringify(summary))
  assert.equal(summary.templates.length, 14)
  assert.equal(JSON.stringify(summary).includes('promptTemplate'), false, '摘要永不携带 promptTemplate 正文')
  for (const template of summary.templates) {
    assert.equal(Object.hasOwn(template, 'promptTemplate'), false, `模板 ${template.id} 无 promptTemplate 键`)
    assert.equal(template.mode, 'append')
  }
})
