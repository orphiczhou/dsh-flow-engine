// URE P0 · T-U12a（P-7）K 侧适配层导出测试：GENESIS_HASH / deriveGateId / requestDigestOf / digestOf
// 直通导出存在性、同引用（=== src 模块）、同结果，以及「以 GENESIS_HASH 开头的自建中心账本链
// 可被 verifyJournal 接受」（插件 lib/gate-center-store.js 的行格式 = 内核 journal v1 同形状）。
import { test } from 'node:test'
import assert from 'node:assert/strict'
import * as flowCore from '../index.js'
import * as capability from '../src/capability.js'
import * as journal from '../src/journal.js'

test('[U-12a-x1] 适配层导出存在且类型正确', () => {
  assert.equal(typeof flowCore.deriveGateId, 'function')
  assert.equal(typeof flowCore.requestDigestOf, 'function')
  assert.equal(typeof flowCore.digestOf, 'function')
  assert.equal(typeof flowCore.GENESIS_HASH, 'string')
  assert.ok(flowCore.GENESIS_HASH.length > 0)
})

test('[U-12a-x2] 与 src 模块同引用（===）：不复制第二套实现', () => {
  assert.equal(flowCore.deriveGateId, capability.deriveGateId)
  assert.equal(flowCore.requestDigestOf, capability.requestDigestOf)
  assert.equal(flowCore.digestOf, capability.digestOf)
  assert.equal(flowCore.GENESIS_HASH, journal.GENESIS_HASH)
})

test('[U-12a-x3] 同结果：deriveGateId / digestOf / requestDigestOf 与 src 直调一致', () => {
  const gateInput = {
    runId: 'R-TU12A',
    path: '/',
    planId: null,
    attempt: 1,
    questionDigest: 'sha256:q-tu12a',
    choicesDigest: 'sha256:c-tu12a',
  }
  assert.equal(flowCore.deriveGateId(gateInput), capability.deriveGateId(gateInput))
  const coreObject = { a: 1, b: 'x', c: null, d: undefined }
  assert.equal(flowCore.digestOf(coreObject), capability.digestOf(coreObject))
  const requestInput = {
    gateId: 'g-tu12a',
    attempt: 1,
    questionDigest: 'sha256:q-tu12a',
    choicesDigest: 'sha256:c-tu12a',
  }
  assert.equal(flowCore.requestDigestOf(requestInput), capability.requestDigestOf(requestInput))
})

test('[U-12a-x4] 自建中心账本链（run=gate-center，首条 prevHash=GENESIS_HASH）通过 verifyJournal', () => {
  // 行格式与插件 lib/gate-center-store.js 完全同形状：{ v:1, seq, ts, run:'gate-center',
  // event, payload, payloadHash, prevHash, hash }（v1 无 order；payloadHash = digestOf(payload)）。
  const makeEntry = (seq, event, payload, prevHash) => {
    const entry = {
      v: 1,
      seq,
      ts: 1000 + seq,
      run: 'gate-center',
      event,
      payload,
      payloadHash: flowCore.digestOf(payload),
      prevHash,
    }
    entry.hash = flowCore.hashJournalEntry(entry)
    return entry
  }
  const e1 = makeEntry(1, 'published', { centerEventId: 'gc-1', eventId: 'ev-tu12a', dedupKey: 'dk-1' }, flowCore.GENESIS_HASH)
  const e2 = makeEntry(
    2,
    'delivered',
    { centerEventId: 'gc-1', eventId: 'ev-tu12a', sink: 'jsonl', at: 2001 },
    e1.hash,
  )
  const e3 = makeEntry(
    3,
    'answered',
    { centerEventId: 'gc-1', eventId: 'ev-tu12a', decision: 'approve', at: 2002 },
    e2.hash,
  )
  const verdict = flowCore.verifyJournal([e1, e2, e3])
  assert.equal(verdict.ok, true)
  assert.equal(verdict.checked, 3)
  // 负例：首条 prevHash ≠ GENESIS_HASH → 链不通过（fail-closed）。
  const bad = makeEntry(1, 'published', { centerEventId: 'gc-1' }, e1.hash)
  assert.equal(flowCore.verifyJournal([bad]).ok, false)
})

test('[U-12a-x5] 篡改中心账本行（payload 改、hash 未重算）→ verifyJournal 红', () => {
  const makeEntry = (seq, event, payload, prevHash) => {
    const entry = {
      v: 1,
      seq,
      ts: 1000 + seq,
      run: 'gate-center',
      event,
      payload,
      payloadHash: flowCore.digestOf(payload),
      prevHash,
    }
    entry.hash = flowCore.hashJournalEntry(entry)
    return entry
  }
  const e1 = makeEntry(1, 'published', { centerEventId: 'gc-1', eventId: 'ev-tu12a', title: '原标题' }, flowCore.GENESIS_HASH)
  const e2 = makeEntry(2, 'expired', { centerEventId: 'gc-1', eventId: 'ev-tu12a', at: 2001 }, e1.hash)
  assert.equal(flowCore.verifyJournal([e1, e2]).ok, true)
  const tampered = { ...e1, payload: { ...e1.payload, title: '被篡改的标题' } }
  const verdict = flowCore.verifyJournal([tampered, e2])
  assert.equal(verdict.ok, false)
  // 首断点 = 第 1 行（payloadHash 与 payload 不一致）。
  assert.equal(verdict.firstBroken?.seq, 1)
})
