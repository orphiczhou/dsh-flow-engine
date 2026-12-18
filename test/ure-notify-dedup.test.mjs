// URE/T-U25 插件侧测试：通知去重与退避（lib/notify-delivery.js 纯函数面 + lib/gate-center.js 编排面）
// 契约源：tmp/ure-t-u25/lead-brief.md §3 + 设计裁定 tmp/ure-t-u25/lead-design-notes.md §3（12 组逐行对应）。
//
// 用例映射（设计裁定 §3；组号 1–12）：
//   1   同 dedupKey 发布 5 次 → 同 eventId、published 行=1、deliver 恰 1 次          【编排面】
//   2   同 run 1 分钟内 25 条 → 第 11 条起洪泛退避 level=1..15、notBefore 封顶、deadline 钳制、账本行可见
//   3   sink 前 3 败后成：failed 行 ts=T/T+60s/T+360s、delivered 行 ts=T+1260s、attempt=1/2/3
//   4   sink 恒失败：恰 4 次尝试（1 首发+3 重试）、末次 nextRetryAt:null、此后不再调   【纯函数面：耗尽判定】
//   5   同 run 同分钟 12 条到点 → 1 张摘要卡、entries 按 urgency/路径深度排序、12 条成员 delivered + 1 条 digest: 留痕
//   6   定时器端口：失败后 60s/300s/900s 挂起、耗尽后不挂、dispose() 后 clear 被调、不传 timers 永不 set【编排面】
//   7   不投集合：已结算 / 过期（deadline / ttl）/ notBefore 未到不投；store===null 仍 {0,0,0}【纯函数面：不投判定】
//   8   SEC-01：payload 嵌套 evidence/receipt（大小写变体）→ E_GATE_STRAY + failed{nested-caller-evidence} + rejects；
//       真实载荷零剥离、payloadDigest 与改前同输入一致                                            【纯函数面：stripEvidenceLikeKeys】
//   9   SEC-04/05：回执只落 hostApprovalRef/panelReceiptId；调用方夹带 evidence/RECEIPT → E_USAGE 零账本写入
//                                                                                              【纯函数面：projectReceipt】
//   10  N5/N6：appendDelivered 抛错 → 后续 sink 仍投 + warn + traceFailed；缺省返回体仍恰三键【编排面】
//   11  配置闭集：retryDelaysMs:[]/负数、mergeThreshold:0、未知键 → 构造期 E_USAGE           【纯函数面：normalizeDeliveryPolicy】
//   12  既有零退化：三件套原样全绿（验收命令）；本文件锁缺省构造的 T-U19-P 基线行为        【编排面】
//
// 分阶段（任务书 §4）：阶段 A = 纯函数面（组 2/3/4/5/7/8/9/11 的「纯函数面」小节，23 例）；
// 阶段 B = 编排面小节（gate-center / gate-center-store 接线，组 1–12 编排侧）——两阶段均已落齐。
//
// R1 补丁轮（2026-12-11，复核处置）：组 3c（P0-1 主判据：自报 reason 的失败行进退避索引）/
// 组 8c（P0-1 负例：伪造行无 sink 不进索引）/ 组 5b（P2-3 singles 全局排序）/ 组 5c（P2-2
// compareNotice 双缺 publishedAt 不返回 NaN）/ 组 6c（P2-5 洪泛退避记录发布即排程）。
// R2 补丁轮（2026-12-11，Lead 抽查两条定时器竞态）：组 6d（R2-1 在途 redeliver 结尾不清
// publish 排的退避定时器）/ 组 6e（R2-2 在途期间到点被丢弃的触发恰补跑一次 delay 0）。
// R3 补丁轮（2026-12-11，R2 增量复核 F-R2-1 + Lead 追加 R3-2）：组 6f（R3-1 dispose 后外部
// redeliver 不再挂新定时器、不自续到重试耗尽）/ 组 6g（R3-2 补跑句柄 rerunHandle 单独登记、
// dispose 可清、清后手动触发不投递）。

import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import * as flowCore from '../flow-core/index.js'
import { createGateCenter } from '../lib/gate-center.js'
import { createGateCenterStore, noticeCoreOf } from '../lib/gate-center-store.js'
import {
  DELIVERY_POLICY_DEFAULT,
  URGENCY_RANK,
  normalizeDeliveryPolicy,
  floodBackoffOf,
  nextRetryAt,
  planDelivery,
  digestCardOf,
  stripEvidenceLikeKeys,
  projectReceipt,
} from '../lib/notify-delivery.js'

// 派发纪律：测试用固定基线时刻；分钟桶对齐（floor(BASE/60_000)*60_000）避免桶跨界假红。
const BASE = 1_700_000_000_000
const BUCKET_BASE = Math.floor(BASE / 60_000) * 60_000

function recordOf(overrides = {}) {
  return {
    eventId: 'ev-x',
    status: 'pending',
    source: { engine: 'ure', runId: 'R-1', path: '/n', nodeId: 'g' },
    kind: 'approval_request',
    title: 't',
    body: 'b',
    urgency: 'normal',
    deadline: null,
    ttl: null,
    choices: [{ id: 'approve' }],
    payload: { gateId: 'gate-x', attempt: 1 },
    replyTo: null,
    dedupKey: 'dk-x',
    publishedAt: BASE,
    ...overrides,
  }
}

// ───────────── 组 2 · 洪泛退避（纯函数面 floodBackoffOf）─────────────

test('[组2·pf] floodBackoffOf：rate < mergeThreshold → 无退避，notBefore=publishedAt', () => {
  for (const rate of [0, 1, 9]) {
    const out = floodBackoffOf({ publishedAt: BASE, rate, deadline: null, policy: DELIVERY_POLICY_DEFAULT })
    assert.deepEqual(out, { backoffLevel: 0, notBefore: BASE })
  }
})

test('[组2·pf] floodBackoffOf：level=rate−threshold+1；延迟 1/2/4/8 分钟后封顶 15 分钟', () => {
  const cases = [
    [10, 1, 60_000],
    [11, 2, 120_000],
    [12, 3, 240_000],
    [13, 4, 480_000],
    [14, 5, 900_000], // 60_000×2^4=960_000 → 封顶 900_000
    [15, 6, 900_000],
    [24, 15, 900_000],
    [1000, 991, 900_000], // 超大 level：2^990=Infinity → min 落封顶，不抛不溢出
  ]
  for (const [rate, level, delay] of cases) {
    const out = floodBackoffOf({ publishedAt: BASE, rate, deadline: null, policy: DELIVERY_POLICY_DEFAULT })
    assert.equal(out.backoffLevel, level, `rate=${rate}`)
    assert.equal(out.notBefore - BASE, delay, `rate=${rate} 延迟`)
  }
})

test('[组2·pf] floodBackoffOf：deadline 有限时 notBefore=min(notBefore, deadline)（不推迟过业务截止）', () => {
  const out = floodBackoffOf({
    publishedAt: BASE,
    rate: 10,
    deadline: BASE + 30_000,
    policy: DELIVERY_POLICY_DEFAULT,
  })
  assert.equal(out.backoffLevel, 1)
  assert.equal(out.notBefore, BASE + 30_000)
})

test('[组2·pf] floodBackoffOf：publishedAt 非有限 → {backoffLevel:0, notBefore:null}', () => {
  assert.deepEqual(floodBackoffOf({ publishedAt: NaN, rate: 10, deadline: null }), {
    backoffLevel: 0,
    notBefore: null,
  })
})

// ───────────── 组 3 · 重试时序（纯函数面 nextRetryAt）─────────────

test('[组3·pf] nextRetryAt：1/2/3 次失败 → +60s/+300s/+900s；4 次（1 首发+3 重试用尽）→ null', () => {
  const T = BASE
  assert.equal(nextRetryAt({ lastFailedAt: T, failedAttempts: 1, policy: DELIVERY_POLICY_DEFAULT }), T + 60_000)
  assert.equal(nextRetryAt({ lastFailedAt: T, failedAttempts: 2, policy: DELIVERY_POLICY_DEFAULT }), T + 300_000)
  assert.equal(nextRetryAt({ lastFailedAt: T, failedAttempts: 3, policy: DELIVERY_POLICY_DEFAULT }), T + 900_000)
  assert.equal(nextRetryAt({ lastFailedAt: T, failedAttempts: 4, policy: DELIVERY_POLICY_DEFAULT }), null)
  assert.equal(nextRetryAt({ lastFailedAt: T, failedAttempts: 99, policy: DELIVERY_POLICY_DEFAULT }), null)
})

test('[组3·pf] nextRetryAt：lastFailedAt 非有限 / attempts<1 → null', () => {
  assert.equal(nextRetryAt({ lastFailedAt: null, failedAttempts: 1 }), null)
  assert.equal(nextRetryAt({ lastFailedAt: BASE, failedAttempts: 0 }), null)
})

test('[组3·pf] planDelivery：失败行索引驱动退避——T+0 轮 deferred(T+60s)，T+60s 轮到点，第二次失败退 300s', () => {
  const policy = DELIVERY_POLICY_DEFAULT
  const rec = recordOf({ eventId: 'ev-r', publishedAt: BASE })
  const base = { records: [rec], delivered: [], sinks: ['s'], policy }

  // 第 1 次失败（at=T, attempt=1）：T 轮已过首发时刻（publishedAt=BASE=T）→ deferred T+60_000。
  const t1 = planDelivery({ ...base, failures: [{ eventId: 'ev-r', sink: 's', at: BASE, attempt: 1 }], now: BASE })
  assert.equal(t1.batches.length, 0)
  assert.deepEqual(t1.deferred, [{ eventId: 'ev-r', sink: 's', cause: 'retry', at: BASE + 60_000 }])
  assert.equal(t1.items, 1)

  // T+60_000 轮：到点可投。
  const t2 = planDelivery({
    ...base,
    failures: [{ eventId: 'ev-r', sink: 's', at: BASE, attempt: 1 }],
    now: BASE + 60_000,
  })
  assert.equal(t2.batches.length, 1)
  assert.equal(t2.batches[0].kind, 'single')
  assert.equal(t2.deferred.length, 0)

  // 第 2 次失败（at=T+60_000, attempt=2）：退 300s。
  const t3 = planDelivery({
    ...base,
    failures: [{ eventId: 'ev-r', sink: 's', at: BASE + 60_000, attempt: 2 }],
    now: BASE + 60_000,
  })
  assert.deepEqual(t3.deferred, [{ eventId: 'ev-r', sink: 's', cause: 'retry', at: BASE + 360_000 }])

  // 第 3 次失败（at=T+360_000, attempt=3）：退 900s → T+1_260_000 到点（组 3 的成功时刻）。
  const t4 = planDelivery({
    ...base,
    failures: [{ eventId: 'ev-r', sink: 's', at: BASE + 360_000, attempt: 3 }],
    now: BASE + 360_000,
  })
  assert.deepEqual(t4.deferred, [{ eventId: 'ev-r', sink: 's', cause: 'retry', at: BASE + 1_260_000 }])
})

// ───────────── 组 4 · 耗尽（纯函数面）─────────────

test('[组4·pf] planDelivery：失败 4 次（首发+3 重试）→ exhausted、不再排批次、items 归零', () => {
  const rec = recordOf({ eventId: 'ev-e', publishedAt: BASE })
  const out = planDelivery({
    records: [rec],
    delivered: [],
    failures: [{ eventId: 'ev-e', sink: 's', at: BASE, attempt: 4 }],
    sinks: ['s'],
    now: BASE,
    policy: DELIVERY_POLICY_DEFAULT,
  })
  assert.deepEqual(out.exhausted, [{ eventId: 'ev-e', sink: 's', attempts: 4 }])
  assert.equal(out.batches.length, 0)
  assert.equal(out.deferred.length, 0)
  assert.equal(out.items, 0)
})

// ───────────── 组 5 · 合并摘要（纯函数面 planDelivery + digestCardOf）─────────────

test('[组5·pf] planDelivery：同 run 同分钟桶 12 条到点 → 单 sink 一张 digest 批次、entries 排序正确', () => {
  const records = []
  for (let i = 0; i < 12; i += 1) {
    records.push(
      recordOf({
        eventId: `ev-${String(i).padStart(2, '0')}`,
        source: { engine: 'ure', runId: 'R-digest', path: `/n${i % 3}`, nodeId: 'g' },
        urgency: i < 3 ? 'high' : i === 11 ? 'urgent' : 'normal', // 'urgent' = 未知档位 → 排最后
        publishedAt: BUCKET_BASE + i * 1_000,
      }),
    )
  }
  const out = planDelivery({
    records,
    delivered: [],
    failures: [],
    sinks: ['s'],
    now: BUCKET_BASE + 120_000,
    policy: DELIVERY_POLICY_DEFAULT,
  })
  assert.equal(out.batches.length, 1)
  const batch = out.batches[0]
  assert.equal(batch.sink, 's')
  assert.equal(batch.kind, 'digest')
  assert.equal(batch.items.length, 12)
  const bucket = Math.floor((BUCKET_BASE + 0) / 60_000)
  assert.equal(batch.key, `digest:R-digest:${bucket}`)
  assert.equal(batch.digestId, `digest:R-digest:${bucket}:12`)
  assert.equal(batch.via, batch.digestId)
  // 排序：high（档位降序）在前；同档内路径深度升序；再 publishedAt 升序；未知档位（'urgent'）最后。
  assert.equal(batch.digest.entries[0].eventId, 'ev-00')
  assert.equal(batch.digest.entries[2].urgency, 'high')
  assert.equal(batch.digest.entries[11].eventId, 'ev-11')
  assert.equal(batch.digest.count, 12)
  // 摘要卡不含 prompt / payload 正文。
  assert.equal(batch.digest.payload, undefined)
  assert.equal(batch.digest.choices, undefined)
  for (const entry of batch.digest.entries) {
    assert.deepEqual(Object.keys(entry).sort(), ['deadline', 'eventId', 'gateId', 'kind', 'source', 'title', 'urgency'])
    assert.equal(entry.gateId, 'gate-x')
  }
})

test('[组5·pf] planDelivery：桶内不足阈值（9 条）→ 不合并，走 single 批次', () => {
  const records = []
  for (let i = 0; i < 9; i += 1) {
    records.push(
      recordOf({
        eventId: `ev-s${i}`,
        source: { engine: 'ure', runId: 'R-single', path: '/n', nodeId: 'g' },
        publishedAt: BUCKET_BASE + i * 1_000,
      }),
    )
  }
  const out = planDelivery({
    records,
    delivered: [],
    failures: [],
    sinks: ['s'],
    now: BUCKET_BASE + 120_000,
    policy: DELIVERY_POLICY_DEFAULT,
  })
  assert.equal(out.batches.length, 1)
  assert.equal(out.batches[0].kind, 'single')
  assert.equal(out.batches[0].items.length, 9)
  assert.equal(out.batches[0].key, 'single')
})

test('[组5·pf] planDelivery：跨分钟桶 / 跨 runId 不合并；分桶按 floor(publishedAt/windowMs)', () => {
  const a = recordOf({
    eventId: 'ev-b1',
    source: { engine: 'ure', runId: 'R-b1', path: '/n', nodeId: 'g' },
    publishedAt: BUCKET_BASE + 5_000,
  })
  const b = recordOf({
    eventId: 'ev-b2',
    source: { engine: 'ure', runId: 'R-b1', path: '/n', nodeId: 'g' },
    publishedAt: BUCKET_BASE + 5_000,
  })
  const c = recordOf({
    eventId: 'ev-c1',
    source: { engine: 'ure', runId: 'R-b1', path: '/n', nodeId: 'g' },
    publishedAt: BUCKET_BASE + 65_000, // 下一分钟桶
  })
  const d = recordOf({
    eventId: 'ev-d1',
    source: { engine: 'ure', runId: 'R-b2', path: '/n', nodeId: 'g' },
    publishedAt: BUCKET_BASE + 5_000, // 同桶但不同 runId
  })
  const merged = []
  for (let i = 0; i < 10; i += 1) {
    merged.push(
      recordOf({
        eventId: `ev-bx${i}`,
        source: { engine: 'ure', runId: 'R-b1', path: '/n', nodeId: 'g' },
        publishedAt: BUCKET_BASE + 5_000,
      }),
    )
  }
  const out = planDelivery({
    records: [a, b, c, d, ...merged],
    delivered: [],
    failures: [],
    sinks: ['s'],
    now: BUCKET_BASE + 120_000,
    policy: DELIVERY_POLICY_DEFAULT,
  })
  // R-b1 桶内 = a+b+merged 12 条 → digest；c（下一桶）与 d（另一 run）→ single。
  const digests = out.batches.filter((batch) => batch.kind === 'digest')
  const singles = out.batches.filter((batch) => batch.kind === 'single')
  assert.equal(digests.length, 1)
  assert.equal(digests[0].items.length, 12)
  assert.equal(singles.length, 1)
  assert.deepEqual(
    singles[0].items.map((item) => item.eventId).sort(),
    ['ev-c1', 'ev-d1'],
  )
})

test('[组5b·pf] P2-3：单张批次全局排序——跨桶 singles 按 compareNotice 全局 urgency 降序（非桶序拼接）', () => {
  // 两个不同分钟桶（各 1 条 < 阈值 → singles）：旧桶 normal、新桶 high。
  // 旧实现按桶首现序拼接 → [旧, 新]；修复后全局排序 → high 在前。
  const old = recordOf({
    eventId: 'ev-a-old',
    source: { engine: 'ure', runId: 'R-g5b', path: '/n', nodeId: 'g' },
    urgency: 'normal',
    publishedAt: BUCKET_BASE,
  })
  const fresh = recordOf({
    eventId: 'ev-b-new',
    source: { engine: 'ure', runId: 'R-g5b', path: '/n', nodeId: 'g' },
    urgency: 'high',
    publishedAt: BUCKET_BASE + 120_000, // 下一分钟桶
  })
  const out = planDelivery({
    records: [old, fresh],
    delivered: [],
    failures: [],
    sinks: ['s'],
    now: BUCKET_BASE + 300_000,
    policy: DELIVERY_POLICY_DEFAULT,
  })
  const singles = out.batches.filter((batch) => batch.kind === 'single')
  assert.equal(singles.length, 1)
  assert.deepEqual(
    singles[0].items.map((item) => item.eventId),
    ['ev-b-new', 'ev-a-old'],
    '跨桶 singles 全局 urgency 降序（R1-P2-3）',
  )
})

test('[组5c·pf] P2-2：compareNotice 双缺 publishedAt → 不返回 NaN，eventId 兜底决定顺序', () => {
  // 两条均无 publishedAt（publishedAtOrLast 同为 +Infinity，相减 = NaN）：修复前比较器返回 NaN
  // → 排序结果未定义；修复后双缺视为该键相等，落 eventId 兜底。插入序与 eventId 序刻意相反。
  const a = recordOf({
    eventId: 'ev-a',
    source: { engine: 'ure', runId: 'R-g5c', path: '/n', nodeId: 'g' },
    publishedAt: null,
  })
  const b = recordOf({
    eventId: 'ev-b',
    source: { engine: 'ure', runId: 'R-g5c', path: '/n', nodeId: 'g' },
    publishedAt: null,
  })
  const out = planDelivery({
    records: [b, a],
    delivered: [],
    failures: [],
    sinks: ['s'],
    now: BUCKET_BASE,
    policy: DELIVERY_POLICY_DEFAULT,
  })
  const singles = out.batches.filter((batch) => batch.kind === 'single')
  assert.equal(singles.length, 1)
  assert.deepEqual(
    singles[0].items.map((item) => item.eventId),
    ['ev-a', 'ev-b'],
    '双缺 publishedAt 时按 eventId 升序兜底——结果确定（R1-P2-2）',
  )
})

test('[组5·pf] digestCardOf：独立调用形状（不含 bucket、不含 prompt/payload；entries 排序）', () => {
  const items = [
    recordOf({ eventId: 'ev-z', urgency: 'normal', publishedAt: BASE + 2_000 }),
    recordOf({ eventId: 'ev-a', urgency: 'high', publishedAt: BASE + 3_000 }),
    recordOf({ eventId: 'ev-m', urgency: 'normal', publishedAt: BASE + 1_000 }),
  ]
  const card = digestCardOf({ runId: 'R-x', bucket: 28, items, generatedAt: BASE + 10_000 })
  assert.deepEqual(Object.keys(card).sort(), ['count', 'entries', 'generatedAt', 'kind', 'runId'])
  assert.equal(card.kind, 'digest')
  assert.equal(card.runId, 'R-x')
  assert.equal(card.count, 3)
  assert.equal(card.generatedAt, BASE + 10_000)
  assert.deepEqual(
    card.entries.map((entry) => entry.eventId),
    ['ev-a', 'ev-m', 'ev-z'],
  )
  assert.equal(card.entries[0].gateId, 'gate-x')
})

// ───────────── 组 7 · 不投集合（纯函数面 planDelivery）─────────────

test('[组7·pf] planDelivery：已结算（status!=pending）不投', () => {
  const out = planDelivery({
    records: [recordOf({ eventId: 'ev-s', status: 'settled' })],
    delivered: [],
    failures: [],
    sinks: ['s'],
    now: BASE,
    policy: DELIVERY_POLICY_DEFAULT,
  })
  assert.equal(out.items, 0)
  assert.equal(out.batches.length, 0)
})

test('[组7·pf] planDelivery：过期（deadline 已过 / publishedAt+ttl 已过）不投', () => {
  const deadlineExpired = planDelivery({
    records: [recordOf({ eventId: 'ev-dl', deadline: BASE - 1 })],
    delivered: [],
    failures: [],
    sinks: ['s'],
    now: BASE,
    policy: DELIVERY_POLICY_DEFAULT,
  })
  assert.equal(deadlineExpired.items, 0)

  const ttlExpired = planDelivery({
    records: [recordOf({ eventId: 'ev-ttl', publishedAt: BASE - 120_000, ttl: 60_000 })],
    delivered: [],
    failures: [],
    sinks: ['s'],
    now: BASE,
    policy: DELIVERY_POLICY_DEFAULT,
  })
  assert.equal(ttlExpired.items, 0)
  assert.equal(ttlExpired.batches.length, 0)
})

test('[组7·pf] planDelivery：notBefore 未到 → deferred（cause:not-before）、不投批次、items 计数含 deferred', () => {
  const out = planDelivery({
    records: [recordOf({ eventId: 'ev-nb', delivery: { backoffLevel: 1, notBefore: BASE + 60_000 } })],
    delivered: [],
    failures: [],
    sinks: ['s'],
    now: BASE,
    policy: DELIVERY_POLICY_DEFAULT,
  })
  assert.equal(out.batches.length, 0)
  assert.deepEqual(out.deferred, [{ eventId: 'ev-nb', sink: 's', cause: 'not-before', at: BASE + 60_000 }])
  assert.deepEqual(out.waiting, [{ eventId: 'ev-nb', at: BASE + 60_000 }])
  assert.equal(out.items, 1)

  // 到点后可投。
  const due = planDelivery({
    records: [recordOf({ eventId: 'ev-nb', delivery: { backoffLevel: 1, notBefore: BASE + 60_000 } })],
    delivered: [],
    failures: [],
    sinks: ['s'],
    now: BASE + 60_000,
    policy: DELIVERY_POLICY_DEFAULT,
  })
  assert.equal(due.batches.length, 1)
})

test('[组7·pf] planDelivery：已投 (eventId,sink) 跳过；全 sink 已投 → items=0；未注册 sink 的已投行不影响其它 sink', () => {
  const rec = recordOf({ eventId: 'ev-dv', publishedAt: BASE })
  const all = planDelivery({
    records: [rec],
    delivered: [{ eventId: 'ev-dv', sink: 's' }],
    failures: [],
    sinks: ['s'],
    now: BASE,
    policy: DELIVERY_POLICY_DEFAULT,
  })
  assert.equal(all.items, 0)
  assert.equal(all.batches.length, 0)

  const otherSink = planDelivery({
    records: [rec],
    delivered: [{ eventId: 'ev-dv', sink: 'jsonl' }],
    failures: [],
    sinks: ['s'],
    now: BASE,
    policy: DELIVERY_POLICY_DEFAULT,
  })
  assert.equal(otherSink.items, 1)
  assert.equal(otherSink.batches.length, 1)
})

// ───────────── 组 8 · SEC-01（纯函数面 stripEvidenceLikeKeys）─────────────

test('[组8·pf] stripEvidenceLikeKeys：嵌套 receipt/evidence/Receipt（大小写变体）全剥离并记路径', () => {
  const payload = {
    gateId: 'gate-x',
    attempt: 1,
    receipt: { hostApprovalRef: 'APR-evil' },
    nested: { Evidence: 'x', deep: { evidence: { any: 1 } } },
    list: [{ receipt: 'r' }, { ok: 1 }],
    Receipt: 'RECEIPT',
  }
  const { value, dropped } = stripEvidenceLikeKeys(payload)
  assert.deepEqual(dropped.sort(), ['Receipt', 'list.0.receipt', 'nested.Evidence', 'nested.deep.evidence', 'receipt'])
  assert.equal(value.gateId, 'gate-x')
  assert.equal(value.attempt, 1)
  assert.equal(value.receipt, undefined)
  assert.equal(value.Receipt, undefined)
  assert.equal(value.nested.Evidence, undefined)
  assert.equal(value.nested.deep.evidence, undefined)
  assert.deepEqual(value.list, [{}, { ok: 1 }])
  assert.equal(value.nested.deep !== undefined && Object.keys(value.nested.deep).length, 0)
})

test('[组8·pf] stripEvidenceLikeKeys：evidenceClass 等前缀键不动；无剥离 → dropped 空且值等价', () => {
  const payload = { gateId: 'gate-x', evidenceClass: 'HOST_APPROVAL', evidenceclasses: 1, receipts: 2, a: { b: [3, { c: 'd' }] } }
  const { value, dropped } = stripEvidenceLikeKeys(payload)
  assert.deepEqual(dropped, [])
  assert.deepEqual(value, payload)
})

test('[组8·pf] stripEvidenceLikeKeys：非对象入参 → 原样返回、零剥离', () => {
  for (const input of [undefined, null, 42, 'x', true]) {
    const { value, dropped } = stripEvidenceLikeKeys(input)
    assert.equal(value, input)
    assert.deepEqual(dropped, [])
  }
})

// ───────────── 组 9 · SEC-04（纯函数面 projectReceipt）─────────────

test('[组9·pf] projectReceipt：只留 hostApprovalRef/panelReceiptId 两键（缺键不写、非字符串不写）', () => {
  assert.deepEqual(projectReceipt({ hostApprovalRef: 'APR-1', nonce: 'n', extra: { a: 1 } }), {
    hostApprovalRef: 'APR-1',
  })
  assert.deepEqual(projectReceipt({ panelReceiptId: 'pr-1', nonce: 'n' }), { panelReceiptId: 'pr-1' })
  assert.deepEqual(projectReceipt({ hostApprovalRef: 'APR-1', panelReceiptId: 'pr-1', nonce: 'n' }), {
    hostApprovalRef: 'APR-1',
    panelReceiptId: 'pr-1',
  })
  assert.deepEqual(projectReceipt({ nonce: 'only' }), {})
  assert.deepEqual(projectReceipt({ hostApprovalRef: 42, panelReceiptId: null }), {})
  for (const input of [null, undefined, 'str', 42]) {
    assert.equal(projectReceipt(input), null)
  }
})

// ───────────── 组 11 · 配置闭集（纯函数面 normalizeDeliveryPolicy）─────────────

test('[组11·pf] normalizeDeliveryPolicy：缺省 → 默认策略（五键齐全、可安全持有副本）', () => {
  for (const input of [undefined, null]) {
    const { policy, problems } = normalizeDeliveryPolicy(input)
    assert.deepEqual(problems, [])
    assert.deepEqual(policy, {
      retryDelaysMs: [60_000, 300_000, 900_000],
      mergeThreshold: 10,
      windowMs: 60_000,
      floodBackoffBaseMs: 60_000,
      floodBackoffCapMs: 900_000,
    })
    policy.retryDelaysMs.push(1)
    assert.deepEqual(normalizeDeliveryPolicy(undefined).policy.retryDelaysMs, [60_000, 300_000, 900_000])
  }
  const empty = normalizeDeliveryPolicy({})
  assert.deepEqual(empty.problems, [])
  assert.deepEqual(empty.policy.mergeThreshold, 10)
})

test('[组11·pf] normalizeDeliveryPolicy：闭集外输入 → problems（不静默钳制、不部分采纳）', () => {
  const bad = [
    { retryDelaysMs: [] },
    { retryDelaysMs: [60_000, -1] },
    { retryDelaysMs: '60s' },
    { mergeThreshold: 0 },
    { mergeThreshold: 2.5 },
    { windowMs: -5 },
    { floodBackoffBaseMs: 0 },
    { floodBackoffCapMs: null },
    { unknownKey: 1 },
  ]
  for (const input of bad) {
    const { policy, problems } = normalizeDeliveryPolicy(input)
    assert.equal(policy, undefined, `必须拒绝：${JSON.stringify(input)}`)
    assert.ok(problems.length > 0, `必须报告 problems：${JSON.stringify(input)}`)
    assert.ok(problems.every((p) => p.startsWith('deliveryPolicy.')), 'problems 键名口径')
  }
  assert.deepEqual(normalizeDeliveryPolicy('fast').problems, ['deliveryPolicy'])
  // 合法覆盖逐键生效。
  const ok = normalizeDeliveryPolicy({ retryDelaysMs: [1_000], mergeThreshold: 2, windowMs: 5_000 })
  assert.deepEqual(ok.problems, [])
  assert.deepEqual(ok.policy.retryDelaysMs, [1_000])
  assert.equal(ok.policy.mergeThreshold, 2)
  assert.equal(ok.policy.windowMs, 5_000)
  assert.equal(ok.policy.floodBackoffBaseMs, 60_000)
})

// ───────────── 常量导出面 ─────────────

test('[pf] DELIVERY_POLICY_DEFAULT / URGENCY_RANK 导出面冻结', () => {
  assert.deepEqual(DELIVERY_POLICY_DEFAULT.retryDelaysMs, [60_000, 300_000, 900_000])
  assert.equal(DELIVERY_POLICY_DEFAULT.mergeThreshold, 10)
  assert.equal(DELIVERY_POLICY_DEFAULT.windowMs, 60_000)
  assert.deepEqual(URGENCY_RANK, { high: 2, normal: 1 })
})

// ═══════════════════════ 阶段 B · 编排面（gate-center / gate-center-store 接线） ═══════════════════════
// 造法与 ure-gate-center-store.test.mjs 同款：真实 flow-core 适配层 + 挂起 run + 中心账本 store。
// [组N·编排] 与任务书 §4 组映射一一对应（组 12「既有零退化」由验收三件套原样全绿覆盖，
// 不在本文件内重复造用例）。

const { GATE_OPENED, GATE_DECIDED, GATE_APPLIED, RUN_ENDED } = flowCore.JOURNAL_EVENT

function tempDir(prefix) {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix))
}

function isPlainObject(value) {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

/** 即答执行器（桥形状）。 */
function makeExecutor() {
  return {
    async run(nodeSpec, _input, scope) {
      return { output: { ok: true, node: nodeSpec.id }, sessionId: `sess:${scope.runId}:${nodeSpec.id}`, stopReason: 'completed' }
    },
  }
}

/** 永远 pending 的审批端口（run 以 suspended 返回）。 */
function pendingPort() {
  return {
    available: () => true,
    async request() {
      return { kind: 'pending', ref: 'APR-PENDING' }
    },
    mint() {},
    verifyRef() {
      return { valid: false, reason: 'unknown approvalRef' }
    },
  }
}

/** 单门禁 DSL（start → g(human_gate) → s2(session) → end；dag 面合法）。 */
function gateFlowOf(id, gateConfig = {}) {
  return {
    id,
    dslVersion: '0.1',
    nodes: [
      { id: 'start', type: 'start' },
      { id: 'g', type: 'human_gate', config: { prompt: '是否批准发布？', timeoutMs: 3_600_000, ...gateConfig } },
      { id: 's2', type: 'session', config: { prompt: 'do s2' } },
      { id: 'end', type: 'end' },
    ],
    edges: [
      { from: 'start', to: 'g' },
      { from: 'g', to: 's2' },
      { from: 's2', to: 'end' },
    ],
  }
}

function readEntries(dir, runId) {
  const file = path.join(dir, 'runs', `${runId}.jsonl`)
  if (!fs.existsSync(file)) return null
  const parsed = []
  for (const line of fs.readFileSync(file, 'utf8').split('\n')) {
    if (line.trim() === '') continue
    try {
      parsed.push(JSON.parse(line))
    } catch {
      // 半行（并发写盘窗口）：跳过。
    }
  }
  return parsed
}

function entryOf(entries, event) {
  return entries?.find((item) => item.event === event) ?? null
}

function payloadOf(entries, event) {
  const found = entryOf(entries, event)
  return found ? found.payload : null
}

/** 挂起 run：适配层 run → suspended；读出 gate/opened 载荷。 */
async function suspendedRun(runId) {
  const dir = tempDir(`ure-tu25-${runId.toLowerCase()}-`)
  const adapter = flowCore.createEngine({ executor: makeExecutor() })
  const flow = gateFlowOf(`ure-tu25-${runId}`)
  const result = await adapter.run({ flow, runId, storageDir: dir, approvalPort: pendingPort(), engineFace: 'dag' })
  assert.equal(result.status, 'suspended', `run 必须挂起：${JSON.stringify(result.error ?? result)}`)
  const entries = readEntries(dir, runId)
  const opened = payloadOf(entries, GATE_OPENED)
  assert.ok(opened !== null, '必须落 gate/opened')
  return { adapter, dir, flow, result, entries, opened, gateId: opened.gateId, runId }
}

/** 从 gate/opened 载荷构造中心发布载荷（store 模式：source.path='/' 根级路径与引擎派生一致）。 */
function storePublishInputOf(runId, opened, capability, overrides = {}) {
  const base = {
    capability,
    eventId: `ev-${runId}`,
    source: { engine: 'ure', runId, path: '/', nodeId: 'g', sessionId: null, label: null },
    kind: 'approval_request',
    title: `待审批 ${runId}`,
    body: '是否批准发布？',
    urgency: 'normal',
    deadline: null,
    ttl: 3_600_000,
    choices: [
      { id: 'approve', label: '批准' },
      { id: 'reject', label: '驳回' },
    ],
    payload: {
      gateId: opened.gateId,
      planId: null,
      attempt: opened.attempt,
      questionDigest: opened.questionDigest,
      choicesDigest: opened.choicesDigest,
    },
    replyTo: { kind: 'gate', ref: opened.gateId },
    dedupKey: `${runId}:${opened.gateId}:${opened.attempt}`,
  }
  // overrides 逐键覆盖（eventId / dedupKey / urgency / deadline 等做洪泛与合并用例）。
  return { ...base, ...overrides }
}

/** 通道适配器登记表（T-U12a 同款断言；host-approval 出宿主回执证据）。 */
function channelRegistry({ hostApprovalRef = 'APR-TU25-1' } = {}) {
  return {
    'host-approval': ({ runId, gateId, record, context }) => {
      assert.ok(typeof runId === 'string' && runId.length > 0, '适配器收到 runId')
      assert.ok(typeof gateId === 'string' && gateId.length > 0, '适配器收到 gateId')
      assert.ok(record?.payload?.gateId === gateId, '适配器收到中心记录副本')
      assert.equal(context, 'ctx-tu25', 'context 原样透传')
      return { source: 'human', channel: 'host-approval', actor: 'user-1', receipt: { hostApprovalRef } }
    },
    panel: ({ runId, record }) => {
      assert.ok(typeof runId === 'string' && runId.length > 0, '适配器收到 runId')
      return { source: 'human', channel: 'panel', actor: 'user-panel', receipt: { panelReceiptId: 'pr-tu25' } }
    },
  }
}

function settleArgsOf(runId, gateId, overrides = {}) {
  return {
    runId,
    gateId,
    via: 'host-approval',
    decision: 'approve',
    rationale: '同意发布',
    context: 'ctx-tu25',
    ...overrides,
  }
}

function settleOptionsOf(flow, dir) {
  return { flowInput: flow, journalDir: path.join(dir, 'runs'), engineFace: 'dag' }
}

/** 引擎调用计数包装。 */
function countingEngine(engine) {
  const calls = { capabilitiesOf: 0, prepareSettlement: 0, applySettlement: 0 }
  return {
    calls,
    engine: {
      capabilitiesOf(runId) {
        calls.capabilitiesOf += 1
        return engine.capabilitiesOf(runId)
      },
      prepareSettlement(runId, gateId, payload, draft) {
        calls.prepareSettlement += 1
        return engine.prepareSettlement(runId, gateId, payload, draft)
      },
      async applySettlement(runId, settleCapability, envelope, options) {
        calls.applySettlement += 1
        return engine.applySettlement(runId, settleCapability, envelope, options)
      },
    },
  }
}

async function capture(promise) {
  try {
    return { ok: true, value: await promise }
  } catch (error) {
    return { ok: false, error }
  }
}

function captureSync(fn) {
  try {
    return { ok: true, value: fn() }
  } catch (error) {
    return { ok: false, error }
  }
}

function rmDir(dir) {
  fs.rmSync(dir, { recursive: true, force: true })
}

/** kernel 子集（与 lib/core-adapter.js 挂载面一致：flow-core/index.js 公开导出直通）。 */
function storeKernelOf() {
  return {
    hashJournalEntry: flowCore.hashJournalEntry,
    verifyJournal: flowCore.verifyJournal,
    readJournal: flowCore.readJournal,
    journalFilePath: flowCore.journalFilePath,
    canonicalJson: flowCore.canonicalJson,
    digestOf: flowCore.digestOf,
    deriveGateId: flowCore.deriveGateId,
    requestDigestOf: flowCore.requestDigestOf,
    GENESIS_HASH: flowCore.GENESIS_HASH,
  }
}

/** 创建并 open 一个 store（engineStatus 缺省 'suspended'——本文件 run 全部挂起态）。 */
async function openStore(options) {
  const logs = []
  const store = createGateCenterStore({
    kernel: storeKernelOf(),
    engineStatus: async () => 'suspended',
    engineFingerprint: () => 'sha256:engineA',
    log: (levelOrMessage, message) => logs.push(typeof message === 'string' ? message : String(levelOrMessage)),
    ...options,
  })
  const state = await store.open()
  return { store, state, logs }
}

function readLedgerLines(centerDir) {
  const file = path.join(centerDir, 'pending.jsonl')
  if (!fs.existsSync(file)) return []
  return fs
    .readFileSync(file, 'utf8')
    .split('\n')
    .filter((line) => line.trim() !== '')
    .map((line) => JSON.parse(line))
}

async function waitFor(predicate, { timeoutMs = 10_000, label = 'condition' } = {}) {
  const deadline = Date.now() + timeoutMs
  for (;;) {
    if (await predicate()) return
    if (Date.now() > deadline) throw new Error(`waitFor 超时：${label}`)
    await new Promise((resolve) => setTimeout(resolve, 20))
  }
}

// ───────────── 组 1 · 去重基线（编排面 redeliver） ─────────────

test('[组1·编排] publish → redeliver 单次投递；第二轮零调用；缺省返回体恰三键；delivery 门线入记录', { timeout: 120_000 }, async () => {
  const h = await suspendedRun('R-TU25-BASE')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    const T = BUCKET_BASE
    let NOW = T
    const { store } = await openStore({ dir: centerDir, runsDir: path.join(h.dir, 'runs'), now: () => NOW })
    const center = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    const published = center.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    // T-U25：发布返回体带投递门线（纯数据随行透传 / 落账）。
    assert.deepEqual(published.delivery, { backoffLevel: 0, notBefore: T })
    assert.deepEqual(center.items()[0].delivery, { backoffLevel: 0, notBefore: T })
    // 设计裁定 §3 组1：同 dedupKey 连发 5 次 → 同 eventId、内存恰 1 条、账本恰 1 行 published。
    for (let i = 0; i < 4; i += 1) {
      const again = center.publish(storePublishInputOf(h.runId, h.opened, view.publish))
      assert.equal(again.eventId, published.eventId)
      assert.deepEqual(again.delivery, { backoffLevel: 0, notBefore: T })
    }
    assert.equal(center.items().length, 1)
    assert.equal(store.pending().length, 1)
    assert.equal(readLedgerLines(centerDir).filter((r) => r.event === 'published').length, 1)
    const delivered = []
    center.registerSink({
      name: 'test-sink',
      deliver: async (item) => {
        delivered.push(item.eventId)
        return { ok: true }
      },
    })
    const first = await center.redeliver({ now: T, detail: true })
    assert.deepEqual(
      {
        items: first.items,
        delivered: first.delivered,
        failed: first.failed,
        digests: first.digests,
        deferred: first.deferred,
        exhausted: first.exhausted,
        traceFailed: first.traceFailed,
        failures: first.failures,
      },
      { items: 1, delivered: 1, failed: 0, digests: 0, deferred: [], exhausted: [], traceFailed: [], failures: [] },
    )
    assert.deepEqual(delivered, [`ev-${h.runId}`])
    // 同刻再拉：已投 (eventId, sink) 跳过——sink 零新调用、缺省返回体恰三键（任务书 §3 硬约束）。
    const again = await center.redeliver({ now: T + 5_000 })
    assert.deepEqual(again, { items: 0, delivered: 0, failed: 0 })
    assert.deepEqual(Object.keys(again).sort(), ['delivered', 'failed', 'items'])
    assert.equal(delivered.length, 1)
    store.close()
  } finally {
    rmDir(h.dir)
  }
})

// ───────────── 组 2 · 洪泛退避（编排面：同 run 同刻连发 26 条） ─────────────

test('[组2·编排] 同 run 26 条连发：档位/notBefore 落账；首轮 1 张 digest 投 10 条 + 16 条 deferred；第二轮 sink 零新调用', { timeout: 180_000 }, async () => {
  const h = await suspendedRun('R-TU25-FLOOD')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    const T = BUCKET_BASE
    let NOW = T
    const { store } = await openStore({ dir: centerDir, runsDir: path.join(h.dir, 'runs'), now: () => NOW })
    const center = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    // 26 条：前 10 条档位 0（即刻可投）；第 11 条起 level=rate−10+1 指数退避；第 26 条 deadline 钳制。
    for (let i = 1; i <= 26; i += 1) {
      const overrides = {
        eventId: `ev-burst-${String(i).padStart(2, '0')}`,
        dedupKey: `dk-burst-${i}`,
        urgency: i === 3 || i === 7 ? 'high' : 'normal',
      }
      if (i === 26) overrides.deadline = T + 30_000
      center.publish(storePublishInputOf(h.runId, h.opened, view.publish, overrides))
    }
    const all = center.items()
    assert.equal(all.length, 26)
    // 档位与门线（pf 面公式在编排侧落账）。
    assert.deepEqual(all[9].delivery, { backoffLevel: 0, notBefore: T })
    assert.deepEqual(all[10].delivery, { backoffLevel: 1, notBefore: T + 60_000 })
    assert.deepEqual(all[14].delivery, { backoffLevel: 5, notBefore: T + 900_000 })
    assert.deepEqual(all[25].delivery, { backoffLevel: 16, notBefore: T + 30_000 }, 'deadline 钳制不推迟过业务截止')
    const sinkCards = []
    center.registerSink({
      name: 'test-sink',
      deliver: async (card) => {
        sinkCards.push(card)
        return { ok: true }
      },
    })
    const detail = await center.redeliver({ now: T, detail: true })
    assert.equal(detail.items, 26)
    assert.equal(detail.delivered, 1, '10 条到点合并为一次 deliver')
    assert.equal(detail.failed, 0)
    assert.equal(detail.digests, 1)
    assert.equal(detail.deferred.length, 16, '15 条退避未到点 + 1 条 deadline 钳制')
    assert.ok(detail.deferred.every((entry) => entry.sink === 'test-sink' && entry.cause === 'not-before'))
    // 摘要卡：5 键白名单 + 排序（high 在前，同档 eventId 升序）。
    assert.equal(sinkCards.length, 1)
    const card = sinkCards[0]
    assert.deepEqual(Object.keys(card).sort(), ['count', 'entries', 'generatedAt', 'kind', 'runId'])
    assert.equal(card.kind, 'digest')
    assert.equal(card.runId, h.runId)
    assert.equal(card.count, 10)
    assert.deepEqual(
      card.entries.map((entry) => entry.eventId),
      ['ev-burst-03', 'ev-burst-07', 'ev-burst-01', 'ev-burst-02', 'ev-burst-04', 'ev-burst-05', 'ev-burst-06', 'ev-burst-08', 'ev-burst-09', 'ev-burst-10'],
    )
    // 账本：10 条成员行（via=digest id）+ 1 条摘要卡行（count、无 via）。
    const bucket = Math.floor(T / 60_000)
    const digestId = `digest:${h.runId}:${bucket}:10`
    const rows = readLedgerLines(centerDir)
    const memberRows = rows.filter((r) => r.event === 'delivered' && r.payload.sink === 'test-sink' && r.payload.via === digestId)
    assert.equal(memberRows.length, 10)
    assert.deepEqual(
      memberRows.map((r) => r.payload.eventId).sort(),
      ['ev-burst-01', 'ev-burst-02', 'ev-burst-03', 'ev-burst-04', 'ev-burst-05', 'ev-burst-06', 'ev-burst-07', 'ev-burst-08', 'ev-burst-09', 'ev-burst-10'],
    )
    const digestRow = rows.find((r) => r.event === 'delivered' && r.payload.eventId === digestId)
    assert.ok(digestRow != null, 'digest 合成行必须落账')
    assert.equal(digestRow.payload.count, 10)
    assert.equal(digestRow.payload.via, undefined)
    // 第二轮（同刻）：已投 10 条不再投，16 条仍 not-before → sink 零新调用。
    const second = await center.redeliver({ now: T, detail: true })
    assert.equal(second.items, 16)
    assert.equal(second.delivered, 0)
    assert.equal(second.digests, 0)
    assert.equal(sinkCards.length, 1)
    store.close()
  } finally {
    rmDir(h.dir)
  }
})

// ───────────── 组 3 · 失败重试时序（编排面：attempt 退避落账） ─────────────

test('[组3·编排] sink 恒败：4 轮失败 nextRetryAt 60s/300s/900s/null 依次落账；到点轮可再投', { timeout: 180_000 }, async () => {
  const h = await suspendedRun('R-TU25-RETRY')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    const T = BUCKET_BASE
    let NOW = T
    const { store } = await openStore({ dir: centerDir, runsDir: path.join(h.dir, 'runs'), now: () => NOW })
    const center = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    center.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    let sinkCalls = 0
    center.registerSink({
      name: 'test-sink',
      deliver: async () => {
        sinkCalls += 1
        return { ok: false }
      },
    })
    const rounds = [
      { at: T, attempt: 1, retryAt: T + 60_000 },
      { at: T + 60_000, attempt: 2, retryAt: T + 360_000 },
      { at: T + 360_000, attempt: 3, retryAt: T + 1_260_000 },
      { at: T + 1_260_000, attempt: 4, retryAt: null },
    ]
    for (const round of rounds) {
      NOW = round.at
      const detail = await center.redeliver({ now: round.at, detail: true })
      assert.equal(detail.items, 1)
      assert.equal(detail.delivered, 0)
      assert.equal(detail.failed, 1)
      assert.deepEqual(detail.failures, [
        { eventId: `ev-${h.runId}`, sink: 'test-sink', reason: 'delivery-failed', attempt: round.attempt, nextRetryAt: round.retryAt },
      ])
    }
    assert.equal(sinkCalls, 4)
    // 账本 failed 行：attempt 递增、nextRetryAt 时刻表一致。
    const failedRows = readLedgerLines(centerDir).filter((r) => r.event === 'failed' && r.payload.sink === 'test-sink')
    assert.equal(failedRows.length, 4)
    assert.deepEqual(
      failedRows.map((r) => r.payload.attempt),
      [1, 2, 3, 4],
    )
    assert.deepEqual(
      failedRows.map((r) => r.payload.nextRetryAt),
      [T + 60_000, T + 360_000, T + 1_260_000, null],
    )
    store.close()
  } finally {
    rmDir(h.dir)
  }
})

// 设计裁定 §3 组 3 主判据（前 3 败后成）：failed 行 ts = T / T+60s / T+360s，delivered 行 ts = T+1260s。
test('[组3b·编排] sink 前 3 次失败后成功：failed 行 ts=T/T+60s/T+360s、delivered 行 ts=T+1260s、attempt=1/2/3', { timeout: 180_000 }, async () => {
  const h = await suspendedRun('R-TU25-RETRY-OK')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    const T = BUCKET_BASE
    let NOW = T
    const { store } = await openStore({ dir: centerDir, runsDir: path.join(h.dir, 'runs'), now: () => NOW })
    const center = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    center.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    let sinkCalls = 0
    center.registerSink({
      name: 'test-sink',
      deliver: async () => {
        sinkCalls += 1
        return { ok: sinkCalls >= 4 }
      },
    })
    // 1–3 轮失败（60s/300s/900s 退避梯），第 4 轮（T+1260s）成功。
    for (const at of [T, T + 60_000, T + 360_000]) {
      NOW = at
      const failedRound = await center.redeliver({ now: at, detail: true })
      assert.equal(failedRound.failed, 1)
      assert.equal(failedRound.delivered, 0)
    }
    NOW = T + 1_260_000
    const final = await center.redeliver({ now: T + 1_260_000, detail: true })
    assert.equal(final.items, 1)
    assert.equal(final.delivered, 1)
    assert.equal(final.failed, 0)
    assert.equal(sinkCalls, 4)
    // 账本：3 条 failed 行 at=T/T+60s/T+360s、attempt=1/2/3；delivered 行 at=T+1260s。
    const rows = readLedgerLines(centerDir)
    const failedRows = rows.filter((r) => r.event === 'failed' && r.payload.sink === 'test-sink')
    assert.equal(failedRows.length, 3)
    assert.deepEqual(
      failedRows.map((r) => r.payload.at),
      [T, T + 60_000, T + 360_000],
    )
    assert.deepEqual(
      failedRows.map((r) => r.payload.attempt),
      [1, 2, 3],
    )
    assert.deepEqual(
      failedRows.map((r) => r.payload.nextRetryAt),
      [T + 60_000, T + 360_000, T + 1_260_000],
    )
    const deliveredRow = rows.find((r) => r.event === 'delivered' && r.payload.sink === 'test-sink')
    assert.ok(deliveredRow != null, '成功轮必须落 delivered 行')
    assert.equal(deliveredRow.payload.at, T + 1_260_000)
    // 成功后再拉：{0,0,0}（已投 (eventId,sink) 跳过）。
    const settled = await center.redeliver({ now: T + 1_300_000 })
    assert.deepEqual(settled, { items: 0, delivered: 0, failed: 0 })
    store.close()
  } finally {
    rmDir(h.dir)
  }
})

// ───────────── 组 3c · R1-P0-1：自报 reason 的失败行进退避索引 ─────────────

test('[组3c·编排] R1-P0-1：sink 恒自报 {ok:false,reason:"boom"}——4 轮 ladder 落账（60s/300s/900s/null）、耗尽后零调用 + exhausted', { timeout: 180_000 }, async () => {
  const h = await suspendedRun('R-TU25-SELF')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    const T = BUCKET_BASE
    let NOW = T
    const { store } = await openStore({ dir: centerDir, runsDir: path.join(h.dir, 'runs'), now: () => NOW })
    const center = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    center.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    let sinkCalls = 0
    center.registerSink({
      name: 'test-sink',
      deliver: async () => {
        sinkCalls += 1
        // 自报失败原因（≠ 'delivery-failed'）：修复前该行不进失败索引 → 无限重投、attempt 恒 1。
        return { ok: false, reason: 'boom' }
      },
    })
    // 4 轮：T / T+60s / T+360s / T+1260s——每轮失败，退避梯 +60s / +300s / +900s / 耗尽（null）。
    const ats = [T, T + 60_000, T + 360_000, T + 1_260_000]
    for (const [index, at] of ats.entries()) {
      NOW = at
      const round = await center.redeliver({ now: at, detail: true })
      assert.equal(round.failed, 1, `第 ${index + 1} 轮必须失败`)
      assert.equal(round.delivered, 0)
    }
    assert.equal(sinkCalls, 4)
    const rows = readLedgerLines(centerDir)
    const failedRows = rows.filter((r) => r.event === 'failed' && r.payload.sink === 'test-sink')
    assert.equal(failedRows.length, 4)
    // reason 保持 sink 自报值（U-13-d 兼容——索引按「带 sink 的 failed 行」识别，不看 reason）。
    assert.ok(failedRows.every((r) => r.payload.reason === 'boom'), 'failed.reason 保持自报值')
    assert.deepEqual(
      failedRows.map((r) => r.payload.attempt),
      [1, 2, 3, 4],
      'attempt 序由失败索引驱动（自报 reason 也计入）',
    )
    assert.deepEqual(
      failedRows.map((r) => r.payload.nextRetryAt),
      [T + 60_000, T + 360_000, T + 1_260_000, null],
      '退避梯 +60s/+300s/+900s/耗尽',
    )
    // 耗尽后任意时刻：零投递、零 sink 调用、无新 failed 行；exhausted 含 {eventId, sink, attempts:4}。
    NOW = T + 2_160_000
    const after = await center.redeliver({ now: T + 2_160_000, detail: true })
    assert.equal(after.items, 0)
    assert.equal(after.delivered, 0)
    assert.equal(after.failed, 0)
    assert.equal(sinkCalls, 4, '耗尽后不再调 sink')
    assert.deepEqual(after.exhausted, [{ eventId: `ev-${h.runId}`, sink: 'test-sink', attempts: 4 }])
    const failedRowsAfter = readLedgerLines(centerDir).filter((r) => r.event === 'failed' && r.payload.sink === 'test-sink')
    assert.equal(failedRowsAfter.length, 4, '耗尽后无新 failed 行')
    // delivered 恒 0：该 (eventId, sink) 从未成功投递。
    assert.equal(rows.find((r) => r.event === 'delivered' && r.payload.sink === 'test-sink'), undefined)
    store.close()
  } finally {
    rmDir(h.dir)
  }
})

// ───────────── 组 4 · 耗尽（编排面：4 次用尽后不再投） ─────────────

test('[组4·编排] 首发+3 重试用尽后：exhausted 列出、第 5 轮零投递零调用、无新 failed 行', { timeout: 180_000 }, async () => {
  const h = await suspendedRun('R-TU25-EXH')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    const T = BUCKET_BASE
    let NOW = T
    const { store } = await openStore({ dir: centerDir, runsDir: path.join(h.dir, 'runs'), now: () => NOW })
    const center = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    center.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    let sinkCalls = 0
    center.registerSink({
      name: 'test-sink',
      deliver: async () => {
        sinkCalls += 1
        return { ok: false }
      },
    })
    for (const at of [T, T + 60_000, T + 360_000, T + 1_260_000]) {
      NOW = at
      await center.redeliver({ now: at })
    }
    assert.equal(sinkCalls, 4)
    // 第 5 轮（仍在 ttl 内、末次失败之后）：耗尽 → items 归零、不再排批次。
    const fifth = await center.redeliver({ now: T + 1_300_000, detail: true })
    assert.equal(fifth.items, 0)
    assert.equal(fifth.delivered, 0)
    assert.equal(fifth.failed, 0)
    assert.deepEqual(fifth.exhausted, [{ eventId: `ev-${h.runId}`, sink: 'test-sink', attempts: 4 }])
    assert.equal(sinkCalls, 4)
    const failedRows = readLedgerLines(centerDir).filter((r) => r.event === 'failed' && r.payload.sink === 'test-sink')
    assert.equal(failedRows.length, 4, '耗尽后无新 failed 行')
    store.close()
  } finally {
    rmDir(h.dir)
  }
})

// ───────────── 组 5 · 合并摘要（编排面：12 条到点一张卡） ─────────────

test('[组5·编排] 同 run 12 条到点：一张 digest 卡一次投递；成员行 via=digest id；卡 5 键白名单', { timeout: 180_000 }, async () => {
  const h = await suspendedRun('R-TU25-DIG')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    const T = BUCKET_BASE
    let NOW = T
    const { store } = await openStore({ dir: centerDir, runsDir: path.join(h.dir, 'runs'), now: () => NOW })
    const center = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    // 12 条同桶（publishedAt 错开 1s；洪泛退避使后 2 条 notBefore 后移，红轮拉到 300s 后全部到点）。
    for (let i = 1; i <= 12; i += 1) {
      center.publish(
        storePublishInputOf(h.runId, h.opened, view.publish, {
          eventId: `ev-dig-${String(i).padStart(2, '0')}`,
          dedupKey: `dk-dig-${i}`,
          urgency: i === 3 || i === 7 ? 'high' : 'normal',
        }),
      )
    }
    assert.equal(center.items().length, 12)
    const sinkCards = []
    center.registerSink({
      name: 'test-sink',
      deliver: async (card) => {
        sinkCards.push(card)
        return { ok: true }
      },
    })
    const detail = await center.redeliver({ now: T + 300_000, detail: true })
    assert.deepEqual(
      { items: detail.items, delivered: detail.delivered, failed: detail.failed, digests: detail.digests },
      { items: 12, delivered: 1, failed: 0, digests: 1 },
    )
    assert.equal(detail.deferred.length, 0)
    assert.equal(sinkCards.length, 1)
    const card = sinkCards[0]
    assert.deepEqual(Object.keys(card).sort(), ['count', 'entries', 'generatedAt', 'kind', 'runId'])
    assert.equal(card.kind, 'digest')
    assert.equal(card.count, 12)
    assert.equal(card.entries.length, 12)
    assert.deepEqual(
      card.entries.map((entry) => entry.eventId),
      ['ev-dig-03', 'ev-dig-07', 'ev-dig-01', 'ev-dig-02', 'ev-dig-04', 'ev-dig-05', 'ev-dig-06', 'ev-dig-08', 'ev-dig-09', 'ev-dig-10', 'ev-dig-11', 'ev-dig-12'],
    )
    for (const entry of card.entries) {
      assert.deepEqual(Object.keys(entry).sort(), ['deadline', 'eventId', 'gateId', 'kind', 'source', 'title', 'urgency'])
      assert.equal(entry.gateId, h.gateId)
    }
    // 账本：12 成员行 via=digest id + 1 摘要行 count=12。
    const bucket = Math.floor(T / 60_000)
    const digestId = `digest:${h.runId}:${bucket}:12`
    const rows = readLedgerLines(centerDir)
    const memberRows = rows.filter((r) => r.event === 'delivered' && r.payload.sink === 'test-sink' && r.payload.via === digestId)
    assert.equal(memberRows.length, 12)
    const digestRow = rows.find((r) => r.event === 'delivered' && r.payload.eventId === digestId)
    assert.equal(digestRow.payload.count, 12)
    store.close()
  } finally {
    rmDir(h.dir)
  }
})

// ───────────── 组 6 · 定时器端口（编排面） ─────────────

function fakeTimers() {
  const setCalls = []
  const clearCalls = []
  return {
    timers: {
      set(fn, ms) {
        setCalls.push({ fn, ms })
        return setCalls.length
      },
      clear(handle) {
        clearCalls.push(handle)
      },
    },
    setCalls,
    clearCalls,
  }
}

test('[组6a·编排] 退避链驱动定时器：60s/300s/900s 三次 set；耗尽后不再挂；fire 即补投', { timeout: 180_000 }, async () => {
  const h = await suspendedRun('R-TU25-TMR')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    const T = BUCKET_BASE
    let NOW = T
    const { store } = await openStore({ dir: centerDir, runsDir: path.join(h.dir, 'runs'), now: () => NOW })
    const t = fakeTimers()
    const center = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store,
      timers: t.timers,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    center.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    let sinkCalls = 0
    center.registerSink({
      name: 'test-sink',
      deliver: async () => {
        sinkCalls += 1
        return { ok: false }
      },
    })
    const first = await center.redeliver({ now: T, detail: true })
    assert.deepEqual({ items: first.items, delivered: first.delivered, failed: first.failed }, { items: 1, delivered: 0, failed: 1 })
    assert.deepEqual(t.setCalls.map((c) => c.ms), [60_000], '第 1 次失败挂 60s 定时器')
    // fire #1（NOW=T+60s）：补投第 2 次失败 → 挂 300s。
    NOW = T + 60_000
    t.setCalls[0].fn()
    await waitFor(() => sinkCalls === 2, { label: 'fire#1 补投' })
    assert.deepEqual(t.setCalls.map((c) => c.ms), [60_000, 300_000])
    // fire #2（NOW=T+360s）：第 3 次失败 → 挂 900s。
    NOW = T + 360_000
    t.setCalls[1].fn()
    await waitFor(() => sinkCalls === 3, { label: 'fire#2 补投' })
    assert.deepEqual(t.setCalls.map((c) => c.ms), [60_000, 300_000, 900_000])
    // fire #3（NOW=T+1260s）：第 4 次失败 nextRetryAt=null → 无未来时点 → 不再挂。
    NOW = T + 1_260_000
    t.setCalls[2].fn()
    await waitFor(() => sinkCalls === 4, { label: 'fire#3 补投' })
    await waitFor(
      () => readLedgerLines(centerDir).filter((r) => r.event === 'failed' && r.payload.sink === 'test-sink').length === 4,
      { label: '第 4 次 failed 行落账' },
    )
    assert.equal(t.setCalls.length, 3, '耗尽后不再挂新定时器')
    assert.deepEqual(t.clearCalls, [])
    store.close()
  } finally {
    rmDir(h.dir)
  }
})

test('[组6b·编排] dispose 清定时器句柄幂等；纯拉模式（无 timers）redeliver/dispose 正常', { timeout: 180_000 }, async () => {
  const h = await suspendedRun('R-TU25-DSP')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    const T = BUCKET_BASE
    let NOW = T
    const { store } = await openStore({ dir: centerDir, runsDir: path.join(h.dir, 'runs'), now: () => NOW })
    const t = fakeTimers()
    const center = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store,
      timers: t.timers,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    center.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    center.registerSink({ name: 'test-sink', deliver: async () => ({ ok: false }) })
    await center.redeliver({ now: T })
    assert.equal(t.setCalls.length, 1, '失败后挂着一个句柄')
    assert.deepEqual(center.dispose(), { disposed: true })
    assert.deepEqual(t.clearCalls, [1], 'dispose 清掉在途句柄')
    center.dispose()
    assert.deepEqual(t.clearCalls, [1], 'dispose 幂等——不重复 clear')
    // 纯拉模式：无 timers 端口的中心共用同一 store/记录；redeliver 与 dispose 不依赖端口。
    NOW = T + 60_000
    const plain = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store,
    })
    plain.registerSink({ name: 'plain-sink', deliver: async () => ({ ok: true }) })
    const pulled = await plain.redeliver({ now: T + 60_000 })
    assert.deepEqual(pulled, { items: 1, delivered: 1, failed: 0 })
    assert.deepEqual(plain.dispose(), { disposed: true })
    store.close()
  } finally {
    rmDir(h.dir)
  }
})

// ───────────── 组 6c · R1-P2-5：洪泛退避记录发布即排程 ─────────────

test('[组6c·编排] R1-P2-5：发布即排程——第 11 条（rate=10→level=1）set 恰一次 delay=60s；fire 后该条恰投一次', { timeout: 180_000 }, async () => {
  const h = await suspendedRun('R-TU25-PUBTMR')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    const T = BUCKET_BASE
    let NOW = T
    const { store } = await openStore({ dir: centerDir, runsDir: path.join(h.dir, 'runs'), now: () => NOW })
    const t = fakeTimers()
    const center = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store,
      timers: t.timers,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    // 11 条连发（同一冻结时刻、同 run）：前 10 条 rate<10 → 档位 0（notBefore=publishedAt，不排）；
    // 第 11 条 rate=10 → level=1 → notBefore=T+60s —— publish 落账即排程（无需任何 redeliver）。
    for (let i = 1; i <= 11; i += 1) {
      center.publish(
        storePublishInputOf(h.runId, h.opened, view.publish, {
          eventId: `ev-pt-${String(i).padStart(2, '0')}`,
          dedupKey: `dk-pt-${i}`,
        }),
      )
    }
    assert.equal(t.setCalls.length, 1, '只有被退避的第 11 条触发 set——未退避的前 10 条不 set')
    assert.equal(t.setCalls[0].ms, 60_000, 'delay = notBefore − now（T+60s − T）')
    assert.deepEqual(t.clearCalls, [])
    const sinkCards = []
    center.registerSink({
      name: 'test-sink',
      deliver: async (card) => {
        sinkCards.push(card)
        return { ok: true }
      },
    })
    // 推进时钟到 notBefore 并 fire：11 条全部到点（10 即刻 + 1 被退避的），同桶 ≥ 阈值 → 一张 digest 卡。
    NOW = T + 60_000
    t.setCalls[0].fn()
    await waitFor(
      () => readLedgerLines(centerDir).filter((r) => r.event === 'delivered' && r.payload.sink === 'test-sink').length >= 11,
      { label: 'fire 后 11 条成员行落账' },
    )
    assert.equal(sinkCards.length, 1, '一张摘要卡')
    assert.equal(sinkCards[0].count, 11)
    // 成员行以 via=digestId 过滤（digest 合成行本身 sink 也是 test-sink，须排除）。
    const bucket = Math.floor(T / 60_000)
    const digestId = `digest:${h.runId}:${bucket}:11`
    const memberRows = readLedgerLines(centerDir).filter(
      (r) => r.event === 'delivered' && r.payload.sink === 'test-sink' && r.payload.via === digestId,
    )
    assert.equal(memberRows.length, 11, '11 条成员行（10 即刻 + 1 被退避的）')
    const ev11Rows = memberRows.filter((r) => r.payload.eventId === 'ev-pt-11')
    assert.equal(ev11Rows.length, 1, '被退避的那条恰投一次')
    assert.ok(sinkCards[0].entries.some((entry) => entry.eventId === 'ev-pt-11'), '卡片 entries 含被退避条目')
    // fire 后定时器状态清空、再拉同刻零效应（已投跳过）。
    assert.equal(t.setCalls.length, 1, '投递完成后不再挂新定时器')
    const second = await center.redeliver({ now: T + 60_000 })
    assert.deepEqual(second, { items: 0, delivered: 0, failed: 0 })
    store.close()
  } finally {
    rmDir(h.dir)
  }
})

// ───────────── 组 6d · R2-1：在途 redeliver 不清 publish 排的退避定时器 ─────────────

test('[组6d·编排] R2-1：在途 redeliver 收尾不清 publish 退避排程（同点原句柄不动）；fire 后退避记录恰投一次', { timeout: 180_000 }, async () => {
  const h = await suspendedRun('R-TU25-R21')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    const T = BUCKET_BASE
    let NOW = T
    const { store } = await openStore({ dir: centerDir, runsDir: path.join(h.dir, 'runs'), now: () => NOW })
    const t = fakeTimers()
    const center = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store,
      timers: t.timers,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    // 首发 A（rate=0 不退避）；可控 sink 挂住在途 redeliver（候选集快照只含 A）。
    center.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    let sinkCalls = 0
    let releaseDeliver = null
    const gate = new Promise((resolve) => {
      releaseDeliver = resolve
    })
    center.registerSink({
      name: 'test-sink',
      deliver: async () => {
        sinkCalls += 1
        await gate
        return { ok: true }
      },
    })
    const inFlight = center.redeliver({ now: T })
    await waitFor(() => sinkCalls === 1, { label: '在途 redeliver 已进入 sink' })
    // 在途期间连发 10 条（#2..#11）：第 11 条 rate=10 → 退避 notBefore=T+60s → publish 即排（R1-P2-5）。
    for (let i = 2; i <= 11; i += 1) {
      await center.publish(
        storePublishInputOf(h.runId, h.opened, view.publish, {
          eventId: `ev-r21-${String(i).padStart(2, '0')}`,
          dedupKey: `dk-r21-${i}`,
        }),
      )
    }
    assert.equal(t.setCalls.length, 1, 'publish 退避排程恰一次')
    assert.equal(t.setCalls[0].ms, 60_000, 'delay = notBefore − T')
    // 放行在途 redeliver：其 plan 只含 A（已投）→ 无自身未来时点。R2-1 修复后
    // scheduleDeliveryTimer 把已排程时点纳入候选 → 不 clear、同点不重排。
    releaseDeliver()
    const first = await inFlight
    assert.deepEqual(first, { items: 1, delivered: 1, failed: 0 })
    assert.deepEqual(t.clearCalls, [], '在途收尾不清掉 publish 的退避句柄（R2-1）')
    assert.equal(t.setCalls.length, 1, '同点原句柄不动——仍恰一次 set')
    // 推进时钟到 notBefore 并 fire：到点的 10 条（9 即刻 + 1 被退避的）以摘要卡投出；A 已投跳过。
    NOW = T + 60_000
    t.setCalls[0].fn()
    await waitFor(
      () =>
        readLedgerLines(centerDir).some(
          (r) => r.event === 'delivered' && r.payload.sink === 'test-sink' && r.payload.eventId === 'ev-r21-11',
        ),
      { label: 'fire 后 ev-r21-11 落账' },
    )
    const ev11Rows = readLedgerLines(centerDir).filter(
      (r) => r.event === 'delivered' && r.payload.sink === 'test-sink' && r.payload.eventId === 'ev-r21-11',
    )
    assert.equal(ev11Rows.length, 1, '被退避的 ev-r21-11 恰投一次')
    assert.equal(sinkCalls, 2, 'A 一张卡 + 退避 10 条一张摘要卡')
    assert.equal(t.setCalls.length, 1, 'fire 收尾不再挂新定时器')
    store.close()
  } finally {
    rmDir(h.dir)
  }
})

// ───────────── 组 6e · R2-2：在途期间到点的触发被丢弃 → 结尾恰补跑一次 ─────────────

test('[组6e·编排] R2-2：在途期间 fire 被丢弃后恰多出一次 set（delay 0）；补跑后到点记录恰投一次', { timeout: 180_000 }, async () => {
  const h = await suspendedRun('R-TU25-R22')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    const T = BUCKET_BASE
    let NOW = T
    const { store } = await openStore({ dir: centerDir, runsDir: path.join(h.dir, 'runs'), now: () => NOW })
    const t = fakeTimers()
    const center = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store,
      timers: t.timers,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    // 同组 6d 的挂住场景：在途 redeliver 期间 publish 排出退避定时器。
    center.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    let sinkCalls = 0
    let releaseDeliver = null
    const gate = new Promise((resolve) => {
      releaseDeliver = resolve
    })
    center.registerSink({
      name: 'test-sink',
      deliver: async () => {
        sinkCalls += 1
        await gate
        return { ok: true }
      },
    })
    const inFlight = center.redeliver({ now: T })
    await waitFor(() => sinkCalls === 1, { label: '在途 redeliver 已进入 sink' })
    for (let i = 2; i <= 11; i += 1) {
      await center.publish(
        storePublishInputOf(h.runId, h.opened, view.publish, {
          eventId: `ev-r22-${String(i).padStart(2, '0')}`,
          dedupKey: `dk-r22-${i}`,
        }),
      )
    }
    assert.equal(t.setCalls.length, 1, 'publish 退避排程恰一次')
    // 推进时钟到 notBefore 并在在途期间 fire：触发被丢弃（deliveryRunning）→ 置位补跑（R2-2）。
    NOW = T + 60_000
    t.setCalls[0].fn()
    // 放行在途：其 plan 只含 A 且 fire 已清空排程态 → scheduleDeliveryTimer 无可考虑时点；
    // finally 按补跑标志恰多排一次 delay 0 的定时器。
    releaseDeliver()
    const first = await inFlight
    assert.deepEqual(first, { items: 1, delivered: 1, failed: 0 })
    assert.equal(t.setCalls.length, 2, '恰多出一次 set（R2-2 补跑）')
    assert.equal(t.setCalls[1].ms, 0, '补跑 set 的 delay 为 0')
    assert.deepEqual(t.clearCalls, [], '全程不清句柄（fire 自身置空 + 同点不动）')
    // 触发补跑：到点的 10 条投出，被退避的 ev-r22-11 恰投一次。
    t.setCalls[1].fn()
    await waitFor(
      () =>
        readLedgerLines(centerDir).some(
          (r) => r.event === 'delivered' && r.payload.sink === 'test-sink' && r.payload.eventId === 'ev-r22-11',
        ),
      { label: '补跑后 ev-r22-11 落账' },
    )
    const ev11Rows = readLedgerLines(centerDir).filter(
      (r) => r.event === 'delivered' && r.payload.sink === 'test-sink' && r.payload.eventId === 'ev-r22-11',
    )
    assert.equal(ev11Rows.length, 1, '被退避的 ev-r22-11 恰投一次')
    assert.equal(sinkCalls, 2, 'A 一张卡 + 退避 10 条一张摘要卡')
    assert.equal(t.setCalls.length, 2, '补跑收尾不再挂新定时器')
    store.close()
  } finally {
    rmDir(h.dir)
  }
})

// ───────────── 组 6f · R3-1：dispose 后外部 redeliver 不再挂新定时器 ─────────────

test('[组6f·编排] R3-1：dispose 后 redeliver 仍执行投递（三键返回体 failed=1、失败行落账）但零新 timers.set', { timeout: 180_000 }, async () => {
  const h = await suspendedRun('R-TU25-R31')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    const T = BUCKET_BASE
    let NOW = T
    const { store } = await openStore({ dir: centerDir, runsDir: path.join(h.dir, 'runs'), now: () => NOW })
    const t = fakeTimers()
    const center = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store,
      timers: t.timers,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    // 首发 A（rate=0 无退避）→ publish 不排定时器。
    center.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    let sinkCalls = 0
    center.registerSink({
      name: 'test-sink',
      deliver: async () => {
        sinkCalls += 1
        return { ok: false }
      },
    })
    assert.equal(t.setCalls.length, 0, 'publish 未排定时器（无退避点）')
    center.dispose()
    // dispose 后外部 redeliver：投递本体照常（dispose 只停定时器面，不拦外部拉取——纯拉语义）；
    // R3-1 修的是 scheduleDeliveryTimer 入口——收尾不因失败行 nextRetryAt 自续挂新定时器
    // （未修时会以 T+60s 挂一次 set，自续到重试耗尽——M14 变异即红此处）。
    const out = await center.redeliver({ now: T })
    assert.deepEqual(out, { items: 1, delivered: 0, failed: 1 }, '返回体恰三键，failed=1')
    assert.equal(sinkCalls, 1, 'dispose 不影响外部 redeliver 的投递本体')
    const failedRows = readLedgerLines(centerDir).filter(
      (r) => r.event === 'failed' && r.payload.sink === 'test-sink' && r.payload.eventId === `ev-${h.runId}`,
    )
    assert.equal(failedRows.length, 1, '失败行落账恰一条（证明 redeliver 真执行、投递已尝试）')
    assert.equal(failedRows[0].payload.attempt, 1, '第 1 次尝试')
    assert.equal(failedRows[0].payload.nextRetryAt, T + 60_000, '退避点 = T+60s（retryDelaysMs[0]）')
    assert.equal(t.setCalls.length, 0, 'dispose 之后没有任何新的 timers.set（R3-1：不自续）')
    assert.deepEqual(t.clearCalls, [], '无句柄可清')
    store.close()
  } finally {
    rmDir(h.dir)
  }
})

// ───────────── 组 6g · R3-2：补跑句柄单独登记（rerunHandle），dispose 可清、清后不投递 ─────────────

test('[组6g·编排] R3-2：dispose 清掉补跑句柄（clear 记录含该句柄）；手动触发已清回调零投递、零新 delivered 行', { timeout: 180_000 }, async () => {
  const h = await suspendedRun('R-TU25-R32')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    const T = BUCKET_BASE
    let NOW = T
    const { store } = await openStore({ dir: centerDir, runsDir: path.join(h.dir, 'runs'), now: () => NOW })
    const t = fakeTimers()
    const center = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store,
      timers: t.timers,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    // 同组 6e 的挂住场景：在途 redeliver 期间 publish 排出退避定时器，到点 fire 被丢弃 →
    // 放行在途 → finally 恰补跑一次（setCalls 恰 2 次且第二次 ms === 0）。
    center.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    let sinkCalls = 0
    let releaseDeliver = null
    const gate = new Promise((resolve) => {
      releaseDeliver = resolve
    })
    center.registerSink({
      name: 'test-sink',
      deliver: async () => {
        sinkCalls += 1
        await gate
        return { ok: true }
      },
    })
    const inFlight = center.redeliver({ now: T })
    await waitFor(() => sinkCalls === 1, { label: '在途 redeliver 已进入 sink' })
    for (let i = 2; i <= 11; i += 1) {
      await center.publish(
        storePublishInputOf(h.runId, h.opened, view.publish, {
          eventId: `ev-r32-${String(i).padStart(2, '0')}`,
          dedupKey: `dk-r32-${i}`,
        }),
      )
    }
    assert.equal(t.setCalls.length, 1, 'publish 退避排程恰一次')
    // 推进时钟到 notBefore 并在在途期间 fire：触发被丢弃（deliveryRunning）→ 置位补跑（R2-2）。
    NOW = T + 60_000
    t.setCalls[0].fn()
    releaseDeliver()
    const first = await inFlight
    assert.deepEqual(first, { items: 1, delivered: 1, failed: 0 })
    assert.equal(t.setCalls.length, 2, '恰多出一次补跑 set（R2-2）')
    assert.equal(t.setCalls[1].ms, 0, '补跑 set 的 delay 为 0')
    assert.deepEqual(t.clearCalls, [], '补跑排程阶段无 clear')
    // R3-2：dispose 清掉补跑句柄（fakeTimers 句柄标识 = set 序号；补跑是第 2 个 set → 句柄 2；
    // 未修时 dispose 清不到 rerunHandle、clearCalls 恒空——M15 变异即红此处）。
    center.dispose()
    assert.deepEqual(t.clearCalls, [2], 'dispose 清掉 rerunHandle（补跑句柄）')
    const deliveredBefore = readLedgerLines(centerDir).filter(
      (r) => r.event === 'delivered' && r.payload.sink === 'test-sink',
    )
    assert.equal(deliveredBefore.length, 1, 'dispose 前仅 A 一条 delivered 行')
    // 手动调用已被清掉的补跑回调（fake timers 保留函数引用）：回调开头先清句柄再判 disposed →
    // 直接 return，不进 fireDeliveryTimer → 零投递、零新 delivered 行。
    t.setCalls[1].fn()
    assert.equal(sinkCalls, 1, 'dispose 后补跑回调不再触发投递')
    const deliveredAfter = readLedgerLines(centerDir).filter(
      (r) => r.event === 'delivered' && r.payload.sink === 'test-sink',
    )
    assert.equal(deliveredAfter.length, 1, '账本无新的 delivered 行（dispose 后补跑不投递）')
    assert.equal(t.setCalls.length, 2, '手动触发已清回调不再产生新 set')
    store.close()
  } finally {
    rmDir(h.dir)
  }
})

// ───────────── 组 7 · 不投集合（编排面） ─────────────

test('[组7a·编排] 已结算（settle 成功后）不投：items=0、sink 零调用；通道适配器收到带 delivery 的记录', { timeout: 180_000 }, async () => {
  const h = await suspendedRun('R-TU25-SET')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    const T = BUCKET_BASE
    let NOW = T
    const { store } = await openStore({ dir: centerDir, runsDir: path.join(h.dir, 'runs'), now: () => NOW })
    // 自定通道：额外断言 settle 时中心记录已带 T-U25 delivery 门线；回执带多余键验证 SEC-04 投影。
    const seen = []
    const center = createGateCenter({
      engineResolver: () => h.adapter,
      channels: {
        'host-approval': ({ runId, gateId, record }) => {
          seen.push({ runId, gateId, delivery: record.delivery })
          return {
            source: 'human',
            channel: 'host-approval',
            actor: 'user-1',
            receipt: { hostApprovalRef: 'APR-TU25-SET', nonce: 'n-1', extra: { secret: 'should-not-persist' } },
          }
        },
      },
      clock: () => NOW,
      store,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    center.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    const outcome = await center.settle({
      ...settleArgsOf(h.runId, h.gateId),
      options: settleOptionsOf(h.flow, h.dir),
    })
    assert.equal(outcome.ok, true, JSON.stringify(outcome).slice(0, 300))
    assert.equal(outcome.result, 'resumed')
    assert.equal(outcome.run.status, 'succeeded')
    assert.equal(seen.length, 1)
    assert.deepEqual(seen[0].delivery, { backoffLevel: 0, notBefore: T }, 'settle 时中心记录带投递门线')
    // SEC-04：answered 行 receipt 只留内核两键（多余键不落账）。
    const answeredRow = readLedgerLines(centerDir).find((r) => r.event === 'answered')
    assert.ok(answeredRow !== null, 'answered 行必须落账')
    assert.deepEqual(answeredRow.payload.receipt, { hostApprovalRef: 'APR-TU25-SET' })
    // 引擎面：门禁真正被决、run 收口。
    const entries = readEntries(h.dir, h.runId)
    assert.equal(payloadOf(entries, GATE_DECIDED).decision, 'approve')
    assert.equal(payloadOf(entries, GATE_APPLIED).result, 'resumed')
    assert.equal(payloadOf(entries, RUN_ENDED).status, 'succeeded')
    // 已结算 → 不投。
    let sinkCalls = 0
    center.registerSink({
      name: 'test-sink',
      deliver: async () => {
        sinkCalls += 1
        return { ok: true }
      },
    })
    const redelivered = await center.redeliver({ now: T + 10_000, detail: true })
    assert.deepEqual(
      { items: redelivered.items, delivered: redelivered.delivered, failed: redelivered.failed },
      { items: 0, delivered: 0, failed: 0 },
    )
    assert.equal(sinkCalls, 0)
    store.close()
  } finally {
    rmDir(h.dir)
  }
})

test('[组7b·编排] 过期不投：ttl 过期项不投（无账本行）；deadline 过期项 sweep 落 expired 行且不投', { timeout: 180_000 }, async () => {
  const h = await suspendedRun('R-TU25-EXP')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    const T = BUCKET_BASE
    let NOW = T
    const { store } = await openStore({ dir: centerDir, runsDir: path.join(h.dir, 'runs'), now: () => NOW })
    const center = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    // 两条：A=ttl 过期（publishedAt+ttl ≤ now，设计裁定 §1「已过期不投」——规划层跳过，无 expired 账本行）；
    // B=deadline 过期（R8 惰性 sweep：pending/redeliverable 内 sweepExpired 落 expired 行）。
    center.publish(storePublishInputOf(h.runId, h.opened, view.publish, { eventId: 'ev-ttl', ttl: 1_000, dedupKey: 'k-ttl' }))
    center.publish(
      storePublishInputOf(h.runId, h.opened, view.publish, { eventId: 'ev-dead', deadline: T + 1_000, dedupKey: 'k-dead' }),
    )
    let sinkCalls = 0
    center.registerSink({
      name: 'test-sink',
      deliver: async () => {
        sinkCalls += 1
        return { ok: true }
      },
    })
    const redelivered = await center.redeliver({ now: T + 2_000, detail: true })
    assert.deepEqual(
      { items: redelivered.items, delivered: redelivered.delivered, failed: redelivered.failed },
      { items: 0, delivered: 0, failed: 0 },
    )
    assert.equal(sinkCalls, 0, '两条过期项都不投')
    const expiredRows = readLedgerLines(centerDir).filter((r) => r.event === 'expired')
    // deadline 过期项：sweepExpired 落 expired 行（引用其 published 行）。
    assert.deepEqual(
      expiredRows.map((r) => r.payload.eventId),
      ['ev-dead'],
      '仅 deadline 过期项落 expired 行（ttl 过期是规划层跳过，无账本行）',
    )
    // ttl 过期项无 expired / failed 行（publish 时的 jsonl delivered 留痕属 T-U12a 契约，不算投递生命周期变化）。
    assert.equal(
      readLedgerLines(centerDir).filter((r) => r.payload?.eventId === 'ev-ttl' && (r.event === 'expired' || r.event === 'failed')).length,
      0,
    )
    store.close()
  } finally {
    rmDir(h.dir)
  }
})

// ───────────── 组 8 · payloadDigest 复算与 noticeCore 键集（编排面） ─────────────

test('[组8·编排] published 行 payloadDigest = digestOf(noticeCoreOf)；noticeCore 键集冻结（12 键）；delivery 随行落账', { timeout: 120_000 }, async () => {
  const h = await suspendedRun('R-TU25-DGT')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    const T = BUCKET_BASE
    let NOW = T
    const { store } = await openStore({ dir: centerDir, runsDir: path.join(h.dir, 'runs'), now: () => NOW })
    const center = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    center.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    const rows = readLedgerLines(centerDir)
    const publishedRow = rows.find((r) => r.event === 'published')
    assert.ok(publishedRow != null, '必须落 published 行')
    const payload = publishedRow.payload
    // B2 自洽：与内核公开导出同一套哈希实现复算一致（payloadDigest 输入键集不变——任务书 §3 硬约束）。
    assert.equal(payload.payloadDigest, flowCore.digestOf(noticeCoreOf(payload)))
    assert.deepEqual(
      Object.keys(noticeCoreOf(payload)).sort(),
      ['body', 'choices', 'deadline', 'dedupKey', 'eventId', 'kind', 'payload', 'replyTo', 'source', 'title', 'ttl', 'urgency'],
    )
    assert.deepEqual(Object.keys(noticeCoreOf(payload).source).sort(), ['engine', 'nodeId', 'path', 'runId'])
    // T-U25：投递门线随 published 行落账（内存与账本同源）。
    assert.deepEqual(payload.delivery, { backoffLevel: 0, notBefore: T })
    assert.deepEqual(center.items()[0].delivery, { backoffLevel: 0, notBefore: T })
    store.close()
  } finally {
    rmDir(h.dir)
  }
})

test('[组8·编排] SEC-01 判伪造：payload 嵌套 receipt/a.evidence/Receipt → E_GATE_STRAY + failed{nested-caller-evidence} + rejects；零入库', { timeout: 120_000 }, async () => {
  const h = await suspendedRun('R-TU25-S01')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    const T = BUCKET_BASE
    let NOW = T
    const { store } = await openStore({ dir: centerDir, runsDir: path.join(h.dir, 'runs'), now: () => NOW })
    const center = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    const evilPayloads = [
      (base) => ({ ...base, receipt: { hostApprovalRef: 'APR-evil' } }),
      (base) => ({ ...base, a: { evidence: 'x' } }),
      (base) => ({ ...base, Receipt: 'smuggled' }),
    ]
    for (const [index, withEvil] of evilPayloads.entries()) {
      const input = storePublishInputOf(h.runId, h.opened, view.publish, {
        eventId: `ev-evil-${index}`,
        dedupKey: `k-evil-${index}`,
      })
      const rejected = captureSync(() => center.publish({ ...input, payload: withEvil(input.payload) }))
      assert.equal(rejected.ok, false, `变体 ${index + 1} 必须被拒`)
      assert.equal(rejected.error.code, 'E_GATE_STRAY')
      assert.equal(rejected.error.details.detail, 'nested-caller-evidence')
    }
    // rejects 环形留痕（forged-notification）；failed 行 detail 嵌套口径；零 published 行。
    assert.equal(center.rejects().length, 3)
    assert.ok(center.rejects().every((entry) => entry.reason === 'forged-notification'))
    const rows = readLedgerLines(centerDir)
    const failedRows = rows.filter((r) => r.event === 'failed')
    assert.equal(failedRows.length, 3)
    assert.ok(failedRows.every((r) => r.payload.reason === 'forged-notification' && r.payload.detail === 'nested-caller-evidence'))
    assert.equal(rows.filter((r) => r.event === 'published').length, 0, '判伪造零入库')
    assert.equal(store.pending().length, 0)
    store.close()
  } finally {
    rmDir(h.dir)
  }
})

// ───────────── 组 8c · R1-P0-1：伪造行不进失败索引 ─────────────

test('[组8c·编排] R1-P0-1：伪造行（无 sink，reason:"forged-notification"）不进失败索引、不影响任何 eventId 的退避', { timeout: 120_000 }, async () => {
  const h = await suspendedRun('R-TU25-FORGEIDX')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    const T = BUCKET_BASE
    let NOW = T
    const { store } = await openStore({ dir: centerDir, runsDir: path.join(h.dir, 'runs'), now: () => NOW })
    const center = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      store,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    // 合法记录（eventId=ev-forge）先落账。
    center.publish(
      storePublishInputOf(h.runId, h.opened, view.publish, { eventId: 'ev-forge', dedupKey: 'dk-forge-0' }),
    )
    // 伪造发布：同 eventId、不同 dedupKey、payload 嵌套 evidence → E_GATE_STRAY + failed 行（无 sink）。
    // 若该行进了失败索引，会把 (ev-forge, test-sink) 的 attempt 基线抬高到 2 → 退避 +300s 而非 +60s。
    const evilInput = storePublishInputOf(h.runId, h.opened, view.publish, {
      eventId: 'ev-forge',
      dedupKey: 'dk-forge-evil',
    })
    const rejected = captureSync(() =>
      center.publish({ ...evilInput, payload: { ...evilInput.payload, a: { evidence: 'x' } } }),
    )
    assert.equal(rejected.ok, false)
    assert.equal(rejected.error.code, 'E_GATE_STRAY')
    assert.equal(rejected.error.details.detail, 'nested-caller-evidence')
    // 失败 sink：自报 'boom'。
    let sinkCalls = 0
    center.registerSink({
      name: 'test-sink',
      deliver: async () => {
        sinkCalls += 1
        return { ok: false, reason: 'boom' }
      },
    })
    const first = await center.redeliver({ now: T, detail: true })
    assert.equal(first.failed, 1)
    assert.equal(first.delivered, 0)
    assert.equal(sinkCalls, 1)
    // 同刻再拉：仅因自身失败退避到 T+60s——伪造行（同 eventId、无 sink）对退避零贡献。
    const sameInstant = await center.redeliver({ now: T, detail: true })
    assert.equal(sameInstant.items, 1, '记录仍有工作（deferred）')
    assert.equal(sameInstant.failed, 0, '未到 nextRetryAt 不重投')
    assert.deepEqual(
      sameInstant.deferred.filter((entry) => entry.sink === 'test-sink'),
      [{ eventId: 'ev-forge', sink: 'test-sink', cause: 'retry', at: T + 60_000 }],
      '退避梯由自身失败驱动：T+60s（若伪造行被计入会是 T+300s）',
    )
    assert.equal(sinkCalls, 1, '同刻不重投')
    // 账本复核：两条 failed 行——1 条伪造（sink:null——appendFailed 归一非串为 null）+ 1 条投递失败（带 sink）。
    const failedRows = readLedgerLines(centerDir).filter((r) => r.event === 'failed')
    assert.equal(failedRows.filter((r) => r.payload.sink === null).length, 1, '伪造行恰一条（sink 归一为 null）')
    assert.equal(failedRows.filter((r) => r.payload.sink === 'test-sink').length, 1, '投递失败行恰一条（带 sink）')
    store.close()
  } finally {
    rmDir(h.dir)
  }
})

// ───────────── 组 9 · SEC-05 settle 夹带检测（编排面） ─────────────

test('[组9·编排] settle 顶层夹带 evidence/RECEIPT：形状期 E_USAGE + rejects caller-evidence + 账本零写入 + 引擎零调用', { timeout: 120_000 }, async () => {
  const h = await suspendedRun('R-TU25-SEC')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    const T = BUCKET_BASE
    let NOW = T
    const { store } = await openStore({ dir: centerDir, runsDir: path.join(h.dir, 'runs'), now: () => NOW })
    const counted = countingEngine(h.adapter)
    const center = createGateCenter({
      engineResolver: () => counted.engine,
      channels: channelRegistry(),
      clock: () => NOW,
      store,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    center.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    const linesAfterPublish = readLedgerLines(centerDir).length
    assert.equal(linesAfterPublish, 2, 'published + jsonl delivered 两行')
    // 夹带小写 evidence。
    const first = await capture(center.settle({
      ...settleArgsOf(h.runId, h.gateId),
      evidence: { channel: 'host-approval', receipt: { hostApprovalRef: 'FORGED' } },
    }))
    assert.equal(first.ok, false)
    assert.equal(first.error.code, 'E_USAGE')
    assert.deepEqual(first.error.details.problems, ['evidence'])
    assert.deepEqual(center.rejects(), [{ at: T, runId: h.runId, gateId: h.gateId, reason: 'caller-evidence' }])
    // 夹带大写 RECEIPT（大小写变体同拦）。
    const second = await capture(center.settle({
      ...settleArgsOf(h.runId, h.gateId),
      RECEIPT: 'smuggled-receipt',
    }))
    assert.equal(second.ok, false)
    assert.equal(second.error.code, 'E_USAGE')
    assert.deepEqual(second.error.details.problems, ['RECEIPT'])
    assert.equal(center.rejects().length, 2)
    assert.ok(center.rejects().every((entry) => entry.reason === 'caller-evidence'))
    // 零写入 / 零引擎结算调用（capabilitiesOf 仅 publish 一次）。
    assert.equal(readLedgerLines(centerDir).length, linesAfterPublish)
    assert.deepEqual(counted.calls, { capabilitiesOf: 1, prepareSettlement: 0, applySettlement: 0 })
    store.close()
  } finally {
    rmDir(h.dir)
  }
})

// ───────────── 组 10 · F9 留痕失败不中断（编排面） ─────────────

test('[组10·编排] appendDelivered 抛错：投递照常计数、traceFailed 记 code、日志告警、循环不中断', { timeout: 120_000 }, async () => {
  const h = await suspendedRun('R-TU25-F9')
  try {
    const centerDir = path.join(h.dir, 'gate-center')
    const T = BUCKET_BASE
    let NOW = T
    const { store, logs } = await openStore({ dir: centerDir, runsDir: path.join(h.dir, 'runs'), now: () => NOW })
    const broken = {
      ...store,
      appendDelivered: (input) => {
        const error = new Error('disk full')
        error.code = 'E_DISK_FULL'
        throw error
      },
    }
    const center = createGateCenter({
      engineResolver: () => h.adapter,
      channels: channelRegistry(),
      clock: () => NOW,
      log: (level, message) => logs.push(String(message)),
      store: broken,
    })
    const view = h.adapter.capabilitiesOf(h.runId)
    // publish 的 jsonl 留痕失败只告警。
    center.publish(storePublishInputOf(h.runId, h.opened, view.publish))
    let sinkCalls = 0
    center.registerSink({
      name: 'test-sink',
      deliver: async () => {
        sinkCalls += 1
        return { ok: true }
      },
    })
    const detail = await center.redeliver({ now: T, detail: true })
    assert.equal(detail.delivered, 1, 'sink 真投出——留痕失败不回滚投递计数')
    assert.equal(detail.failed, 0)
    assert.equal(sinkCalls, 1)
    assert.deepEqual(detail.traceFailed, [{ eventId: `ev-${h.runId}`, sink: 'test-sink', phase: 'delivered', code: 'E_DISK_FULL' }])
    assert.ok(logs.some((message) => message.includes('delivered 留痕失败')), '必须告警')
    store.close()
  } finally {
    rmDir(h.dir)
  }
})

// ───────────── 组 11 · 构造期闭集（编排面） ─────────────

test('[组11·编排] createGateCenter 构造期：非法 deliveryPolicy / timers → E_USAGE；正例可建可 dispose', () => {
  const mk = (options) =>
    captureSync(() => createGateCenter({ engineResolver: () => null, channels: {}, ...options }))
  // deliveryPolicy 非法（problems 前缀 deliveryPolicy.——与 pf 面同口径）。
  const empty = mk({ deliveryPolicy: { retryDelaysMs: [] } })
  assert.equal(empty.ok, false)
  assert.equal(empty.error.code, 'E_USAGE')
  assert.ok(empty.error.details.problems.every((p) => p.startsWith('deliveryPolicy.')))
  const badThreshold = mk({ deliveryPolicy: { mergeThreshold: 0 } })
  assert.equal(badThreshold.error.code, 'E_USAGE')
  assert.ok(badThreshold.error.details.problems.includes('deliveryPolicy.mergeThreshold'))
  const badType = mk({ deliveryPolicy: 'fast' })
  assert.equal(badType.error.code, 'E_USAGE')
  assert.ok(badType.error.details.problems.includes('deliveryPolicy'))
  // timers 非法（非对象 / 缺函数对）。
  const badTimers = mk({ timers: { set: 1, clear: () => {} } })
  assert.equal(badTimers.error.code, 'E_USAGE')
  assert.ok(badTimers.error.details.problems.includes('timers'))
  // 正例：覆盖策略 + 定时器端口 → 建成 + dispose 幂等；缺省（纯拉）同建成。
  const good = mk({ deliveryPolicy: { mergeThreshold: 5 }, timers: { set: () => 1, clear: () => {} } })
  assert.equal(good.ok, true)
  assert.deepEqual(good.value.dispose(), { disposed: true })
  const def = mk({})
  assert.equal(def.ok, true)
  assert.deepEqual(def.value.dispose(), { disposed: true })
})
