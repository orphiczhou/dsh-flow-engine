/**
 * 输出抽取阶梯（ADR-007 统一实现，docs/04 §18-D3 / docs/11 T3）。
 *
 * 执行器只回传原始 `{structured, output, stopReason}`；抽取/判定统一在引擎侧完成（本文件是唯一实现，
 * adopt 也复用同一函数）。四级硬优先、**不静默跳跃**：
 *
 *   1. `structured`        —— 已给出结构化结果（DSH 原生 outputSchema 捕获）→ 直接用，不 parse 字符串；
 *                            （兼容：非字符串 `output` 视为执行器已交付的结构化 JSON 值，直接使用）
 *   2. `fenced-json`       —— 最后一个 ```json 围栏块（容忍前后噪声/空白、大小写 JSON 标记）；
 *                            块内 parse 失败 → 本阶段失败，**不**降级去猜别的级别；
 *   3. `sentinel`          —— 以 `FLOW_RESULT:` 开头的行（容忍前导空白；其后 JSON 可跨行）；
 *                            存在哨兵但 JSON 非法 → 本阶段失败，**不**静默跳跃；
 *   4. `text`              —— 全文原样，**仅**节点显式声明 `output.extract === 'text'`（编译后为
 *                            `node.config.outputExtract === 'text'`）；未声明时不得猜。
 *
 * 返回值（闭集）：
 *   { ok:true,  value, stage: 'structured'|'fenced-json'|'sentinel'|'text' }
 * | { ok:false, stage, reason }        // reason ∈ INVALID_FENCED_JSON | INVALID_SENTINEL_JSON |
 *                                     //          TEXT_NOT_DECLARED | NO_OUTPUT | E_OUTPUT_TOO_LARGE
 *
 * `maxBytes` 语义（§18-D3 / R7 MINOR-1）：抽取**不**静默截断——`value` 序列化后超限即
 * `{ok:false, reason:'E_OUTPUT_TOO_LARGE', bytes, maxBytes}`，由引擎映射为 `E_OUTPUT_TOO_LARGE`；
 * 截断只发生在工具返回渲染层（§7.3 spool/截断），两者不混。
 *
 * 纯函数：零 import、零副作用（同输入两次结果深相等）。
 */

/** 抽取阶段闭集（docs/04 §18-D3）。 */
export const EXTRACT_STAGES = Object.freeze({
  STRUCTURED: 'structured',
  FENCED_JSON: 'fenced-json',
  SENTINEL: 'sentinel',
  TEXT: 'text',
})

/** 全局默认 maxBytes（引擎 options.maxResultBytes 缺省）；对既有小输出零影响。 */
export const DEFAULT_MAX_RESULT_BYTES = 65536

/** 哨兵标记。 */
const SENTINEL = 'FLOW_RESULT:'

/** 围栏块：```lang\n内容```（lang 可为空；内容可跨行）。 */
const FENCE_RE = /```([^\n`]*)\r?\n([\s\S]*?)```/g

/** 哨兵行：行首（容忍空格/tab 前导）。 */
const SENTINEL_LINE_RE = /^[ \t]*FLOW_RESULT:[ \t]*/gm

/** JSON 围栏的语言标记：空标记或 json（大小写不敏感）。 */
function isJsonFenceTag(tag) {
  const normalized = String(tag ?? '').trim().toLowerCase()
  return normalized === '' || normalized === 'json'
}

/** 最后一个 JSON 围栏块的内容（无则 undefined）；解析成败由调用方判定。 */
function lastJsonFenceBlock(text) {
  FENCE_RE.lastIndex = 0
  let match
  /** @type {string | undefined} */
  let block
  while ((match = FENCE_RE.exec(text)) !== null) {
    if (!isJsonFenceTag(match[1])) continue
    block = match[2]
  }
  return block
}

/** 最后一个哨兵行之后的文本（无则 undefined）；JSON 解析成败由调用方判定。 */
function sentinelTail(text) {
  SENTINEL_LINE_RE.lastIndex = 0
  let match
  let end = -1
  while ((match = SENTINEL_LINE_RE.exec(text)) !== null) {
    end = match.index + match[0].length
    if (match[0].length === 0) SENTINEL_LINE_RE.lastIndex += 1 // 防御：零宽匹配不卡死
  }
  return end < 0 ? undefined : text.slice(end)
}

/** UTF-8 字节数（仅用于 maxBytes 判定；Node 环境全局 Buffer）。 */
function utf8ByteLength(text) {
  if (typeof Buffer !== 'undefined' && typeof Buffer.byteLength === 'function') return Buffer.byteLength(text, 'utf8')
  return new TextEncoder().encode(text).length
}

/** 归一化 maxBytes（非法/缺省 → 全局默认 65536）。 */
function normalizeMaxBytes(maxBytes) {
  return typeof maxBytes === 'number' && Number.isFinite(maxBytes) && maxBytes > 0
    ? Math.trunc(maxBytes)
    : DEFAULT_MAX_RESULT_BYTES
}

/** 成功结果 + maxBytes 判定（超限 → 失败，不截断）。 */
function sized(value, stage, maxBytes) {
  let serialized
  try {
    serialized = JSON.stringify(value)
  } catch {
    // 不可序列化交给引擎后续 jsonSafe 统一 fail-closed（E_NODE_OUTPUT_NOT_SERIALIZABLE）；
    // 抽取层不吞不改，也不把不可序列化伪装成超限。
    return { ok: true, value, stage }
  }
  if (serialized === undefined) return { ok: true, value, stage }
  const bytes = utf8ByteLength(serialized)
  if (bytes > maxBytes) return { ok: false, stage, reason: 'E_OUTPUT_TOO_LARGE', bytes, maxBytes }
  return { ok: true, value, stage }
}

/**
 * A1 线 F-7（2026-12-03，台账 §8.22）：抽取失败附带的原文预览上限（字符数）。
 * 预览取**末尾**（模型常在结尾才收尾/出错），控制字符折叠为可见符号；只进 details，不改变判定。
 */
export const EXTRACT_PREVIEW_CHARS = 200

/** 失败原因 → 可行动的纠正提示（闭集；未知原因无 hint）。 */
const FAILURE_HINTS = Object.freeze({
  NO_OUTPUT: '模型没有产出任何文本（常见：会话被取消/超时前未产出；模型只调用工具、没有收尾文本）。可缩小任务，或在 prompt 末尾明确要求「最后用 ```json 围栏输出结果」',
  INVALID_FENCED_JSON: '最后一个 ```json 围栏内不是合法 JSON（常见：尾逗号、注释、单引号、被截断）。对照 preview 定位；可要求模型只输出 JSON、不要解释',
  INVALID_SENTINEL_JSON: 'FLOW_RESULT: 行之后的 JSON 不合法（常见：行内混入解释文字、被截断）。对照 preview 定位',
  TEXT_NOT_DECLARED: '模型以纯文本收尾（没有 ```json 围栏 / structured output）。若文本就是想要的输出：节点 config 加 outputExtract:"text"；若产物已落盘只是没回传 JSON：改为读文件或缩小任务',
})

/** 原文预览：末尾 N 字符，换行/制表等控制字符折叠为可见符号（单行，便于日志与模型阅读）。 */
function previewOf(text) {
  const collapsed = String(text).replace(/\r\n|\r|\n/g, '⏎').replace(/\t/g, '⇥').replace(/[\u0000-\u0008\u000b\u000c\u000e-\u001f\u007f]/g, '␠')
  return collapsed.length > EXTRACT_PREVIEW_CHARS ? `…${collapsed.slice(-EXTRACT_PREVIEW_CHARS)}` : collapsed
}

/**
 * 失败结果（形状固定：{ok:false, stage, reason}；A1 线 F-7 起可附诊断字段）。
 * 兼容口径：执行器完全没给文本（output 非字符串）→ 形状不变（既有 A43.5 deepEqual 契约）；
 * 有字符串原文时才附 preview/outputChars/outputBytes + hint。
 * @param {string} stage
 * @param {string} reason
 * @param {{ output?: unknown }} [diagnostics]
 */
function failed(stage, reason, diagnostics = {}) {
  const base = { ok: false, stage, reason }
  if (typeof diagnostics.output !== 'string') return base
  const hint = FAILURE_HINTS[reason]
  if (diagnostics.output.trim() === '') {
    // 空白文本：没有可看的原文，只给提示
    return hint !== undefined ? { ...base, hint } : base
  }
  return {
    ...base,
    preview: previewOf(diagnostics.output),
    outputChars: diagnostics.output.length,
    outputBytes: utf8ByteLength(diagnostics.output),
    ...(hint !== undefined ? { hint } : {}),
  }
}

/** 节点是否显式声明全文（text）抽取。 */
function declaresText(node) {
  return node?.config?.outputExtract === 'text'
}

/**
 * 输出抽取阶梯（纯函数）。
 *
 * @param {{ structured?: unknown, output?: unknown, stopReason?: string }} result 执行器原始返回值
 * @param {{ config?: { outputExtract?: string, maxResultBytes?: number, output?: { maxBytes?: number } } }} node 编译后的节点
 * @param {{ maxBytes?: number }} [options] maxBytes 已由引擎按「节点级 > 全局」解析后传入
 * @returns {{ ok: true, value: unknown, stage: string } | { ok: false, stage: string, reason: string, bytes?: number, maxBytes?: number, preview?: string, outputChars?: number, outputBytes?: number, hint?: string }}
 */
export function extractOutput(result, node, options = {}) {
  const { structured, output } = result ?? {}
  const maxBytes = normalizeMaxBytes(options.maxBytes)

  // ① structured：存在即直接用（不 parse 字符串）。非字符串 output 亦视为已交付的结构化 JSON。
  if (structured !== undefined) return sized(structured, EXTRACT_STAGES.STRUCTURED, maxBytes)
  if (output === undefined) return failed(EXTRACT_STAGES.TEXT, 'NO_OUTPUT')
  if (typeof output !== 'string') return sized(output, EXTRACT_STAGES.STRUCTURED, maxBytes)

  // 空白文本视为无输出（fail-closed；text 级也不接受空串）。
  if (output.trim() === '') return failed(EXTRACT_STAGES.TEXT, 'NO_OUTPUT', { output })

  // ② 最后一个 ```json 围栏块：命中即在本级判定（parse 失败不得降级）。
  const fenced = lastJsonFenceBlock(output)
  if (fenced !== undefined) {
    let value
    try {
      value = JSON.parse(fenced.trim())
    } catch {
      return failed(EXTRACT_STAGES.FENCED_JSON, 'INVALID_FENCED_JSON', { output })
    }
    return sized(value, EXTRACT_STAGES.FENCED_JSON, maxBytes)
  }

  // ③ FLOW_RESULT: 哨兵行：存在即在本级判定（JSON 非法不得降级）。
  const tail = sentinelTail(output)
  if (tail !== undefined) {
    let value
    try {
      value = JSON.parse(tail.trim())
    } catch {
      return failed(EXTRACT_STAGES.SENTINEL, 'INVALID_SENTINEL_JSON', { output })
    }
    return sized(value, EXTRACT_STAGES.SENTINEL, maxBytes)
  }

  // ④ 全文：仅显式声明 text 的节点；未声明时不得猜。
  if (declaresText(node)) return sized(output, EXTRACT_STAGES.TEXT, maxBytes)
  return failed(EXTRACT_STAGES.TEXT, 'TEXT_NOT_DECLARED', { output })
}
