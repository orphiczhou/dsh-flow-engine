/**
 * URE T-U14a（P0）· 通知中心只读列表路由（`GET /flow-panel/gate-center/items`）。
 *
 * 依据：`docs/19` §4 P-8（T-U14a 任务行）；`docs/21` §2（通知中心读面）、§6（插件人工决策 UI 通道）；
 * `docs/16` U-R14/U-R14a（统一通知区卡片字段与反钓鱼边界）；AGENTS.md §6（插件人工决策 UI 通道
 * ⑨⑪ 与「不得写只有真人能批」红线）。
 *
 * 契约（T-U14a 任务书口径）：
 *  - 只读：本模块只处理 GET；不签发任何凭据（issueToken/authorizeDecide 属 M1.1 待办路由，不在本模块）；
 *    不写中心（publish/settle 归引擎控制面）；卡片不含任何提交语义。
 *  - 鉴权复用 `lib/human-ui-port.js` 的 `createUiAuth().hostGate(req)`：未通过（401/403/503）
 *    原样透出 `{ ok:false, error:{ code: reason, message } }`，且中心读面零调用。
 *  - 列表只含 `status === 'pending'` 的记录（防御：非 pending、非 plain object 跳过）。
 *  - 排序：urgency 高（'high'）→ 低 → deadline 近 → 远 → publishedAt 早 → 晚；完全相等时按 eventId
 *    字典序稳定（不依赖引擎返回顺序）。
 *  - 卡片字段走白名单（`noticeCardOf`）：白名单之外的键（capability / settleCapability /
 *    publish 能力令牌、payloadDigest、requestDigest、settleFingerprint、内部 source 细节、sessionId 等）
 *    一律不出现在响应里。
 *  - 本模块不 import `lib/gate-center.js`（该文件正由 T-U19-P / T-U12a 并行演进）：中心实例由
 *    装配方注入，只静态依赖 `center.items()` 读面契约；也不 import `index.js`（挂载归 T-U13，
 *    离线以「可被面板子处理器调用」的演练用例覆盖）。
 *
 * ⚠️ 真机渲染未验（R5 归 T-U14b/后续真机）；未挂载（R1 归 T-U13）。本模块离线用例见
 * `test/ure-notify-panel.test.mjs`。
 */

export const GATE_CENTER_ROUTES = Object.freeze([
  Object.freeze({ method: 'GET', path: '/flow-panel/gate-center/items' }),
])

var MAX_TITLE_CHARS = 200
var MAX_BODY_CHARS = 2000

function isPlainObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

function stringOrNull(value) {
  return typeof value === 'string' ? value : null
}

function finiteOrNull(value) {
  return typeof value === 'number' && Number.isFinite(value) ? value : null
}

function errorBody(code, message) {
  return { ok: false, error: { code: code, message: message } }
}

/** 纯文本截断（按 JS 字符/码元计，与 client.js `promptSummary` 同风格；超出加 … 并置 truncated）。 */
function clampText(text, maxChars) {
  var value = typeof text === 'string' ? text : ''
  if (value.length <= maxChars) return { text: value, truncated: false }
  return { text: value.slice(0, maxChars) + '…', truncated: true }
}

/** choices 白名单投影（非对象条目丢弃；id/label/intent 各为字符串或 null）。 */
function choiceView(choice) {
  if (!isPlainObject(choice)) return null
  return {
    id: stringOrNull(choice.id),
    label: stringOrNull(choice.label),
    intent: stringOrNull(choice.intent),
  }
}

/** source 白名单投影：只保留 engine/runId/nodeId/path（各字符串或 null）。 */
function sourceView(source) {
  if (!isPlainObject(source)) return { engine: null, runId: null, nodeId: null, path: null }
  return {
    engine: stringOrNull(source.engine),
    runId: stringOrNull(source.runId),
    nodeId: stringOrNull(source.nodeId),
    path: stringOrNull(source.path),
  }
}

/**
 * 后果摘要（P0 只读展示用）：
 * ① `item.consequence` 字符串（原样）；② 否则由 choices label 拼出「可选：A / B / C」；③ 否则 null。
 */
function consequenceOf(record, choices) {
  if (typeof record.consequence === 'string') return record.consequence
  var labels = []
  for (var index = 0; index < choices.length; index += 1) {
    if (typeof choices[index].label === 'string' && choices[index].label !== '') {
      labels.push(choices[index].label)
    }
  }
  if (labels.length === 0) return null
  return '可选：' + labels.join(' / ')
}

/**
 * 通知卡片白名单投影（纯函数、永不抛）。
 *
 * 保留字段（任务书 R6 契约；其余键一律丢弃——含能力令牌类字符串与 digest 字段）：
 *  - `eventId`（字符串；缺失/空 → '?'）
 *  - `kind`（字符串；缺失 → 'unknown'）
 *  - `title` / `body`（原样字符串，不在服务端做 HTML 转义——转义在渲染层做；
 *    截断 title ≤ 200、body ≤ 2000 字符，超出加 … 并置 `truncated:true`）
 *  - `urgency`（字符串；缺失 → 'normal'）
 *  - `deadline` / `publishedAt` / `ttl`（有限数或 null）
 *  - `remainingMs`（deadline 有效 → `max(0, deadline - now())`；否则 null）
 *  - `source`（`{ engine, runId, nodeId, path }`，各字符串或 null）
 *  - `choices`（`[{ id, label, intent }]`，各字符串或 null；缺失/非数组 → []）
 *  - `consequence`（字符串或 null，见 consequenceOf；同按 2000 截断——防御 payload 膨胀）
 *  - `replyTo`（字符串或 null）
 *  - `gateId`（取 `item.payload.gateId`，字符串或 null——payload 其余字段不透出）
 *
 * @param {object} item 中心记录（items() 深拷贝元素；形状见 lib/gate-center.js 头部 JSDoc）
 * @param {{ now?: () => number }} [options] 时钟注入（缺省 Date.now；确定性测试用）
 * @returns {object} 卡片（新建对象，不含对入参的引用；choices/source 均为新建）
 */
export function noticeCardOf(item, options) {
  var now = options && typeof options.now === 'function' ? options.now : Date.now
  var record = isPlainObject(item) ? item : {}

  var choices = []
  if (Array.isArray(record.choices)) {
    for (var index = 0; index < record.choices.length; index += 1) {
      var choice = choiceView(record.choices[index])
      if (choice !== null) choices.push(choice)
    }
  }

  var title = clampText(record.title, MAX_TITLE_CHARS)
  var body = clampText(record.body, MAX_BODY_CHARS)
  var consequenceRaw = consequenceOf(record, choices)
  var consequence = clampText(consequenceRaw === null ? '' : consequenceRaw, MAX_BODY_CHARS)

  var deadline = finiteOrNull(record.deadline)
  var remainingMs = null
  if (deadline !== null) {
    var nowMs = Number(now())
    remainingMs = Number.isFinite(nowMs) ? Math.max(0, deadline - nowMs) : null
  }

  var payload = isPlainObject(record.payload) ? record.payload : null

  return {
    eventId: typeof record.eventId === 'string' && record.eventId !== '' ? record.eventId : '?',
    kind: typeof record.kind === 'string' ? record.kind : 'unknown',
    title: title.text,
    body: body.text,
    truncated: title.truncated === true || body.truncated === true || consequence.truncated === true,
    urgency:
      typeof record.urgency === 'string' && record.urgency !== '' ? record.urgency : 'normal',
    deadline: deadline,
    publishedAt: finiteOrNull(record.publishedAt),
    ttl: finiteOrNull(record.ttl),
    remainingMs: remainingMs,
    source: sourceView(record.source),
    choices: choices,
    consequence: consequence.text === '' ? null : consequence.text,
    replyTo: stringOrNull(record.replyTo),
    gateId: payload !== null && typeof payload.gateId === 'string' ? payload.gateId : null,
  }
}

/**
 * 卡片排序（纯函数，返回新数组）：urgency 高（'high'）在前 → deadline 近在前（null 最后）→
 * publishedAt 早在前（null 最后）→ eventId 字典序（确定性兜底）。
 * 与输入数组的元素引用共享（noticeCardOf 已保证卡片为新建对象）。
 */
export function orderCards(cards) {
  var list = Array.isArray(cards) ? cards.slice() : []
  return list.sort(function (a, b) {
    var rankA = a && a.urgency === 'high' ? 0 : 1
    var rankB = b && b.urgency === 'high' ? 0 : 1
    if (rankA !== rankB) return rankA - rankB

    var deadlineA = a && typeof a.deadline === 'number' && Number.isFinite(a.deadline) ? a.deadline : null
    var deadlineB = b && typeof b.deadline === 'number' && Number.isFinite(b.deadline) ? b.deadline : null
    if (deadlineA === null && deadlineB !== null) return 1
    if (deadlineA !== null && deadlineB === null) return -1
    if (deadlineA !== null && deadlineB !== null && deadlineA !== deadlineB) return deadlineA - deadlineB

    var publishedA =
      a && typeof a.publishedAt === 'number' && Number.isFinite(a.publishedAt) ? a.publishedAt : null
    var publishedB =
      b && typeof b.publishedAt === 'number' && Number.isFinite(b.publishedAt) ? b.publishedAt : null
    if (publishedA === null && publishedB !== null) return 1
    if (publishedA !== null && publishedB === null) return -1
    if (publishedA !== null && publishedB !== null && publishedA !== publishedB) {
      return publishedA - publishedB
    }

    var idA = a && typeof a.eventId === 'string' ? a.eventId : ''
    var idB = b && typeof b.eventId === 'string' ? b.eventId : ''
    if (idA < idB) return -1
    if (idA > idB) return 1
    return 0
  })
}

/**
 * 缺省 JSON 应答器（与 index.js `respondJson` 同头契约：no-store + nosniff，无 ACAO；
 * `extraHeaders` 为附加头（如 405 的 `Allow: GET`，RFC 7231 §6.5.5），键值须为字符串）。
 */
function defaultRespondJson(res, statusCode, body, extraHeaders) {
  try {
    res.statusCode = statusCode
    if (typeof res.setHeader === 'function') {
      res.setHeader('Content-Type', 'application/json; charset=utf-8')
      res.setHeader('Cache-Control', 'no-store')
      res.setHeader('X-Content-Type-Options', 'nosniff')
      if (extraHeaders !== null && typeof extraHeaders === 'object') {
        for (var name in extraHeaders) {
          if (
            extraHeaders.hasOwnProperty(name) &&
            name !== '' &&
            typeof extraHeaders[name] === 'string'
          ) {
            res.setHeader(name, extraHeaders[name])
          }
        }
      }
    }
    res.end(JSON.stringify(body === undefined ? null : body))
  } catch (error) {
    /* 响应失败即放弃：路由层永不向上抛 */
  }
}

/**
 * 通知区只读路由（T-U14a）。
 *
 * @param {{
 *   center?: { items: (filter?: { runId?: string }) => object[] },
 *   uiAuth?: { hostGate: (req: object) => { ok: boolean, status?: number, reason?: string, message?: string } },
 *   respondJson?: (res: object, statusCode: number, body: object, extraHeaders?: object) => void,
 *   log?: (message: string) => void,
 *   now?: () => number,
 * }} options 装配方（T-U13）注入：中心实例（只依赖 items() 读面）、鉴权（createUiAuth 实例）、
 * 可选 respondJson 覆盖（缺省内置，契约同 index.js respondJson）、可选 log 与时钟。
 * @returns {{
 *   handleItems: (req: object, res: object) => Promise<void>,
 *   listPayload: (req: object) => { status: number, body: object },
 * }}
 */
export function createGateCenterRoutes(options) {
  var opts = options !== null && typeof options === 'object' ? options : {}
  var center = opts.center !== null && opts.center !== undefined ? opts.center : null
  var uiAuth = opts.uiAuth !== null && opts.uiAuth !== undefined ? opts.uiAuth : null
  var respondJsonFn = typeof opts.respondJson === 'function' ? opts.respondJson : defaultRespondJson
  var log = typeof opts.log === 'function' ? opts.log : null
  var now = typeof opts.now === 'function' ? opts.now : Date.now

  function logLine(message) {
    try {
      if (log !== null) log(message)
    } catch (error) {
      /* logging must never throw */
    }
  }

  /**
   * 列表载荷（纯同步计算 + 中心只读调用；不触达网络/凭据）。
   * 处置顺序：① uiAuth 缺失/hostGate 非函数 → 503（fail-closed，零中心访问）；
   * ② hostGate 拒绝 → 原样 status（非有限数兜底 503）+ reason/message，零中心访问；
   * ③ 中心读面不可用/抛错 → 500 E_INTERNAL（无堆栈、无内部字段）；④ 成功 → 白名单卡片有序列表。
   */
  function listPayload(req) {
    if (uiAuth === null || typeof uiAuth.hostGate !== 'function') {
      return { status: 503, body: errorBody('E_PUI_UNAVAILABLE', '通知区通道不可用（宿主鉴权未挂载）') }
    }

    var gate = null
    try {
      gate = uiAuth.hostGate(req)
    } catch (error) {
      logLine(
        '[gate-center-routes] hostGate threw: ' +
          (error && error.message ? error.message : String(error)),
      )
      return { status: 503, body: errorBody('E_PUI_UNAVAILABLE', '通知区通道不可用（宿主鉴权异常）') }
    }
    if (gate === null || typeof gate !== 'object' || gate.ok !== true) {
      var reason = gate !== null && typeof gate === 'object' && typeof gate.reason === 'string'
        ? gate.reason
        : 'E_PUI_UNAVAILABLE'
      var message = gate !== null && typeof gate === 'object' && typeof gate.message === 'string'
        ? gate.message
        : '通知区请求被宿主拒绝'
      var status =
        gate !== null && typeof gate === 'object' && typeof gate.status === 'number' && Number.isFinite(gate.status)
          ? Math.trunc(gate.status)
          : 503
      return { status: status, body: errorBody(reason, message) }
    }

    if (center === null || typeof center.items !== 'function') {
      return { status: 500, body: errorBody('E_INTERNAL', '通知区暂不可用') }
    }
    var items = null
    try {
      items = center.items()
    } catch (error) {
      logLine(
        '[gate-center-routes] center.items() threw: ' +
          (error && error.message ? error.message : String(error)),
      )
      return { status: 500, body: errorBody('E_INTERNAL', '通知区暂不可用') }
    }
    if (!Array.isArray(items)) {
      return { status: 500, body: errorBody('E_INTERNAL', '通知区暂不可用') }
    }

    var cards = []
    for (var index = 0; index < items.length; index += 1) {
      var item = items[index]
      if (!isPlainObject(item)) continue
      if (item.status !== 'pending') continue
      cards.push(noticeCardOf(item, { now: now }))
    }
    var ordered = orderCards(cards)

    return {
      status: 200,
      body: {
        ok: true,
        channel: 'plugin-ui',
        items: ordered,
        count: ordered.length,
        updatedAt: new Date(now()).toISOString(),
      },
    }
  }

  /** 路由入口（永不抛、永不写；只处理 GET，其余一律 405）。 */
  async function handleItems(req, res) {
    try {
      if (res === null || res === undefined || typeof res.end !== 'function') {
        return
      }
      var method = req !== null && typeof req === 'object' && typeof req.method === 'string' ? req.method : ''
      if (method !== 'GET') {
        respondJsonFn(res, 405, errorBody('E_METHOD_NOT_ALLOWED', '通知区只读（仅 GET）'), {
          Allow: 'GET',
        })
        return
      }
      var payload = listPayload(req)
      respondJsonFn(res, payload.status, payload.body)
    } catch (error) {
      logLine(
        '[gate-center-routes] handleItems failed: ' +
          (error && error.message ? error.message : String(error)),
      )
      try {
        respondJsonFn(res, 500, errorBody('E_INTERNAL', '通知区暂不可用'))
      } catch (nested) {
        /* 响应失败即放弃：路由层永不向上抛 */
      }
    }
  }

  return { handleItems: handleItems, listPayload: listPayload }
}
