/**
 * @local/dsh-flow-engine — client half: M1 read-only "Flow Runs" panel + M1.1 pending human-gate
 * decision entry (D19).
 *
 * Contract (ADR-013 / docs/04 §18-D8 / §16-X4; evidence/m1/panel/*; evidence/m1/M1.1/00-DESIGN.md):
 *   - zero-build browser bundle, loaded through window.__ModuleLoader__.load;
 *   - module shape: { inject: ['slots'], apply(ctx) } — no bundler step, no Harness Client package;
 *   - React is taken from the page module table (`require('react')`) inside a deferred step;
 *   - seats: conversation.composer.dock entry pill + **right-sidebar page tab** (M1/T12-fix-2,
 *     2026-11-11 用户反馈：全屏 overlay 不合适，改为右侧栏页面), plus shell.overlay kept as a
 *     graceful fallback only when the running host exposes no sidebarRight services;
 *   - sidebar contract used (current running release, `@deepseek-ai/dsh-client-ui-sidebar-right`):
 *       ctx.sidebarRightTabs.register({ id, kind, priority, title })   — tab type registry
 *       ctx.slots.inject('sidebar.right.pane.tab') → register({ key: id }) — page body seat
 *       ctx.slots.inject('sidebar.right.pane.tab.title') → register({ key: id }) — chip title
 *       ctx.sidebarRight.openTab(kind)                                 — open from the entry pill
 *   - data: same-origin read-only GET routes under /flow-panel/ plus the single M1.1 decision route
 *     `/flow-panel/gates/<gateId>/decide`; the host is the only data source (the decision route only
 *     resolves a promise a live run is already waiting on — this bundle never writes run state);
 *   - pending-gate watch: 1.5s GET `/flow-panel/gates` while the entry pill is mounted (ref-counted
 *     across entry instances) and while the page/overlay is mounted; aborted + cleared on unmount /
 *     disposal;
 *   - read-only + sole human decision entry: no run/edit/cancel controls, no custom session records,
 *     text only; the decision submit above is the ONLY write-shaped request in this bundle;
 *   - each component is wrapped in an ErrorBoundary (a throwing slot occupant would blank the seat);
 *   - colors come ONLY from the 14 live theme tokens listed below; no literal colors.
 *
 * The panel never renders raw payload markup: every value is a React text child.
 */

window.__ModuleLoader__.load({
  id: '@local/dsh-flow-engine',
  factory: function (require) {
    var module = { exports: {} }
    var exports = module.exports

    /** Module-table loader captured but only called after the client runner is live. */
    var loadModule = typeof require === 'function' ? require : null

    // ---------------------------------------------------------------- constants

    var CLIENT_REV = '2026-11-13'
    var POLL_MS = 1500
    var RUN_LIMIT = 20
    var EVENT_LIMIT = 200
    var EVENT_BUFFER_MAX = 400
    var ROUTE_BASE = '/flow-panel'
    /** M1.1 冻结 HTTP 契约：待办列表 + 唯一决策提交路由（见 evidence/m1/M1.1/00-DESIGN.md §3.4）。 */
    var GATES_PATH = '/flow-panel/gates'
    var GATES_PREFIX = '/flow-panel/gates/'
    /**
     * URE T-U14a（P0）：通知区只读列表路由（docs/21 §2 / docs/16 U-R14）。
     * 只 GET、无提交语义——卡片渲染与决策提交（T-U14b）分离。
     */
    var NOTICE_PATH = '/flow-panel/gate-center/items'
    var CSRF_HEADER = 'x-flow-pui-csrf'
    var TIMERS_KEY = '__flowPanelTimers'
    /** Right-sidebar tab type this plugin owns (registered into the running host's tab registry). */
    var PANEL_TAB_ID = '@local/dsh-flow-engine'
    var PANEL_TAB_KIND = 'flow-runs'

    /** The 14 theme tokens a live page exposes (see evidence/m1/panel/lead-crosscheck-slot-inspect.md §5). */
    var TOKENS = {
      bgBase: '--dsw-alias-bg-base',
      bgLayer1: '--dsw-alias-bg-layer-1',
      bgLayer2: '--dsw-alias-bg-layer-2',
      bgOverlay: '--dsw-alias-bg-overlay',
      borderL1: '--dsw-alias-border-l1',
      borderL2: '--dsw-alias-border-l2',
      brand: '--dsw-alias-brand-primary',
      labelPrimary: '--dsw-alias-label-primary',
      labelSecondary: '--dsw-alias-label-secondary',
      error: '--dsw-alias-state-error-primary',
      idle: '--dsw-alias-state-idle-primary',
      success: '--dsw-alias-state-success-primary',
      warn: '--dsw-alias-state-warn-primary',
      sidebarFill: '--dsw-specific-sidebar-fill',
    }

    function tv(name) {
      return 'var(' + name + ')'
    }

    // ------------------------------------------------------------------ store

    function createStore(initial) {
      var state = initial
      var listeners = []
      function get() {
        return state
      }
      function set(patch) {
        var next = typeof patch === 'function' ? patch(state) : patch
        state = Object.assign({}, state, next)
        for (var index = 0; index < listeners.length; index += 1) {
          try {
            listeners[index]()
          } catch (error) {
            /* a broken subscriber must not break the panel */
          }
        }
      }
      function subscribe(listener) {
        listeners.push(listener)
        return function () {
          var index = listeners.indexOf(listener)
          if (index >= 0) listeners.splice(index, 1)
        }
      }
      return { get: get, set: set, subscribe: subscribe }
    }

    // -------------------------------------------------------------- transport

    function jsonGet(path, signal) {
      return fetch(path, {
        method: 'GET',
        credentials: 'same-origin',
        cache: 'no-store',
        headers: { accept: 'application/json' },
        signal: signal,
      }).then(function (response) {
        if (!response.ok) {
          return response
            .json()
            .catch(function () {
              return null
            })
            .then(function (body) {
              var message =
                body && body.error && typeof body.error.message === 'string'
                  ? body.error.message
                  : 'HTTP ' + response.status
              var error = new Error(message)
              error.status = response.status
              throw error
            })
        }
        return response.json()
      })
    }

    /**
     * M1.1：本 bundle 唯一的写形状请求（人工决策提交）。
     * 成功返回解析体；失败解析 `body.error.code/message` 并抛出带 `code/status` 的 Error。
     */
    function jsonPost(path, body, token, signal) {
      var headers = { 'content-type': 'application/json', accept: 'application/json' }
      if (typeof token === 'string' && token !== '') headers[CSRF_HEADER] = token
      return fetch(path, {
        method: 'POST',
        credentials: 'same-origin',
        cache: 'no-store',
        headers: headers,
        body: JSON.stringify(body === undefined ? {} : body),
        signal: signal,
      }).then(function (response) {
        return response
          .json()
          .catch(function () {
            return null
          })
          .then(function (parsed) {
            if (!response.ok) {
              var failure =
                parsed && parsed.error && typeof parsed.error === 'object' ? parsed.error : parsed
              var message =
                failure && typeof failure.message === 'string'
                  ? failure.message
                  : 'HTTP ' + response.status
              var error = new Error(message)
              error.status = response.status
              if (failure && typeof failure.code === 'string') error.code = failure.code
              error.body = parsed
              throw error
            }
            if (parsed && parsed.ok === false) {
              var rejected = new Error(
                typeof parsed.message === 'string' ? parsed.message : '决策提交失败',
              )
              rejected.status = response.status
              if (typeof parsed.code === 'string') rejected.code = parsed.code
              rejected.body = parsed
              throw rejected
            }
            return parsed
          })
      })
    }

    function gatesPath() {
      return GATES_PATH
    }

    function decidePath(gateId) {
      return GATES_PREFIX + encodeURIComponent(gateId) + '/decide'
    }

    function runPath(runId) {
      return ROUTE_BASE + '/runs/' + encodeURIComponent(runId)
    }

    function eventsPath(runId, since) {
      var base = typeof since === 'number' && since > 0 ? since : 0
      return runPath(runId) + '/events?since=' + base + '&limit=' + EVENT_LIMIT
    }

    function formatClock(isoText) {
      if (typeof isoText !== 'string' || isoText === '') return '—'
      try {
        return new Date(isoText).toISOString().replace('T', ' ').slice(0, 19) + 'Z'
      } catch (error) {
        return '—'
      }
    }

    function formatTs(ms) {
      if (typeof ms !== 'number' || !isFinite(ms)) return '—'
      try {
        return new Date(ms).toISOString().replace('T', ' ').slice(0, 19) + 'Z'
      } catch (error) {
        return '—'
      }
    }

    function formatMs(ms) {
      if (typeof ms !== 'number' || !isFinite(ms)) return '—'
      if (ms < 1000) return Math.round(ms) + 'ms'
      return (Math.round(ms / 100) / 10).toFixed(1) + 's'
    }

    /** 待办剩余时间（毫秒 → 中文短格式；badge 卡片与决策模态共用）。 */
    function formatRemaining(ms) {
      if (typeof ms !== 'number' || !isFinite(ms)) return '—'
      if (ms <= 0) return '已超时'
      var totalSeconds = Math.floor(ms / 1000)
      var days = Math.floor(totalSeconds / 86400)
      var hours = Math.floor((totalSeconds % 86400) / 3600)
      var minutes = Math.floor((totalSeconds % 3600) / 60)
      var seconds = totalSeconds % 60
      if (days > 0) return days + '天' + hours + '小时'
      if (hours > 0) return hours + '小时' + minutes + '分'
      if (minutes > 0) return minutes + '分' + seconds + '秒'
      return seconds + '秒'
    }

    /** 单行纯文本摘要（待办卡片只显示摘要，prompt 全文在决策模态里）。 */
    function promptSummary(prompt, maxLength) {
      if (typeof prompt !== 'string' || prompt === '') return '（无 prompt）'
      var text = prompt.replace(/\s+/g, ' ').replace(/^\s+|\s+$/g, '')
      var limit = typeof maxLength === 'number' && maxLength > 0 ? maxLength : 60
      return text.length > limit ? text.slice(0, limit) + '…' : text
    }

    function findGateIn(gates, gateId) {
      if (!Array.isArray(gates)) return null
      for (var index = 0; index < gates.length; index += 1) {
        if (gates[index] && gates[index].gateId === gateId) return gates[index]
      }
      return null
    }

    function pendingGateCount(gates) {
      if (!Array.isArray(gates)) return 0
      var count = 0
      for (var index = 0; index < gates.length; index += 1) {
        var gate = gates[index]
        if (gate && (typeof gate.status !== 'string' || gate.status === 'pending')) count += 1
      }
      return count
    }

    function textOf(value) {
      if (value === null || value === undefined || value === '') return '—'
      return String(value)
    }

    // ===================== URE T-U14a（P0）：通知区只读视图（纯函数，无副作用） =====================

    /** 通知卡片错误文案：401/403 → 需已认证会话；503 → 鉴权未就绪；其它 → 加载失败（不整段渲染服务端 message）。 */
    function noticeAreaErrorText(error) {
      var status = error !== null && typeof error === 'object' && typeof error.status === 'number' ? error.status : null
      if (status === 401 || status === 403) return '通知区需要已认证的浏览器会话'
      if (status === 503) return '通知区暂不可用（宿主鉴权未就绪）'
      return '通知区加载失败'
    }

    /**
     * 通知卡片 → React 元素树（纯函数；数据来自 GET /flow-panel/gate-center/items 的白名单投影）。
     * 只用文本子节点（React 文本子节点即 textContent 语义——动态字符串永不拼进原始标记串，U-R14a 反钓鱼）；
     * 无按钮、无提交语义（决策走既有审批通道，卡片只提示）。
     * 需要展示的字段：标题 / 正文（截断标记）/ 来源 engine·runId·nodeId / 路径 / 截止（剩余或已过期）/
     * 后果摘要 / 选项 label（只读）/ 提示行。
     * @param {object} card 服务端 noticeCardOf 白名单卡片
     * @param {Function} h React.createElement（或测试用假 h）
     * @param {object} styles createStyles() 样式表（或测试用占位样式对象）
     * @param {string} [key] React key（生产传入；缺省用 card.eventId）
     */
    function noticeCardView(card, h, styles, key) {
      var data = card !== null && typeof card === 'object' ? card : {}
      var source = data.source !== null && typeof data.source === 'object' ? data.source : {}
      var choices = Array.isArray(data.choices) ? data.choices : []
      var choiceTexts = []
      for (var index = 0; index < choices.length; index += 1) {
        var choice = choices[index]
        if (choice !== null && typeof choice === 'object' && typeof choice.label === 'string') {
          choiceTexts.push(choice.label)
        }
      }
      var remainingText =
        typeof data.remainingMs === 'number' ? formatRemaining(data.remainingMs) : null
      var deadlineText =
        typeof data.deadline === 'number' ? formatTs(data.deadline) : null
      var deadlineLine =
        deadlineText === null
          ? null
          : '截止 ' + deadlineText + (remainingText === null ? '' : '（剩余 ' + remainingText + '）')

      var sourceLine =
        (typeof source.engine === 'string' && source.engine !== '' ? source.engine : '—') +
        ' · run ' +
        (typeof source.runId === 'string' && source.runId !== '' ? source.runId : '—') +
        ' · node ' +
        (typeof source.nodeId === 'string' && source.nodeId !== '' ? source.nodeId : '—')

      var rows = [
        h('div', { style: styles.noticeCardTop }, h('span', { style: styles.noticeTitle }, textOf(data.title)), h('span', { style: styles.noticeBadge }, textOf(data.urgency))),
        h('div', { style: styles.noticeBody }, textOf(data.body), data.truncated === true ? '…（已截断）' : ''),
        h('div', { style: styles.noticeMeta }, sourceLine),
        typeof source.path === 'string' && source.path !== ''
          ? h('div', { style: styles.noticeMeta }, '路径 ' + source.path)
          : null,
        deadlineLine === null ? null : h('div', { style: styles.noticeMeta }, deadlineLine),
        typeof data.consequence === 'string' && data.consequence !== ''
          ? h('div', { style: styles.noticeMeta }, '后果：' + data.consequence)
          : null,
        choiceTexts.length > 0
          ? h('div', { style: styles.noticeMeta }, '选项（只读）：' + choiceTexts.join(' / '))
          : null,
        h('div', { style: styles.noticeHint }, '决策请走既有审批通道（宿主审批 / 流程面板待办区）；本卡片只读。'),
      ]

      return h(
        'div',
        { key: typeof key === 'string' ? key : typeof data.eventId === 'string' ? data.eventId : undefined, style: styles.noticeCard },
        rows,
      )
    }

    // ===================== URE T-U14b（阶段 1）：dag run 节点树视图（纯函数，无副作用） =====================

    /**
     * dag run 视图 → 「节点树」React 元素树（纯函数；不调 hooks；生产与测试同款函数）。
     * 根行 = run 本身（runId + 状态 Badge）；每个节点一行：展开箭头（▾/▸）+ id + 状态 Badge + type；
     * 点击节点行或键盘 Enter / Space 切换该节点展开态；**展开才渲染 outputPreview**（复用既有 pre 样式）。
     * 不可信状态的 outputPreview 已被服务端闸收掉（仅 trusted 才投影该键）——本函数只认 outputPreview，
     * **绝不从其它字段（事件 payloadPreview、outputs 等）兜底渲染输出**。
     * @param {object} runView projectRun 的 RunView（engineFace === 'dag' 时由 Detail 使用）
     * @param {string[]} expandedIds 已展开节点 id 数组（由 NodeTree 组件的 React.useState 持有，按 runId 保存）
     * @param {Function} h React.createElement（或测试用假 h）
     * @param {object} styles createStyles() 样式表（或测试用占位样式对象；只用既有键，不新增主题 token）
     * @param {Function} [badge] 状态 Badge 组件（生产传 createRuntime 的 Badge；测试可省——降级为文本 span）
     * @param {Function} [toggle] 切换展开回调（生产由 NodeTree 传入；测试可省）
     */
    function nodeTreeView(runView, expandedIds, h, styles, badge, toggle) {
      var run = runView !== null && typeof runView === 'object' ? runView : {}
      var nodes = Array.isArray(run.nodes) ? run.nodes : []
      var expanded = Array.isArray(expandedIds) ? expandedIds : []
      function isOpen(nodeId) {
        for (var index = 0; index < expanded.length; index += 1) {
          if (expanded[index] === nodeId) return true
        }
        return false
      }
      function statusView(status) {
        return typeof badge === 'function' ? h(badge, { status: status }) : h('span', { style: styles.dim }, textOf(status))
      }
      function activate(nodeId) {
        if (typeof toggle === 'function') toggle(nodeId)
      }
      var nodeRows = nodes.map(function (node) {
        // 复核 F-04：对象防御——非对象的节点条目不渲染（投影层不会产生；防御未来形状漂移）。
        if (node === null || typeof node !== 'object') return null
        var open = isOpen(node.id)
        var hasOutput = typeof node.outputPreview === 'string'
        return h(
          'div',
          { key: 'node-' + node.id, style: styles.nodeRow },
          h(
            'div',
            {
              role: 'button',
              tabIndex: 0,
              'aria-expanded': open,
              style: Object.assign({}, styles.nodeHead, { cursor: 'pointer' }),
              onClick: function () {
                activate(node.id)
              },
              onKeyDown: function (event) {
                if (event && (event.key === 'Enter' || event.key === ' ')) {
                  if (event.key === ' ' && typeof event.preventDefault === 'function') event.preventDefault()
                  activate(node.id)
                }
              },
            },
            h('span', { style: styles.mono }, open ? '▾' : '▸'),
            h('span', { style: styles.mono }, textOf(node.id)),
            statusView(node.status),
            h('span', { style: styles.dim }, textOf(node.type)),
          ),
          open
            ? hasOutput
              ? h('pre', { style: styles.pre }, node.outputPreview)
              : h('div', { style: styles.nodeMeta }, '该节点无输出预览')
            : null,
        )
      })
      return h(
        'div',
        { style: styles.section },
        h('div', { style: styles.sectionTitle }, '节点树（' + nodes.length + '）'),
        h(
          'div',
          { style: styles.nodeRow },
          h(
            'div',
            { style: styles.nodeHead },
            h('span', { style: styles.mono }, textOf(run.runId)),
            statusView(run.status),
          ),
        ),
        nodes.length === 0 ? h('div', { style: styles.dim }, '无节点（完整性失败时不渲染节点）') : nodeRows,
      )
    }

    function copyText(value) {
      try {
        if (
          typeof navigator !== 'undefined' &&
          navigator.clipboard &&
          typeof navigator.clipboard.writeText === 'function'
        ) {
          return navigator.clipboard.writeText(String(value)).then(
            function () {
              return true
            },
            function () {
              return false
            },
          )
        }
      } catch (error) {
        /* clipboard unavailable */
      }
      return Promise.resolve(false)
    }

    // -------------------------------------------------------- timers (global)

    function resetGlobalTimers() {
      try {
        var previous = window[TIMERS_KEY]
        if (previous && previous.ids) {
          for (var index = 0; index < previous.ids.length; index += 1) {
            try {
              clearInterval(previous.ids[index])
              clearTimeout(previous.ids[index])
            } catch (error) {
              /* already gone */
            }
          }
        }
        window[TIMERS_KEY] = { rev: CLIENT_REV, ids: [] }
      } catch (error) {
        /* no window: nothing to reset */
      }
    }

    function trackTimer(id) {
      try {
        if (window[TIMERS_KEY] && window[TIMERS_KEY].ids) window[TIMERS_KEY].ids.push(id)
      } catch (error) {
        /* best effort */
      }
      return id
    }

    // ------------------------------------------------------------- controller

    function createController(store) {
      var pollTimer = null
      var localTimers = []
      var aborters = []
      var ticks = 0
      var inflight = false
      /** M1.1 待办：入口 pill 的轻量轮询（引用计数）与列表刷新在途标记。 */
      var gatesTimer = null
      var gatesInflight = false
      var gatesWatchCount = 0
      /** URE T-U14a（P0）：通知区只读列表的取数在途标记。 */
      var noticesInflight = false

      function abortAll() {
        for (var index = 0; index < aborters.length; index += 1) {
          try {
            aborters[index].abort()
          } catch (error) {
            /* already aborted */
          }
        }
        aborters = []
      }

      function withAbort(promiseFactory) {
        if (typeof AbortController === 'undefined') return promiseFactory(undefined)
        var controller = new AbortController()
        aborters.push(controller)
        function release() {
          var index = aborters.indexOf(controller)
          if (index >= 0) aborters.splice(index, 1)
        }
        var promise
        try {
          promise = promiseFactory(controller.signal)
        } catch (error) {
          release()
          throw error
        }
        return promise.then(
          function (value) {
            release()
            return value
          },
          function (error) {
            release()
            throw error
          },
        )
      }

      function reportError(field, error) {
        var message = error && error.message ? error.message : String(error)
        var patch = {}
        patch[field] = message
        store.set(patch)
      }

      /** M1.1：决策提交态（按 gateId：idle/submitting/error；error 带 code/message 供就地展示）。 */
      function setDecideState(gateId, patch) {
        var current = store.get().decideState || {}
        var next = {}
        for (var key in current) {
          if (Object.prototype.hasOwnProperty.call(current, key)) next[key] = current[key]
        }
        next[gateId] = Object.assign(
          { status: 'idle', code: null, message: null },
          current[gateId] || {},
          patch,
        )
        store.set({ decideState: next })
      }

      /** 待办列表刷新后回收已消失 gate 的提交态（submitting 保留到请求收尾）。 */
      function pruneDecideState(current, gates) {
        var alive = {}
        var next = {}
        var gateList = Array.isArray(gates) ? gates : []
        for (var index = 0; index < gateList.length; index += 1) {
          if (gateList[index] && typeof gateList[index].gateId === 'string') {
            alive[gateList[index].gateId] = true
          }
        }
        for (var key in current || {}) {
          if (!Object.prototype.hasOwnProperty.call(current, key)) continue
          var entry = current[key]
          if (alive[key] === true || (entry && entry.status === 'submitting')) next[key] = entry
        }
        return next
      }

      /** M1.1：只读待办列表（GET /flow-panel/gates）→ gates/csrfToken/channel；失败只落 gatesError。 */
      function refreshGates(force) {
        if (gatesInflight && force !== true) return Promise.resolve(null)
        gatesInflight = true
        store.set({ gatesLoading: (store.get().gates || []).length === 0 })
        return withAbort(function (signal) {
          return jsonGet(gatesPath(), signal)
        })
          .then(
            function (body) {
              var gates = body && Array.isArray(body.gates) ? body.gates : []
              var channel =
                body && typeof body.channel === 'string' ? body.channel : store.get().gatesChannel
              var token = body && typeof body.csrfToken === 'string' ? body.csrfToken : null
              store.set({
                gates: gates,
                gatesError: null,
                gatesLoading: false,
                gatesUpdatedAt: body && typeof body.updatedAt === 'string' ? body.updatedAt : null,
                gatesChannel: channel,
                csrfToken: token,
                decideState: pruneDecideState(store.get().decideState, gates),
              })
              return body
            },
            function (error) {
              if (error && error.name === 'AbortError') {
                store.set({ gatesLoading: false })
                return null
              }
              reportError('gatesError', error)
              store.set({ gatesLoading: false })
              return null
            },
          )
          .then(
            function (body) {
              gatesInflight = false
              return body
            },
            function () {
              gatesInflight = false
              return null
            },
          )
      }

      /**
       * URE T-U14a（P0）：通知区只读列表（GET /flow-panel/gate-center/items）。
       * 只读取数：成功落 notices/updatedAt；失败只落 noticesError（带 status，错误文案映射短句，
       * 不整段渲染服务端 message）。无提交语义（决策走既有 M1.1 通道）。
       */
      function refreshNotices(force) {
        if (noticesInflight && force !== true) return Promise.resolve(null)
        noticesInflight = true
        store.set({ noticesLoading: (store.get().notices || []).length === 0 })
        return withAbort(function (signal) {
          return jsonGet(NOTICE_PATH, signal)
        })
          .then(
            function (body) {
              var items = body !== null && Array.isArray(body.items) ? body.items : []
              store.set({
                notices: items,
                noticesCount:
                  body !== null && typeof body.count === 'number' ? body.count : items.length,
                noticesError: null,
                noticesErrorStatus: null,
                noticesLoading: false,
                noticesUpdatedAt:
                  body !== null && typeof body.updatedAt === 'string' ? body.updatedAt : null,
              })
              return body
            },
            function (error) {
              if (error !== null && typeof error === 'object' && error.name === 'AbortError') {
                store.set({ noticesLoading: false })
                return null
              }
              var message = error !== null && typeof error === 'object' && error.message ? error.message : String(error)
              var status =
                error !== null && typeof error === 'object' && typeof error.status === 'number'
                  ? error.status
                  : null
              store.set({
                noticesError: message,
                noticesErrorStatus: status,
                noticesLoading: false,
              })
              return null
            },
          )
          .then(
            function (body) {
              noticesInflight = false
              return body
            },
            function () {
              noticesInflight = false
              return null
            },
          )
      }

      /**
       * M1.1：提交人工决策（唯一写路由）。请求体只含 { decision, nonce, rationale?, amendVars? }；
       * 失败按服务端 code 落到 decideState。已裁决/已过期/凭据类错误先刷新待办（不自动重放）。
       */
      function decideGate(gateId, payload) {
        if (typeof gateId !== 'string' || gateId === '') return Promise.resolve(null)
        var state = store.get()
        var gate = findGateIn(state.gates || [], gateId)
        var runId = gate && typeof gate.runId === 'string' ? gate.runId : null
        if (typeof state.csrfToken !== 'string' || state.csrfToken === '') {
          setDecideState(gateId, {
            status: 'error',
            code: 'E_PUI_CSRF_INVALID',
            message: '缺少 CSRF token（待办列表尚未刷新）——已刷新待办，请重试一次',
          })
          refreshGates(true)
          return Promise.resolve(null)
        }
        setDecideState(gateId, { status: 'submitting', code: null, message: null })
        return withAbort(function (signal) {
          return jsonPost(decidePath(gateId), payload, state.csrfToken, signal)
        }).then(
          function (body) {
            setDecideState(gateId, { status: 'idle', code: null, message: null })
            refreshGates(true)
            var listPromise = refreshList()
            if (listPromise && typeof listPromise.then === 'function') {
              listPromise.then(null, function () {
                /* list errors are surfaced through listError */
              })
            }
            var current = store.get()
            if (runId !== null && current.selectedRunId === runId) {
              refreshDetail()
              refreshEvents()
            }
            return body
          },
          function (error) {
            if (error && error.name === 'AbortError') {
              setDecideState(gateId, { status: 'idle' })
              return null
            }
            var code = error && typeof error.code === 'string' ? error.code : null
            var message = error && error.message ? error.message : String(error)
            if (code === 'E_PUI_UNAUTHORIZED' || code === 'E_PUI_CSRF_INVALID') {
              setDecideState(gateId, {
                status: 'error',
                code: code,
                message: '浏览器凭据已过期（' + message + '）——已刷新待办，请重试一次',
              })
              refreshGates(true)
              return null
            }
            setDecideState(gateId, { status: 'error', code: code, message: message })
            if (
              code === 'E_GATE_NOT_FOUND' ||
              code === 'E_GATE_NOT_PENDING' ||
              code === 'E_GATE_ALREADY_DECIDED' ||
              code === 'E_GATE_EXPIRED' ||
              code === 'E_GATE_NONCE_MISMATCH'
            ) {
              refreshGates(true)
            }
            return null
          },
        )
      }

      /** 入口 pill 的待办轻量轮询：引用计数（多入口实例共享同一个 interval，末实例才停）。 */
      function startGatesWatch() {
        gatesWatchCount += 1
        if (gatesTimer !== null) return
        refreshGates(true)
        gatesTimer = trackTimer(
          setInterval(function () {
            refreshGates(false)
          }, POLL_MS),
        )
      }

      function stopGatesWatch() {
        if (gatesWatchCount > 0) gatesWatchCount -= 1
        if (gatesWatchCount > 0) return
        gatesWatchCount = 0
        if (gatesTimer !== null) {
          try {
            clearInterval(gatesTimer)
          } catch (error) {
            /* already gone */
          }
          gatesTimer = null
        }
      }

      function refreshList() {
        return withAbort(function (signal) {
          return jsonGet(ROUTE_BASE + '/runs?limit=' + RUN_LIMIT, signal).then(
            function (body) {
              store.set({
                runs: Array.isArray(body && body.runs) ? body.runs : [],
                storageRoot: body && typeof body.storageRoot === 'string' ? body.storageRoot : null,
                updatedAt: body && typeof body.updatedAt === 'string' ? body.updatedAt : null,
                total: body && typeof body.total === 'number' ? body.total : null,
                listError: null,
                listLoading: false,
              })
              return body
            },
            function (error) {
              reportError('listError', error)
              store.set({ listLoading: false })
              throw error
            },
          )
        })
      }

      function refreshDetail() {
        var runId = store.get().selectedRunId
        if (!runId) return Promise.resolve(null)
        return withAbort(function (signal) {
          return jsonGet(runPath(runId), signal).then(
            function (body) {
              store.set({ detail: body, detailError: null, detailLoading: false })
              return body
            },
            function (error) {
              reportError('detailError', error)
              store.set({ detailLoading: false })
              return null
            },
          )
        })
      }

      function refreshEvents() {
        var state = store.get()
        var runId = state.selectedRunId
        if (!runId) return Promise.resolve(null)
        var since = typeof state.lastSeq === 'number' ? state.lastSeq : 0
        return withAbort(function (signal) {
          return jsonGet(eventsPath(runId, since), signal).then(
            function (body) {
              var current = store.get()
              var incoming = Array.isArray(body && body.events) ? body.events : []
              var merged = since > 0 ? current.events.concat(incoming) : incoming
              if (merged.length > EVENT_BUFFER_MAX) merged = merged.slice(merged.length - EVENT_BUFFER_MAX)
              var lastSeq =
                typeof (body && body.lastSeq) === 'number'
                  ? body.lastSeq
                  : merged.length > 0
                    ? merged[merged.length - 1].seq
                    : since
              store.set({
                events: merged,
                lastSeq: lastSeq,
                eventsRedacted: !!(body && body.redacted),
                eventsError: null,
                eventsLoading: false,
              })
              return body
            },
            function (error) {
              reportError('eventsError', error)
              store.set({ eventsLoading: false })
              return null
            },
          )
        })
      }

      function refreshAll(force) {
        if (inflight && force !== true) return Promise.resolve(null)
        inflight = true
        ticks += 1
        var detailDue = ticks % 2 === 0 || force === true
        // 待办与 run 列表相互独立：gates 失败只记 gatesError，不影响 run 列表语义。
        refreshGates(force === true)
        // URE T-U14a（P0）：通知区复用同一轮询节拍（POLL_MS；失败只记 noticesError，互不影响）。
        refreshNotices(force === true)
        return refreshList()
          .then(function () {
            if (store.get().selectedRunId && detailDue) {
              return Promise.all([refreshDetail(), refreshEvents()])
            }
            return null
          })
          .catch(function () {
            /* list errors are surfaced through listError */
          })
          .then(function () {
            inflight = false
          })
      }

      function start() {
        if (pollTimer !== null) return
        store.set({ listLoading: store.get().runs.length === 0 })
        pollTimer = trackTimer(
          setInterval(function () {
            refreshAll(false)
          }, POLL_MS),
        )
        refreshAll(true)
      }

      function stop() {
        if (pollTimer !== null) {
          try {
            clearInterval(pollTimer)
          } catch (error) {
            /* already gone */
          }
          pollTimer = null
        }
        abortAll()
      }

      function select(runId) {
        store.set({
          selectedRunId: runId,
          detail: null,
          detailError: null,
          detailLoading: true,
          events: [],
          lastSeq: 0,
          eventsRedacted: false,
          eventsError: null,
        })
        refreshDetail()
        refreshEvents()
      }

      function dispose() {
        stop()
        gatesWatchCount = 0
        if (gatesTimer !== null) {
          try {
            clearInterval(gatesTimer)
          } catch (error) {
            /* already gone */
          }
          gatesTimer = null
        }
        for (var index = 0; index < localTimers.length; index += 1) {
          try {
            clearTimeout(localTimers[index])
          } catch (error) {
            /* already gone */
          }
        }
        localTimers = []
      }

      function schedule(callback, delayMs) {
        var id = trackTimer(
          setTimeout(function () {
            callback()
          }, delayMs),
        )
        localTimers.push(id)
        return id
      }

      return {
        start: start,
        stop: stop,
        select: select,
        refreshAll: refreshAll,
        refreshGates: refreshGates,
        refreshNotices: refreshNotices,
        decideGate: decideGate,
        startGatesWatch: startGatesWatch,
        stopGatesWatch: stopGatesWatch,
        dispose: dispose,
        schedule: schedule,
      }
    }

    // ------------------------------------------------------------- stylesheet

    function createStyles() {
      return {
        pill: {
          display: 'inline-flex',
          alignItems: 'center',
          gap: '6px',
          height: '26px',
          padding: '0 10px',
          borderRadius: '999px',
          border: '1px solid ' + tv(TOKENS.borderL1),
          background: tv(TOKENS.bgLayer1),
          color: tv(TOKENS.labelPrimary),
          font: '600 12px system-ui, -apple-system, Segoe UI, sans-serif',
          cursor: 'pointer',
          whiteSpace: 'nowrap',
        },
        pillActive: {
          display: 'inline-flex',
          alignItems: 'center',
          gap: '6px',
          height: '26px',
          padding: '0 10px',
          borderRadius: '999px',
          border: '1px solid ' + tv(TOKENS.brand),
          background: tv(TOKENS.brand),
          color: tv(TOKENS.bgBase),
          font: '600 12px system-ui, -apple-system, Segoe UI, sans-serif',
          cursor: 'pointer',
          whiteSpace: 'nowrap',
        },
        dot: {
          width: '7px',
          height: '7px',
          borderRadius: '50%',
          background: tv(TOKENS.brand),
          display: 'inline-block',
        },
        overlay: {
          position: 'fixed',
          inset: '0',
          zIndex: '900',
          background: tv(TOKENS.bgOverlay),
          color: tv(TOKENS.labelPrimary),
          display: 'flex',
          flexDirection: 'column',
          fontFamily: 'system-ui, -apple-system, Segoe UI, sans-serif',
          fontSize: '12px',
          lineHeight: '1.5',
        },
        header: {
          display: 'flex',
          alignItems: 'center',
          justifyContent: 'space-between',
          gap: '12px',
          padding: '10px 16px',
          borderBottom: '1px solid ' + tv(TOKENS.borderL1),
          background: tv(TOKENS.bgLayer1),
        },
        headerTitle: {
          fontWeight: '600',
          fontSize: '13px',
          color: tv(TOKENS.labelPrimary),
        },
        headerActions: {
          display: 'flex',
          alignItems: 'center',
          gap: '8px',
        },
        dim: {
          color: tv(TOKENS.labelSecondary),
        },
        mono: {
          fontFamily: 'ui-monospace, SFMono-Regular, Consolas, monospace',
          fontSize: '11px',
          color: tv(TOKENS.labelPrimary),
        },
        codeText: {
          fontFamily: 'ui-monospace, SFMono-Regular, Consolas, monospace',
          fontSize: '11px',
          color: tv(TOKENS.labelPrimary),
          userSelect: 'text',
        },
        button: {
          height: '24px',
          padding: '0 10px',
          borderRadius: '6px',
          border: '1px solid ' + tv(TOKENS.borderL1),
          background: tv(TOKENS.bgBase),
          color: tv(TOKENS.labelPrimary),
          font: '500 12px system-ui, sans-serif',
          cursor: 'pointer',
        },
        linkButton: {
          height: '20px',
          padding: '0 6px',
          borderRadius: '5px',
          border: '1px solid ' + tv(TOKENS.borderL2),
          background: tv(TOKENS.bgBase),
          color: tv(TOKENS.brand),
          font: '500 11px system-ui, sans-serif',
          cursor: 'pointer',
        },
        // M1/T12-fix-2（2026-11-11 用户反馈）：右侧栏页面布局（替代全屏 overlay）。
        page: {
          position: 'relative',
          display: 'flex',
          flexDirection: 'column',
          height: '100%',
          width: '100%',
          minHeight: '0',
          color: tv(TOKENS.labelPrimary),
          background: tv(TOKENS.bgBase),
          fontFamily: 'system-ui, -apple-system, Segoe UI, sans-serif',
          fontSize: '12px',
          lineHeight: '1.5',
        },
        pageHeader: {
          display: 'flex',
          alignItems: 'center',
          justifyContent: 'space-between',
          gap: '8px',
          padding: '8px 10px',
          borderBottom: '1px solid ' + tv(TOKENS.borderL1),
          background: tv(TOKENS.bgLayer1),
          flex: '0 0 auto',
        },
        pageBody: {
          flex: '1 1 auto',
          display: 'flex',
          flexDirection: 'row',
          alignItems: 'stretch',
          minHeight: '0',
        },
        pageList: {
          flex: '0 0 36%',
          minWidth: '150px',
          maxWidth: '320px',
          overflowY: 'auto',
          padding: '8px',
          display: 'flex',
          flexDirection: 'column',
          gap: '6px',
          borderRight: '1px solid ' + tv(TOKENS.borderL1),
        },
        pageDetail: {
          flex: '1 1 auto',
          minWidth: '0',
          minHeight: '0',
          overflowY: 'auto',
          padding: '8px 10px',
          display: 'flex',
          flexDirection: 'column',
          gap: '8px',
        },
        graphWrap: {
          border: '1px solid ' + tv(TOKENS.borderL1),
          borderRadius: '8px',
          background: tv(TOKENS.bgLayer1),
          padding: '6px',
          overflow: 'auto',
          maxWidth: '100%',
        },
        graphToolbar: {
          display: 'flex',
          alignItems: 'center',
          gap: '6px',
          flexWrap: 'wrap',
          margin: '2px 0 4px',
          color: tv(TOKENS.labelSecondary),
          fontSize: '11px',
        },
        graphBtn: {
          appearance: 'none',
          cursor: 'pointer',
          padding: '2px 8px',
          borderRadius: '6px',
          border: '1px solid ' + tv(TOKENS.borderL1),
          background: tv(TOKENS.bgLayer2),
          color: tv(TOKENS.labelPrimary),
          fontSize: '11px',
          lineHeight: '18px',
        },
        graphViewport: {
          position: 'relative',
          border: '1px solid ' + tv(TOKENS.borderL1),
          borderRadius: '8px',
          background: tv(TOKENS.bgLayer1),
          overflow: 'auto',
          maxWidth: '100%',
          maxHeight: '520px',
          cursor: 'grab',
          touchAction: 'none',
        },
        graphLegend: {
          display: 'flex',
          gap: '10px',
          flexWrap: 'wrap',
          margin: '2px 0 6px',
          color: tv(TOKENS.labelSecondary),
          fontSize: '11px',
        },
        pageFooter: {
          flex: '0 0 auto',
          padding: '4px 10px 6px',
          color: tv(TOKENS.labelSecondary),
          fontSize: '11px',
          borderTop: '1px solid ' + tv(TOKENS.borderL1),
        },
        // M1.1（D19）：待办 badge / 右栏待办区 / 面板内决策模态（只用 14 个 live token）。
        pendingBadge: {
          display: 'inline-block',
          padding: '0 5px',
          borderRadius: '999px',
          border: '1px solid ' + tv(TOKENS.warn),
          background: tv(TOKENS.bgLayer2),
          color: tv(TOKENS.warn),
          fontWeight: '600',
          fontSize: '11px',
          lineHeight: '16px',
          whiteSpace: 'nowrap',
        },
        pendingSection: {
          // 2026-11-16：待办区不得被下方 run 列表压缩（flex-shrink=0）——压缩时卡片被切、
          // 必须拖动才能看全，真机反馈；多待办时在 60% 高度上限内滚动。
          flex: '0 0 auto',
          maxHeight: '60%',
          overflowY: 'auto',
          display: 'flex',
          flexDirection: 'column',
          gap: '6px',
          padding: '8px 10px',
          borderBottom: '1px solid ' + tv(TOKENS.borderL1),
          background: tv(TOKENS.bgLayer1),
        },
        pendingHeader: {
          display: 'flex',
          alignItems: 'baseline',
          justifyContent: 'space-between',
          gap: '8px',
        },
        pendingTitle: {
          fontWeight: '600',
          fontSize: '12px',
          color: tv(TOKENS.labelPrimary),
        },
        pendingList: {
          display: 'flex',
          flexDirection: 'column',
          gap: '6px',
        },
        pendingCard: {
          display: 'block',
          width: '100%',
          textAlign: 'left',
          padding: '6px 8px',
          borderRadius: '8px',
          border: '1px solid ' + tv(TOKENS.warn),
          background: tv(TOKENS.bgLayer2),
          color: tv(TOKENS.labelPrimary),
          cursor: 'pointer',
        },
        pendingCardTop: {
          display: 'flex',
          alignItems: 'baseline',
          justifyContent: 'space-between',
          gap: '8px',
        },
        pendingPrompt: {
          fontWeight: '600',
          fontSize: '12px',
          wordBreak: 'break-all',
        },
        pendingMeta: {
          marginTop: '2px',
          color: tv(TOKENS.labelSecondary),
          fontSize: '11px',
          wordBreak: 'break-all',
        },
        // URE T-U14a（P0）：通知区只读列表（只用 14 个 live token；卡片无指针语义——纯 div）。
        noticeSection: {
          flex: '0 0 auto',
          maxHeight: '40%',
          overflowY: 'auto',
          display: 'flex',
          flexDirection: 'column',
          gap: '6px',
          padding: '8px 10px',
          borderBottom: '1px solid ' + tv(TOKENS.borderL1),
          background: tv(TOKENS.bgLayer1),
        },
        noticeHeader: {
          display: 'flex',
          alignItems: 'baseline',
          justifyContent: 'space-between',
          gap: '8px',
        },
        noticeTitle: {
          fontWeight: '600',
          fontSize: '12px',
          color: tv(TOKENS.labelPrimary),
          wordBreak: 'break-all',
        },
        noticeList: {
          display: 'flex',
          flexDirection: 'column',
          gap: '6px',
        },
        noticeCard: {
          padding: '6px 8px',
          borderRadius: '8px',
          border: '1px solid ' + tv(TOKENS.borderL2),
          background: tv(TOKENS.bgLayer2),
          color: tv(TOKENS.labelPrimary),
        },
        noticeCardTop: {
          display: 'flex',
          alignItems: 'baseline',
          justifyContent: 'space-between',
          gap: '8px',
        },
        noticeBody: {
          marginTop: '2px',
          fontSize: '12px',
          wordBreak: 'break-all',
          whiteSpace: 'pre-wrap',
        },
        noticeMeta: {
          marginTop: '2px',
          color: tv(TOKENS.labelSecondary),
          fontSize: '11px',
          wordBreak: 'break-all',
        },
        noticeBadge: {
          display: 'inline-block',
          padding: '0 5px',
          borderRadius: '999px',
          border: '1px solid ' + tv(TOKENS.borderL2),
          background: tv(TOKENS.bgLayer1),
          color: tv(TOKENS.labelSecondary),
          fontSize: '11px',
          lineHeight: '16px',
          whiteSpace: 'nowrap',
        },
        noticeHint: {
          marginTop: '2px',
          color: tv(TOKENS.labelSecondary),
          fontSize: '11px',
          wordBreak: 'break-all',
        },
        modalMask: {
          position: 'absolute',
          inset: '0',
          zIndex: '30',
          background: tv(TOKENS.bgOverlay),
          display: 'flex',
          alignItems: 'stretch',
          justifyContent: 'center',
          padding: '8px',
        },
        modalCard: {
          flex: '0 1 560px',
          maxWidth: '100%',
          maxHeight: '100%',
          overflowY: 'auto',
          display: 'flex',
          flexDirection: 'column',
          gap: '8px',
          padding: '10px 12px',
          borderRadius: '10px',
          border: '1px solid ' + tv(TOKENS.borderL1),
          background: tv(TOKENS.bgBase),
          color: tv(TOKENS.labelPrimary),
        },
        modalHeader: {
          display: 'flex',
          alignItems: 'center',
          justifyContent: 'space-between',
          gap: '8px',
        },
        modalTitle: {
          fontWeight: '600',
          fontSize: '13px',
          color: tv(TOKENS.labelPrimary),
        },
        modalSectionLabel: {
          fontWeight: '600',
          fontSize: '12px',
          color: tv(TOKENS.labelSecondary),
        },
        modalPrompt: {
          margin: '0',
          padding: '6px 8px',
          borderRadius: '6px',
          background: tv(TOKENS.bgLayer1),
          border: '1px solid ' + tv(TOKENS.borderL2),
          color: tv(TOKENS.labelPrimary),
          fontFamily: 'ui-monospace, SFMono-Regular, Consolas, monospace',
          fontSize: '11px',
          whiteSpace: 'pre-wrap',
          wordBreak: 'break-all',
          maxHeight: '160px',
          overflowY: 'auto',
        },
        choiceRow: {
          display: 'flex',
          alignItems: 'center',
          gap: '8px',
          flexWrap: 'wrap',
        },
        choiceButton: {
          height: '26px',
          padding: '0 12px',
          borderRadius: '6px',
          border: '1px solid ' + tv(TOKENS.brand),
          background: tv(TOKENS.bgLayer2),
          color: tv(TOKENS.brand),
          font: '600 12px system-ui, sans-serif',
          cursor: 'pointer',
        },
        choiceButtonDisabled: {
          height: '26px',
          padding: '0 12px',
          borderRadius: '6px',
          border: '1px solid ' + tv(TOKENS.borderL2),
          background: tv(TOKENS.bgLayer1),
          color: tv(TOKENS.labelSecondary),
          font: '600 12px system-ui, sans-serif',
          cursor: 'default',
        },
        textarea: {
          width: '100%',
          minHeight: '48px',
          resize: 'vertical',
          boxSizing: 'border-box',
          padding: '4px 6px',
          borderRadius: '6px',
          border: '1px solid ' + tv(TOKENS.borderL2),
          background: tv(TOKENS.bgBase),
          color: tv(TOKENS.labelPrimary),
          font: '12px system-ui, sans-serif',
        },
        input: {
          flex: '1 1 auto',
          minWidth: '0',
          height: '24px',
          boxSizing: 'border-box',
          padding: '0 6px',
          borderRadius: '6px',
          border: '1px solid ' + tv(TOKENS.borderL2),
          background: tv(TOKENS.bgBase),
          color: tv(TOKENS.labelPrimary),
          font: '12px system-ui, sans-serif',
        },
        amendRow: {
          display: 'flex',
          alignItems: 'center',
          gap: '8px',
        },
        amendLabel: {
          flex: '0 0 40%',
          maxWidth: '240px',
          overflow: 'hidden',
          textOverflow: 'ellipsis',
          whiteSpace: 'nowrap',
          color: tv(TOKENS.labelSecondary),
          fontFamily: 'ui-monospace, SFMono-Regular, Consolas, monospace',
          fontSize: '11px',
        },
        formError: {
          color: tv(TOKENS.error),
          fontSize: '11px',
          wordBreak: 'break-all',
        },
        hintLine: {
          color: tv(TOKENS.labelSecondary),
          fontSize: '11px',
          lineHeight: '1.6',
          wordBreak: 'break-all',
        },
        warnLine: {
          color: tv(TOKENS.warn),
          fontSize: '11px',
          lineHeight: '1.6',
          wordBreak: 'break-all',
        },
        buttonDisabled: {
          height: '24px',
          padding: '0 10px',
          borderRadius: '6px',
          border: '1px solid ' + tv(TOKENS.borderL2),
          background: tv(TOKENS.bgLayer1),
          color: tv(TOKENS.labelSecondary),
          font: '500 12px system-ui, sans-serif',
          cursor: 'default',
        },
        body: {
          flex: '1',
          display: 'flex',
          gap: '12px',
          padding: '12px 16px 16px',
          minHeight: '0',
        },
        listPane: {
          width: '320px',
          flex: '0 0 320px',
          display: 'flex',
          flexDirection: 'column',
          gap: '6px',
          overflowY: 'auto',
          borderRight: '1px solid ' + tv(TOKENS.borderL1),
          paddingRight: '12px',
        },
        detailPane: {
          flex: '1',
          minWidth: '0',
          overflowY: 'auto',
          display: 'flex',
          flexDirection: 'column',
          gap: '10px',
        },
        runItem: {
          display: 'block',
          width: '100%',
          textAlign: 'left',
          padding: '8px 10px',
          borderRadius: '8px',
          border: '1px solid ' + tv(TOKENS.borderL1),
          background: tv(TOKENS.bgLayer1),
          color: tv(TOKENS.labelPrimary),
          cursor: 'pointer',
        },
        runItemActive: {
          display: 'block',
          width: '100%',
          textAlign: 'left',
          padding: '8px 10px',
          borderRadius: '8px',
          border: '1px solid ' + tv(TOKENS.brand),
          background: tv(TOKENS.bgLayer2),
          color: tv(TOKENS.labelPrimary),
          cursor: 'pointer',
        },
        runItemTop: {
          display: 'flex',
          alignItems: 'center',
          justifyContent: 'space-between',
          gap: '8px',
        },
        runItemMeta: {
          marginTop: '4px',
          color: tv(TOKENS.labelSecondary),
          fontSize: '11px',
          wordBreak: 'break-all',
        },
        section: {
          border: '1px solid ' + tv(TOKENS.borderL1),
          borderRadius: '8px',
          background: tv(TOKENS.bgLayer1),
          padding: '8px 10px',
        },
        sectionTitle: {
          fontWeight: '600',
          fontSize: '12px',
          marginBottom: '6px',
          color: tv(TOKENS.labelPrimary),
        },
        fieldGrid: {
          display: 'grid',
          gridTemplateColumns: 'repeat(auto-fill, minmax(260px, 1fr))',
          gap: '4px 16px',
        },
        field: {
          display: 'flex',
          gap: '8px',
          alignItems: 'baseline',
          minWidth: '0',
        },
        fieldLabel: {
          color: tv(TOKENS.labelSecondary),
          flex: '0 0 auto',
          minWidth: '84px',
        },
        fieldValue: {
          color: tv(TOKENS.labelPrimary),
          wordBreak: 'break-all',
          minWidth: '0',
        },
        nodeRow: {
          borderTop: '1px solid ' + tv(TOKENS.borderL2),
          paddingTop: '6px',
          marginTop: '6px',
          display: 'flex',
          flexDirection: 'column',
          gap: '3px',
        },
        nodeHead: {
          display: 'flex',
          alignItems: 'center',
          gap: '8px',
          flexWrap: 'wrap',
        },
        nodeMeta: {
          color: tv(TOKENS.labelSecondary),
          fontSize: '11px',
          wordBreak: 'break-all',
        },
        inlineActions: {
          display: 'inline-flex',
          alignItems: 'center',
          gap: '6px',
          marginLeft: '4px',
        },
        pre: {
          margin: '2px 0 0',
          padding: '6px 8px',
          borderRadius: '6px',
          background: tv(TOKENS.bgBase),
          border: '1px solid ' + tv(TOKENS.borderL2),
          color: tv(TOKENS.labelPrimary),
          fontFamily: 'ui-monospace, SFMono-Regular, Consolas, monospace',
          fontSize: '11px',
          whiteSpace: 'pre-wrap',
          wordBreak: 'break-all',
          maxHeight: '180px',
          overflowY: 'auto',
        },
        eventRow: {
          borderTop: '1px solid ' + tv(TOKENS.borderL2),
          padding: '5px 0',
          wordBreak: 'break-all',
        },
        eventType: {
          color: tv(TOKENS.brand),
          fontFamily: 'ui-monospace, SFMono-Regular, Consolas, monospace',
        },
        eventPayload: {
          color: tv(TOKENS.labelSecondary),
          fontFamily: 'ui-monospace, SFMono-Regular, Consolas, monospace',
          fontSize: '11px',
          whiteSpace: 'pre-wrap',
          wordBreak: 'break-all',
        },
        banner: {
          padding: '6px 10px',
          borderRadius: '6px',
          border: '1px solid ' + tv(TOKENS.error),
        },
        footer: {
          padding: '6px 16px 10px',
          color: tv(TOKENS.labelSecondary),
          fontSize: '11px',
        },
        empty: {
          padding: '12px',
          color: tv(TOKENS.labelSecondary),
          border: '1px dashed ' + tv(TOKENS.borderL2),
          borderRadius: '8px',
        },
        boundary: {
          color: tv(TOKENS.error),
          font: '500 12px system-ui, sans-serif',
        },
      }
    }

    // --------------------------------------------------------------- runtime

    function createRuntime(React, ctx) {
      var h = React.createElement
      var store = createStore({
        open: false,
        runs: [],
        total: null,
        storageRoot: null,
        updatedAt: null,
        listError: null,
        listLoading: false,
        selectedRunId: null,
        detail: null,
        detailError: null,
        detailLoading: false,
        events: [],
        lastSeq: 0,
        eventsRedacted: false,
        eventsError: null,
        eventsLoading: false,
        // M1.1（D19）：待办列表 + 决策提交态（channel==='disabled' 时隐藏待办 UI）。
        gates: [],
        gatesError: null,
        gatesLoading: false,
        gatesUpdatedAt: null,
        gatesChannel: null,
        csrfToken: null,
        decideState: {},
        // URE T-U14a（P0）：通知区只读列表（GET /flow-panel/gate-center/items；只读，无提交语义）。
        notices: [],
        noticesError: null,
        noticesErrorStatus: null,
        noticesLoading: false,
        noticesUpdatedAt: null,
        noticesCount: null,
      })
      var controller = createController(store)
      var styles = createStyles()

      function useStore() {
        if (typeof React.useSyncExternalStore === 'function') {
          return React.useSyncExternalStore(store.subscribe, store.get, store.get)
        }
        var pair = React.useState(store.get())
        React.useEffect(function () {
          return store.subscribe(function () {
            pair[1](store.get())
          })
        }, [])
        return pair[0]
      }

      function statusTone(status) {
        if (status === 'succeeded') return tv(TOKENS.success)
        if (status === 'failed' || status === 'corrupted' || status === 'unverified' || status === 'unverified-tail' || status === 'stale') {
          return tv(TOKENS.error)
        }
        if (status === 'running' || status === 'suspended' || status === 'interrupted') return tv(TOKENS.warn)
        return tv(TOKENS.labelSecondary)
      }

      /** 节点类型语义色（卡片左侧色条；参考 ThoughtDAG 的"类型色条"思路，纯 token 映射）。 */
      function typeColor(type) {
        if (type === 'session') return tv(TOKENS.brand)
        if (type === 'condition' || type === 'judge') return tv(TOKENS.warn)
        if (type === 'human_gate') return tv(TOKENS.error)
        if (type === 'join') return tv(TOKENS.success)
        if (type === 'code') return tv(TOKENS.labelSecondary)
        return tv(TOKENS.borderL2)
      }

      function badgeStyle(status) {
        return {
          display: 'inline-block',
          padding: '0 6px',
          borderRadius: '999px',
          border: '1px solid ' + statusTone(status),
          color: statusTone(status),
          fontSize: '11px',
          lineHeight: '16px',
          whiteSpace: 'nowrap',
        }
      }

      function Badge(props) {
        return h('span', { style: badgeStyle(props.status) }, textOf(props.status))
      }

      function Field(props) {
        return h(
          'div',
          { style: styles.field },
          h('span', { style: styles.fieldLabel }, props.label),
          h('span', { style: props.mono === true ? styles.mono : styles.fieldValue }, textOf(props.value)),
        )
      }

      /** 决策失败里这些 code 不是"崩溃"：待办已裁决/已过期/凭据过期 → 提示并刷新，不报红色错误。 */
      var INFO_DECIDE_CODES = {
        E_GATE_ALREADY_DECIDED: true,
        E_GATE_EXPIRED: true,
        E_GATE_NOT_PENDING: true,
        E_GATE_NOT_FOUND: true,
        E_PUI_UNAUTHORIZED: true,
        E_PUI_CSRF_INVALID: true,
      }

      /** 决策文案（闭环只认 approve/reject/amend；其它 choices 原样显示）。 */
      var DECISION_LABELS = { approve: '通过', reject: '拒绝', amend: '修正变量' }

      function decisionLabel(decision) {
        return typeof DECISION_LABELS[decision] === 'string'
          ? DECISION_LABELS[decision] + '（' + decision + '）'
          : String(decision)
      }

      /** M1.1：超时/拒绝后果文案（直译 host 的 timeoutHint，不推断策略）。 */
      function timeoutHintLines(gate) {
        var hint = gate && gate.timeoutHint && typeof gate.timeoutHint === 'object' ? gate.timeoutHint : {}
        var lines = []
        if (hint.onTimeout === 'fail') lines.push('超时后 run 失败（E_GATE_TIMEOUT）')
        else if (hint.onTimeout === 'approve') lines.push('超时后自动放行')
        else lines.push('超时后走回退分支或失败')
        if (typeof hint.onRejectTo === 'string' && hint.onRejectTo !== '') {
          lines.push('拒绝后回退到 ' + hint.onRejectTo)
        } else {
          lines.push('拒绝后 run FAILED')
        }
        if (hint.sideEffects === true) {
          lines.push('注意：该门禁声明有副作用（sideEffects=true），请确认后再决策。')
        }
        return lines
      }

      /**
       * 上游输出预览：仅当 store 已加载「同一 run」的详情时，取最后一个 succeeded 节点的
       * output 文本（≤400 字符纯文本）；否则返回 null 由调用方显示降级文案。
       */
      function gatePreview(state, gate) {
        if (!gate || typeof gate.runId !== 'string') return null
        if (state.selectedRunId !== gate.runId || state.detail === null) return null
        var nodes = Array.isArray(state.detail.nodes) ? state.detail.nodes : []
        for (var index = nodes.length - 1; index >= 0; index -= 1) {
          var node = nodes[index]
          if (!node || node.status !== 'succeeded') continue
          if (typeof node.outputPreview !== 'string' || node.outputPreview === '') continue
          var text =
            node.outputPreview.length > 400 ? node.outputPreview.slice(0, 400) + '…' : node.outputPreview
          return { nodeId: node.id, text: text }
        }
        return null
      }

      function SessionCell(props) {
        var pair = React.useState('')
        var hint = pair[0]
        function onCopy() {
          copyText(props.sessionId).then(function (ok) {
            pair[1](ok ? '已复制' : '复制失败')
            controller.schedule(function () {
              pair[1]('')
            }, 1500)
          })
        }
        return h(
          'span',
          { style: styles.inlineActions },
          h('code', { style: styles.codeText }, String(props.sessionId)),
          h('button', { type: 'button', style: styles.linkButton, onClick: onCopy, title: '复制 sessionId' }, hint || '复制'),
        )
      }

      function NodeRow(node) {
        var sessionPart =
          node.sessionId === null || node.sessionId === undefined
            ? '—'
            : h(SessionCell, { sessionId: node.sessionId })
        return h(
          'div',
          { key: node.id, style: styles.nodeRow },
          h(
            'div',
            { style: styles.nodeHead },
            h('span', { style: styles.mono }, node.id),
            h(Badge, { status: node.status }),
            h(
              'span',
              { style: styles.dim },
              textOf(node.type) +
                (typeof node.attempts === 'number' && node.attempts > 1 ? ' · attempt ' + node.attempts : '') +
                (typeof node.durationMs === 'number' ? ' · ' + formatMs(node.durationMs) : ''),
            ),
          ),
          h(
            'div',
            { style: styles.nodeMeta },
            'error=' + textOf(node.errorCode) + (node.errorMessage ? ' · ' + node.errorMessage : '') + ' · 会话 ',
            sessionPart,
          ),
          typeof node.outputPreview === 'string' ? h('pre', { style: styles.pre }, node.outputPreview) : null,
        )
      }

      /** URE T-U14b（阶段 1）：dag run 节点树组件——只负责展开态（React.useState）并调用纯函数 nodeTreeView。 */
      function NodeTree(props) {
        var run = props.run
        // 展开态按 runId 持有：runId 变化（切换 run）即重置——上一条 run 的展开态不带到下一条。
        var pair = React.useState({ runId: null, expanded: [] })
        var state = pair[0]
        var setState = pair[1]
        var expanded = state.runId === run.runId ? state.expanded : []
        function onToggle(nodeId) {
          // 复核 F-02：函数式更新——在 prev 上取 base，避免同批多次点击读到过期闭包互相覆盖。
          setState(function (prev) {
            var base = prev.runId === run.runId && Array.isArray(prev.expanded) ? prev.expanded : []
            var next = base.slice()
            var index = next.indexOf(nodeId)
            if (index >= 0) next.splice(index, 1)
            else next.push(nodeId)
            return { runId: run.runId, expanded: next }
          })
        }
        return nodeTreeView(run, expanded, h, styles, Badge, onToggle)
      }

      function EventRow(event) {
        return h(
          'div',
          { key: 'event-' + event.seq, style: styles.eventRow },
          h('span', { style: styles.mono }, '#' + textOf(event.seq)),
          ' ',
          h('span', { style: styles.eventType }, event.type),
          event.nodeId ? ' ' + event.nodeId : '',
          event.ts ? h('span', { style: styles.dim }, ' · ' + formatTs(event.ts)) : null,
          h('div', { style: styles.eventPayload }, event.payloadPreview || ''),
        )
      }

      function RunList(props) {
        var state = props.state
        if (state.listLoading && state.runs.length === 0) return h('div', { style: styles.empty }, '加载 run 列表…')
        if (state.listError !== null) return h('div', { style: styles.empty }, '列表不可用：' + state.listError)
        if (state.runs.length === 0) {
          return h(
            'div',
            { style: styles.empty },
            '没有 run' + (state.storageRoot ? '（存储根：' + state.storageRoot + '）' : '') + '。',
          )
        }
        var items = state.runs.map(function (run) {
          var active = run.runId === state.selectedRunId
          var integrity = run.integrity && run.integrity.state ? run.integrity.state : 'unknown'
          return h(
            'button',
            {
              key: run.runId,
              type: 'button',
              style: active ? styles.runItemActive : styles.runItem,
              onClick: function () {
                controller.select(run.runId)
              },
            },
            h(
              'div',
              { style: styles.runItemTop },
              h('span', { style: styles.mono }, run.runId),
              h(Badge, { status: run.status }),
            ),
            h(
              'div',
              { style: styles.runItemMeta },
              textOf(run.flowName || run.flowId) +
                ' · integrity=' + integrity +
                (run.errorCode ? ' · ' + run.errorCode : '') +
                (run.trusted === false ? ' · 未校验' : '') +
                (run.engineFace === 'dag' ? ' · dag' : ''),
            ),
          )
        })
        return h('div', { style: { display: 'flex', flexDirection: 'column', gap: '6px' } }, items)
      }

      // --------------------------------------------------- 只读流程图（M1 增量）
      // 2026-11-11 视觉升级（参考 ThoughtDAG 的卡片/边路由语义缩放思路，零构建单文件实现）：
      //  - 卡片节点：类型色条 + 状态色边框 + 尝试/耗时/错误码（LOD 分级显示）
      //  - 边路由：碰撞避让贝塞尔（同源多出边按扇出分散控制点）+ join 入边顺序号
      //  - 视图：滚轮（Ctrl/⌘+滚轮）缩放、拖拽平移、适应/放大/缩小按钮；线宽按 1/zoom 补偿
      //  - 状态口径不变：已走边 = 品牌色实线 + 实心箭头；未走边 = 灰色虚线 + 空心箭头
      var NODE_TYPE_LABELS = {
        start: '起点',
        end: '终点',
        session: '会话',
        condition: '条件',
        join: '汇聚',
        code: '代码',
        judge: '判定',
        human_gate: '人工门禁',
        loop: '循环',
        supervisor: '监督',
      }
      var NODE_STATUS_LABELS = {
        succeeded: '成功',
        failed: '失败',
        skipped: '跳过',
        running: '运行中',
        pending: '待执行',
        waiting: '等待审批',
        cancelled: '已取消',
        suspended: '已挂起',
        interrupted: '已中断',
      }
      function nodeTypeLabel(type) {
        return NODE_TYPE_LABELS[type] || String(type || '?')
      }
      function nodeStatusLabel(status) {
        return NODE_STATUS_LABELS[status] || String(status || '?')
      }

      /** 分层布局：沿边最长路径松弛（环保护），同层按节点顺序排行。 */
      function flowLayout(nodes, edges) {
        var byId = {}
        var index
        for (index = 0; index < nodes.length; index += 1) byId[nodes[index].id] = nodes[index]
        var level = {}
        for (index = 0; index < nodes.length; index += 1) level[nodes[index].id] = 0
        var realEdges = []
        for (index = 0; index < edges.length; index += 1) {
          var candidate = edges[index]
          if (byId[candidate.from] !== undefined && byId[candidate.to] !== undefined) realEdges.push(candidate)
        }
        var guard = nodes.length + 2
        for (var pass = 0; pass < guard; pass += 1) {
          var changed = false
          for (index = 0; index < realEdges.length; index += 1) {
            var edge = realEdges[index]
            var next = (level[edge.from] || 0) + 1
            if (next > (level[edge.to] || 0) && next <= nodes.length) {
              level[edge.to] = next
              changed = true
            }
          }
          if (!changed) break
        }
        var columns = {}
        for (index = 0; index < nodes.length; index += 1) {
          var node = nodes[index]
          var depth = level[node.id] || 0
          if (columns[depth] === undefined) columns[depth] = []
          columns[depth].push(node)
        }
        var maxLevel = 0
        for (var depthKey in columns) {
          if (Number(depthKey) > maxLevel) maxLevel = Number(depthKey)
        }
        return { byId: byId, edges: realEdges, columns: columns, maxLevel: maxLevel }
      }

      /** 三次贝塞尔在 t=0.5 的点（用于 join 入边顺序号标注）。 */
      function bezierMidpoint(p0, p1, p2, p3) {
        var x = (p0.x + 3 * p1.x + 3 * p2.x + p3.x) / 8
        var y = (p0.y + 3 * p1.y + 3 * p2.y + p3.y) / 8
        return { x: x, y: y }
      }

      /** 只读流程图（卡片式 + 语义缩放 + 交互平移缩放）。 */
      function FlowGraph(props) {
        var run = props.run
        var nodes = Array.isArray(run.nodes) ? run.nodes : []
        var edges = Array.isArray(run.edges) ? run.edges : []
        var zoomState = React.useState(1)
        var zoom = zoomState[0]
        var setZoom = zoomState[1]
        var wrapRef = React.useRef(null)
        var dragRef = React.useRef(null)
        if (nodes.length === 0) return null

        var BOX_W = 168
        var BOX_H = 56
        var COL_GAP = 76
        var ROW_GAP = 18
        var PAD = 12
        var layout = flowLayout(nodes, edges)
        var positions = {}
        var maxRows = 1
        for (var columnKey in layout.columns) {
          var column = layout.columns[columnKey]
          if (column.length > maxRows) maxRows = column.length
          for (var row = 0; row < column.length; row += 1) {
            positions[column[row].id] = {
              x: PAD + Number(columnKey) * (BOX_W + COL_GAP),
              y: PAD + row * (BOX_H + ROW_GAP),
            }
          }
        }
        var graphW = PAD * 2 + (layout.maxLevel + 1) * BOX_W + layout.maxLevel * COL_GAP
        var graphH = PAD * 2 + maxRows * BOX_H + (maxRows - 1) * ROW_GAP

        // 扇出：同一源节点的多条出边在控制点上分散，避免重叠（碰撞避让的简化版）
        var fanCount = {}
        var fanSeen = {}
        for (var fanIndex = 0; fanIndex < layout.edges.length; fanIndex += 1) {
          var fanEdge = layout.edges[fanIndex]
          fanCount[fanEdge.from] = (fanCount[fanEdge.from] || 0) + 1
        }
        // join 入边顺序号（按 edges 声明顺序的 1-based 序号）
        var joinOrder = {}
        var joinSeen = {}
        for (var joinIndex = 0; joinIndex < layout.edges.length; joinIndex += 1) {
          var joinEdge = layout.edges[joinIndex]
          var targetNode = layout.byId[joinEdge.to]
          if (targetNode && targetNode.type === 'join') {
            joinSeen[joinEdge.to] = (joinSeen[joinEdge.to] || 0) + 1
            joinOrder[joinEdge.from + '->' + joinEdge.to] = joinSeen[joinEdge.to]
          }
        }

        var showLabels = zoom >= 0.5
        var showDetail = zoom >= 0.85
        var scaleComp = 1 / Math.max(zoom, 0.25)
        var children = []
        for (var edgeIndex = 0; edgeIndex < layout.edges.length; edgeIndex += 1) {
          var edge = layout.edges[edgeIndex]
          var from = positions[edge.from]
          var to = positions[edge.to]
          if (from === undefined || to === undefined) continue
          var fanTotal = fanCount[edge.from] || 1
          var fanOffset = (fanSeen[edge.from] = (fanSeen[edge.from] || 0) + 1) - 1
          var bend = fanTotal > 1 ? (fanOffset - (fanTotal - 1) / 2) * 14 : 0
          var x1 = from.x + BOX_W
          var y1 = from.y + BOX_H / 2
          var x2 = to.x
          var y2 = to.y + BOX_H / 2
          var forward = x2 > x1 + 8
          var c1x = forward ? x1 + Math.max(36, Math.min((x2 - x1) * 0.5, 160)) : x1 + 70
          var c2x = forward ? x2 - Math.max(36, Math.min((x2 - x1) * 0.5, 160)) : x2 - 70
          var c1y = y1 + bend
          var c2y = y2 + bend * 0.4
          var path = 'M' + x1 + ' ' + y1 + ' C' + c1x + ' ' + c1y + ' ' + c2x + ' ' + c2y + ' ' + (x2 - 8) + ' ' + y2
          children.push(
            h('path', {
              key: 'e-' + edge.from + '-' + edge.to,
              d: path,
              stroke: edge.selected ? tv(TOKENS.brand) : tv(TOKENS.labelSecondary),
              strokeWidth: (edge.selected ? 2.1 : 1.3) * scaleComp,
              strokeDasharray: edge.selected ? undefined : String(7 * scaleComp) + ' ' + String(5 * scaleComp),
              fill: 'none',
              markerEnd: 'url(#flow-panel-arrow' + (edge.selected ? '-on' : '-off') + ')',
              opacity: edge.selected ? 1 : 0.85,
            }),
          )
          var orderLabel = joinOrder[edge.from + '->' + edge.to]
          if (orderLabel !== undefined && showLabels) {
            var mid = bezierMidpoint({ x: x1, y: y1 }, { x: c1x, y: c1y }, { x: c2x, y: c2y }, { x: x2, y: y2 })
            children.push(
              h(
                'g',
                { key: 'eo-' + edge.from + '-' + edge.to },
                h('circle', { cx: mid.x, cy: mid.y, r: 9 * scaleComp, fill: tv(TOKENS.bgLayer1), stroke: tv(TOKENS.borderL2), strokeWidth: 1 * scaleComp }),
                h('text', {
                  x: mid.x,
                  y: mid.y + 3.5 * scaleComp,
                  textAnchor: 'middle',
                  style: { fill: tv(TOKENS.labelSecondary), fontSize: String(10 * scaleComp) + 'px', fontWeight: '600' },
                }, String(orderLabel)),
              ),
            )
          }
        }
        for (var nodeIndex = 0; nodeIndex < nodes.length; nodeIndex += 1) {
          var node = nodes[nodeIndex]
          var pos = positions[node.id]
          if (pos === undefined) continue
          var tone = statusTone(node.status)
          var typeLabel = nodeTypeLabel(node.type)
          var statusLabel = nodeStatusLabel(node.status)
          var typeTone = typeColor(node.type)
          var secondary = []
          if (Number.isInteger(node.attempts) && node.attempts > 1) secondary.push('尝试 ' + node.attempts)
          if (Number.isFinite(node.durationMs)) secondary.push(formatMs(node.durationMs))
          if (node.errorCode) secondary.push(String(node.errorCode))
          var cardChildren = [
            h('rect', {
              key: 'card',
              x: pos.x,
              y: pos.y,
              width: BOX_W,
              height: BOX_H,
              rx: 9,
              fill: tv(TOKENS.bgLayer2),
              stroke: node.status === 'failed' ? tv(TOKENS.error) : tv(TOKENS.borderL1),
              strokeWidth: (node.status === 'failed' ? 2 : 1.2) * scaleComp,
            }),
            // 类型色条（左侧 5px）
            h('path', {
              key: 'strip',
              d: 'M' + (pos.x + 6) + ' ' + (pos.y + 1) + ' L' + (pos.x + 11) + ' ' + (pos.y + 1) +
                ' L' + (pos.x + 11) + ' ' + (pos.y + BOX_H - 1) + ' L' + (pos.x + 6) + ' ' + (pos.y + BOX_H - 1) + ' Z',
              fill: typeTone,
              opacity: 0.9,
            }),
            h('text', {
              key: 'id',
              x: pos.x + 19,
              y: pos.y + 21,
              style: { fill: tv(TOKENS.labelPrimary), fontSize: '13px', fontWeight: '700' },
            }, String(node.id).slice(0, 18)),
            node.status === 'failed'
              ? h('circle', { key: 'err', cx: pos.x + BOX_W - 12, cy: pos.y + 13, r: 6 * scaleComp, fill: tv(TOKENS.error) })
              : null,
            node.status === 'failed'
              ? h('text', { key: 'errt', x: pos.x + BOX_W - 12, y: pos.y + 17, textAnchor: 'middle', style: { fill: tv(TOKENS.bgLayer1), fontSize: String(9 * scaleComp) + 'px', fontWeight: '700' } }, '!')
              : null,
          ]
          if (showLabels) {
            cardChildren.push(
              h('text', {
                key: 'type',
                x: pos.x + 19,
                y: pos.y + 38,
                style: { fill: typeTone, fontSize: '11px', fontWeight: '600' },
              }, typeLabel),
            )
            cardChildren.push(
              h('text', {
                key: 'status',
                x: pos.x + 19 + 4 + typeLabel.length * 11,
                y: pos.y + 38,
                style: { fill: tone, fontSize: '11px', fontWeight: '600' },
              }, '· ' + statusLabel),
            )
          }
          if (showDetail && secondary.length > 0) {
            cardChildren.push(
              h('text', {
                key: 'detail',
                x: pos.x + 19,
                y: pos.y + 50,
                style: { fill: tv(TOKENS.labelSecondary), fontSize: '10px' },
              }, secondary.join(' · ').slice(0, 40)),
            )
          }
          children.push(h('g', { key: 'n-' + node.id }, cardChildren))
        }

        function applyZoom(nextZoom, pointerX, pointerY) {
          var wrap = wrapRef.current
          var clamped = Math.max(0.25, Math.min(2.5, nextZoom))
          if (clamped === zoom) return
          if (wrap && Number.isFinite(pointerX) && Number.isFinite(pointerY)) {
            var ratio = clamped / zoom
            wrap.scrollLeft = (wrap.scrollLeft + pointerX) * ratio - pointerX
            wrap.scrollTop = (wrap.scrollTop + pointerY) * ratio - pointerY
          }
          setZoom(clamped)
        }
        function fitWidth() {
          var wrap = wrapRef.current
          if (!wrap) return
          var next = Math.max(0.25, Math.min(2, (wrap.clientWidth - 8) / graphW))
          setZoom(next)
          wrap.scrollLeft = 0
          wrap.scrollTop = 0
        }
        function onWheel(event) {
          if (!(event.ctrlKey || event.metaKey)) return
          if (typeof event.preventDefault === 'function') event.preventDefault()
          var wrap = wrapRef.current
          if (!wrap) return
          var rect = wrap.getBoundingClientRect()
          var px = event.clientX - rect.left
          var py = event.clientY - rect.top
          applyZoom(event.deltaY < 0 ? zoom * 1.12 : zoom / 1.12, px, py)
        }
        function onPointerDown(event) {
          if (event.button !== 0) return
          var wrap = wrapRef.current
          if (!wrap) return
          dragRef.current = { x: event.clientX, y: event.clientY, left: wrap.scrollLeft, top: wrap.scrollTop }
          if (typeof event.currentTarget.setPointerCapture === 'function') event.currentTarget.setPointerCapture(event.pointerId)
        }
        function onPointerMove(event) {
          var drag = dragRef.current
          var wrap = wrapRef.current
          if (!drag || !wrap) return
          wrap.scrollLeft = drag.left - (event.clientX - drag.x)
          wrap.scrollTop = drag.top - (event.clientY - drag.y)
        }
        function onPointerUp() {
          dragRef.current = null
        }

        return h(
          'div',
          { style: styles.section },
          h('div', { style: styles.sectionTitle }, '流程图（只读 · ' + nodes.length + ' 节点 / ' + edges.length + ' 边 · 缩放 ' + Math.round(zoom * 100) + '%）'),
          h(
            'div',
            { style: styles.graphToolbar },
            h('button', { type: 'button', style: styles.graphBtn, onClick: function () { applyZoom(zoom / 1.2) } }, '缩小 −'),
            h('button', { type: 'button', style: styles.graphBtn, onClick: function () { applyZoom(zoom * 1.2) } }, '放大 ＋'),
            h('button', { type: 'button', style: styles.graphBtn, onClick: fitWidth }, '适应宽度'),
            h('button', { type: 'button', style: styles.graphBtn, onClick: function () { setZoom(1) } }, '100%'),
            h('span', { style: styles.dim }, 'Ctrl/⌘+滚轮 缩放 · 拖拽平移 · 虚线=未走的边'),
          ),
          h(
            'div',
            { style: styles.graphLegend },
            h('span', null, '● 成功'),
            h('span', null, '● 失败'),
            h('span', null, '● 跳过'),
            h('span', null, '● 运行中/待执行'),
            h('span', { style: { opacity: 0.9 } }, '—— 已走边（品牌色实线+实心箭头）'),
            h('span', { style: { opacity: 0.9 } }, '┄┄ 未走边（灰色虚线+空心箭头）'),
            h('span', null, '类型：会话 / 条件 / 汇聚 / 代码 / 判定 / 人工门禁 / 起终点'),
          ),
          h(
            'div',
            {
              ref: wrapRef,
              style: styles.graphViewport,
              onWheel: onWheel,
              onPointerDown: onPointerDown,
              onPointerMove: onPointerMove,
              onPointerUp: onPointerUp,
              onPointerLeave: onPointerUp,
            },
            h(
              'div',
              { style: { position: 'relative', width: graphW * zoom, height: graphH * zoom } },
              h(
                'svg',
                {
                  width: graphW * zoom,
                  height: graphH * zoom,
                  viewBox: '0 0 ' + graphW + ' ' + graphH,
                  role: 'img',
                  'aria-label': '只读流程图',
                  style: { display: 'block' },
                },
                h(
                  'defs',
                  null,
                  h(
                    'marker',
                    { id: 'flow-panel-arrow', markerWidth: 8, markerHeight: 8, refX: 6, refY: 3, orient: 'auto' },
                    h('path', { d: 'M0,0 L6,3 L0,6 z', fill: tv(TOKENS.borderL2) }),
                  ),
                  h(
                    'marker',
                    { id: 'flow-panel-arrow-on', markerWidth: 8, markerHeight: 8, refX: 6, refY: 3, orient: 'auto' },
                    h('path', { d: 'M0,0 L6,3 L0,6 z', fill: tv(TOKENS.brand) }),
                  ),
                  h(
                    'marker',
                    { id: 'flow-panel-arrow-off', markerWidth: 9, markerHeight: 9, refX: 7, refY: 3.5, orient: 'auto' },
                    h('path', { d: 'M0.5,0.5 L6.5,3.5 L0.5,6.5 z', fill: tv(TOKENS.bgLayer1), stroke: tv(TOKENS.labelSecondary), strokeWidth: 1.2 }),
                  ),
                ),
                children,
              ),
            ),
          ),
        )
      }

      function Detail(props) {
        var state = props.state
        var run = state.detail
        if (!state.selectedRunId) return h('div', { style: styles.empty }, '选择左侧 run 查看只读详情（节点状态 / 错误码 / 事件 / 会话入口）。')
        if (state.detailLoading && run === null) return h('div', { style: styles.empty }, '加载 run 详情…')
        if (state.detailError !== null && run === null) return h('div', { style: styles.empty }, '详情不可用：' + state.detailError)
        if (run === null) return h('div', { style: styles.empty }, '详情不可用。')
        var integrity = run.integrity || { state: 'unknown', reasons: [] }
        var reasons = Array.isArray(integrity.reasons) ? integrity.reasons : []
        var nodes = Array.isArray(run.nodes) ? run.nodes : []
        var gates = Array.isArray(run.gates) ? run.gates : []
        var stats = run.stats || null
        return h(
          'div',
          { style: { display: 'flex', flexDirection: 'column', gap: '10px' } },
          run.trusted === false
            ? h(
                'div',
                { style: styles.section },
                h('div', { style: styles.sectionTitle }, '完整性未通过（' + textOf(integrity.state) + '）'),
                h('div', { style: styles.dim }, 'M1 只显示错误态：不渲染 output、不显示 succeeded。原因：'),
                h('div', { style: styles.eventPayload }, reasons.length > 0 ? reasons.join('; ') : '—'),
              )
            : null,
          h(FlowGraph, { run: run }),
          h(
            'div',
            { style: styles.section },
            h('div', { style: styles.sectionTitle }, 'Run'),
            h(
              'div',
              { style: styles.fieldGrid },
              h(Field, { label: 'runId', value: run.runId, mono: true }),
              h(Field, { label: 'status', value: run.status }),
              h(Field, { label: 'flow', value: run.flowName || run.flowId }),
              h(Field, { label: 'engine', value: run.engine }),
              run.engineFace === 'dag' ? h(Field, { label: '面', value: 'dag' }) : null,
              h(Field, { label: 'integrity', value: integrity.state + (integrity.degraded ? '（降级可见）' : '') }),
              h(Field, { label: 'errorCode', value: run.errorCode }),
              h(Field, { label: 'failedNodeId', value: run.failedNodeId }),
              h(Field, { label: 'permTier', value: run.permTier }),
              h(Field, { label: 'callerOrigin', value: run.callerOrigin }),
              h(Field, { label: 'startedAt', value: formatClock(run.startedAt) }),
              h(Field, { label: 'endedAt', value: formatClock(run.endedAt) }),
              h(Field, { label: 'duration', value: formatMs(run.durationMs) }),
              h(Field, { label: 'lastSeq', value: run.lastSeq }),
              h(Field, { label: 'storageRoot', value: run.storageRoot, mono: true }),
              h(Field, { label: 'journalPath', value: run.journalPath, mono: true }),
              h(Field, {
                label: 'stats',
                value: stats
                  ? 'executions=' +
                    textOf(stats.nodeExecutions) +
                    ' retries=' +
                    textOf(stats.retries) +
                    ' concurrency=' +
                    textOf(stats.maxObservedConcurrency)
                  : null,
              }),
            ),
          ),
          run.engineFace === 'dag'
            ? h(NodeTree, { run: run })
            : h(
                'div',
                { style: styles.section },
                h('div', { style: styles.sectionTitle }, '节点（' + nodes.length + '）'),
                nodes.length === 0
                  ? h('div', { style: styles.dim }, '无节点（完整性失败时不渲染节点）')
                  : h(
                      'div',
                      null,
                      nodes.map(function (node) {
                        return NodeRow(node)
                      }),
                    ),
              ),
          gates.length > 0
            ? h(
                'div',
                { style: styles.section },
                h('div', { style: styles.sectionTitle }, '门禁（' + gates.length + '）'),
                gates.map(function (gate) {
                  return h(
                    'div',
                    { key: gate.gateId, style: styles.nodeMeta },
                    textOf(gate.gateId) +
                      ' · node=' +
                      textOf(gate.nodeId) +
                      ' · decision=' +
                      textOf(gate.decision) +
                      ' · source=' +
                      textOf(gate.decisionSource) +
                      (gate.expired ? ' · expired' : ''),
                  )
                }),
              )
            : null,
          typeof run.outputsPreview === 'string'
            ? h(
                'div',
                { style: styles.section },
                h('div', { style: styles.sectionTitle }, 'outputs 摘要（2 KiB 上限）'),
                h('pre', { style: styles.pre }, run.outputsPreview),
              )
            : null,
          h(
            'div',
            { style: styles.section },
            h(
              'div',
              { style: styles.sectionTitle },
              '事件（尾部，' + state.events.length + (state.eventsRedacted ? ' · 已隐藏' : '') + '）',
            ),
            state.eventsError !== null
              ? h('div', { style: styles.dim }, '事件不可用：' + state.eventsError)
              : state.events.length === 0
                ? h('div', { style: styles.dim }, state.eventsRedacted ? '完整性未通过：事件流不渲染。' : '暂无事件。')
                : h(
                    'div',
                    null,
                    state.events.map(function (event) {
                      return EventRow(event)
                    }),
                  ),
          ),
        )
      }

      function Panel() {
        var state = useStore()
        React.useEffect(
          function () {
            if (state.open) controller.start()
            else controller.stop()
            return function () {
              controller.stop()
            }
          },
          [state.open],
        )
        React.useEffect(
          function () {
            function onKeyDown(event) {
              if (event && event.key === 'Escape' && store.get().open) store.set({ open: false })
            }
            try {
              window.addEventListener('keydown', onKeyDown)
              return function () {
                window.removeEventListener('keydown', onKeyDown)
              }
            } catch (error) {
              return undefined
            }
          },
          [],
        )
        if (!state.open) return null
        return h(
          'div',
          { style: styles.overlay },
          h(
            'div',
            { style: styles.header },
            h('div', { style: styles.headerTitle }, 'Flow Runs · 只读运行面板'),
            h(
              'div',
              { style: styles.headerActions },
              h('span', { style: styles.dim }, '更新 ' + formatClock(state.updatedAt)),
              h(
                'button',
                {
                  type: 'button',
                  style: styles.button,
                  onClick: function () {
                    controller.refreshAll(true)
                  },
                },
                '刷新',
              ),
              h(
                'button',
                {
                  type: 'button',
                  style: styles.button,
                  onClick: function () {
                    store.set({ open: false })
                  },
                },
                '关闭',
              ),
            ),
          ),
          h(
            'div',
            { style: styles.body },
            h('div', { style: styles.listPane }, h(RunList, { state: state })),
            h('div', { style: styles.detailPane }, h(Detail, { state: state })),
          ),
          h(
            'div',
            { style: styles.footer },
            '只读视图（M1）：数据来自 Host 只读路由 ' +
              ROUTE_BASE +
              '/*（经 hash 链 + 外部锚点校验后投影）。不提供运行/编辑/取消操作；sessionId 仅可复制，不假设宿主存在会话跳转入口。',
          ),
        )
      }

      /**
       * M1.1（D19）：右栏页面顶部待办区（只读投影；点击打开面板内决策模态）。
       * `channel==='disabled'` 时整区隐藏（宿主未启用人工 UI 通道）。
       */
      function PendingGates(props) {
        var state = props.state
        if (state.gatesChannel === 'disabled') return null
        var gates = Array.isArray(state.gates) ? state.gates : []
        var count = pendingGateCount(gates)
        var body = null
        if (state.gatesError !== null && count === 0) {
          body = h('div', { style: styles.dim }, '待办不可用：' + state.gatesError)
        } else if (count === 0) {
          body = h(
            'div',
            { style: styles.dim },
            state.gatesLoading && state.gatesUpdatedAt === null ? '加载待办…' : '暂无待办',
          )
        } else {
          body = h(
            'div',
            { style: styles.pendingList },
            gates.map(function (gate) {
              return h(
                'button',
                {
                  key: gate.gateId,
                  type: 'button',
                  style: styles.pendingCard,
                  title: '打开待办决策',
                  onClick: function () {
                    props.onOpen(gate.gateId)
                  },
                },
                h(
                  'div',
                  { style: styles.pendingCardTop },
                  h('span', { style: styles.pendingPrompt }, promptSummary(gate.prompt, 60)),
                  h('span', { style: styles.pendingBadge }, '待决策'),
                ),
                h(
                  'div',
                  { style: styles.pendingMeta },
                  'run ' +
                    textOf(gate.runId) +
                    ' · node ' +
                    textOf(gate.nodeId) +
                    ' · 剩余 ' +
                    formatRemaining(gate.remainingMs),
                ),
              )
            }),
          )
        }
        return h(
          'div',
          { style: styles.pendingSection },
          h(
            'div',
            { style: styles.pendingHeader },
            h('span', { style: styles.pendingTitle }, '待办（' + count + '）'),
            h(
              'span',
              { style: styles.dim },
              state.gatesUpdatedAt ? '更新 ' + formatClock(state.gatesUpdatedAt) : '',
            ),
          ),
          body,
        )
      }

      /**
       * URE T-U14a（P0）：通知区只读列表（右栏卡片；数据来自 GET /flow-panel/gate-center/items）。
       * 只读投影：无提交按钮、不发任何写请求；卡片只提示「决策走既有审批通道」（U-R14a 反钓鱼：
       * 动态字符串只经 React 文本子节点渲染，永不拼进原始标记串）。折叠为组件局部状态（不落 store）。
       */
      function NoticeArea(props) {
        var state = props.state
        var collapsedPair = React.useState(false)
        var collapsed = collapsedPair[0]
        var cards = Array.isArray(state.notices) ? state.notices : []
        var count = typeof state.noticesCount === 'number' ? state.noticesCount : cards.length
        var body = null
        if (state.noticesError !== null && cards.length === 0) {
          body = h('div', { style: styles.dim }, noticeAreaErrorText({ status: state.noticesErrorStatus }))
        } else if (cards.length === 0) {
          body = h(
            'div',
            { style: styles.dim },
            state.noticesLoading && state.noticesUpdatedAt === null ? '加载通知…' : '暂无待办通知',
          )
        } else {
          body = h(
            'div',
            { style: styles.noticeList },
            cards.map(function (card, index) {
              return noticeCardView(card, h, styles, 'notice-' + index)
            }),
          )
        }
        return h(
          'div',
          { style: styles.noticeSection },
          h(
            'div',
            { style: styles.noticeHeader },
            h('span', { style: styles.noticeTitle }, '通知区（' + count + '）'),
            h(
              'span',
              { style: styles.headerActions },
              h(
                'span',
                { style: styles.dim },
                state.noticesUpdatedAt ? '更新 ' + formatClock(state.noticesUpdatedAt) : '',
              ),
              h(
                'button',
                {
                  type: 'button',
                  style: styles.button,
                  title: '折叠/展开通知区（只读）',
                  onClick: function () {
                    collapsedPair[1](!collapsed)
                  },
                },
                collapsed ? '展开' : '收起',
              ),
              h(
                'button',
                {
                  type: 'button',
                  style: styles.button,
                  title: '刷新通知区（只读）',
                  onClick: function () {
                    controller.refreshNotices(true)
                  },
                },
                '刷新',
              ),
            ),
          ),
          collapsed ? null : body,
        )
      }

      /**
       * M1.1（D19）：面板内决策模态（绝对定位于右侧栏页面，不是 shell.overlay）。
       * 显示 run/flow/节点/prompt 全文/choices/rationale/amend 变量/超时后果/倒计时/上游输出预览；
       * 提交中禁用按钮并显示 submitting，成功/失败就地展示（不刷屏、不重放）。
       */
      function DecideModal(props) {
        var state = props.state
        var gate = props.gate
        var rationalePair = React.useState('')
        var amendPair = React.useState({})
        var localErrorPair = React.useState(null)
        var successPair = React.useState(null)
        var tickPair = React.useState(0)
        // 本地倒计时锚点：初值取服务端 remainingMs（之后按墙钟递减，不随轮询重复扣减）。
        var anchorPair = React.useState(function () {
          return {
            openedAt: Date.now(),
            remainingMs: gate && typeof gate.remainingMs === 'number' ? gate.remainingMs : null,
          }
        })
        React.useEffect(function () {
          var timer = trackTimer(
            setInterval(function () {
              tickPair[1](function (value) {
                return value + 1
              })
            }, 1000),
          )
          return function () {
            try {
              clearInterval(timer)
            } catch (error) {
              /* already gone */
            }
          }
        }, [])
        React.useEffect(function () {
          function onKeyDown(event) {
            if (event && event.key === 'Escape') props.onClose()
          }
          try {
            window.addEventListener('keydown', onKeyDown)
            return function () {
              window.removeEventListener('keydown', onKeyDown)
            }
          } catch (error) {
            return undefined
          }
        }, [])
        var decideEntry =
          state.decideState && typeof state.decideState === 'object'
            ? state.decideState[props.gateId]
            : null
        var submitting = !!(decideEntry && decideEntry.status === 'submitting')
        var serverError = decideEntry && decideEntry.status === 'error' ? decideEntry : null
        var infoError = !!(serverError && INFO_DECIDE_CODES[serverError.code] === true)

        function close() {
          props.onClose()
        }

        function submitDecision(decision) {
          if (submitting) return
          localErrorPair[1](null)
          if (typeof gate.nonce !== 'string' || gate.nonce === '') {
            localErrorPair[1]('待办 nonce 缺失，请关闭后刷新待办重试。')
            return
          }
          // 请求体只允许 { decision, nonce, rationale?, amendVars? }（服务端未知字段 400）。
          var payload = { decision: decision, nonce: gate.nonce }
          var rationale =
            typeof rationalePair[0] === 'string' ? rationalePair[0].replace(/^\s+|\s+$/g, '') : ''
          if (rationale !== '') payload.rationale = rationale
          if (decision === 'amend') {
            if (whitelist.length === 0) {
              localErrorPair[1]('该门禁未声明 amendVarWhitelist，不能提交 amend。')
              return
            }
            var amendVars = {}
            var texts = amendPair[0] && typeof amendPair[0] === 'object' ? amendPair[0] : {}
            for (var index = 0; index < whitelist.length; index += 1) {
              var name = whitelist[index]
              if (typeof name !== 'string' || name === '') continue
              var raw = typeof texts[name] === 'string' ? texts[name].replace(/^\s+|\s+$/g, '') : ''
              if (raw === '') continue
              try {
                amendVars[name] = JSON.parse(raw)
              } catch (error) {
                localErrorPair[1](
                  'amend 变量 ' +
                    name +
                    ' 不是合法 JSON，未提交：' +
                    (error && error.message ? error.message : String(error)),
                )
                return
              }
            }
            payload.amendVars = amendVars
          }
          controller.decideGate(gate.gateId, payload).then(function (body) {
            if (body) successPair[1](body)
          })
        }

        if (successPair[0] !== null) {
          var decided = successPair[0]
          return h(
            'div',
            { style: styles.modalMask },
            h(
              'div',
              { style: styles.modalCard, role: 'dialog', 'aria-modal': 'true' },
              h('div', { style: styles.modalHeader }, h('div', { style: styles.modalTitle }, '决策已提交')),
              h(
                'div',
                { style: styles.hintLine },
                '决策：' + textOf(decided.decision) + ' · gateId：' + textOf(decided.gateId),
              ),
              h(
                'div',
                { style: styles.dim },
                '已刷新待办与 run 列表。' + (decided.alreadyDecided === true ? '（该决策此前已生效）' : ''),
              ),
              h('div', { style: styles.choiceRow }, h('button', { type: 'button', style: styles.button, onClick: close }, '关闭')),
            ),
          )
        }

        if (!gate) {
          return h(
            'div',
            { style: styles.modalMask },
            h(
              'div',
              { style: styles.modalCard, role: 'dialog', 'aria-modal': 'true' },
              h('div', { style: styles.modalHeader }, h('div', { style: styles.modalTitle }, '待办已失效')),
              h('div', { style: styles.dim }, '该待办已不存在（可能已超时或被处理）。'),
              h(
                'div',
                { style: styles.choiceRow },
                h(
                  'button',
                  {
                    type: 'button',
                    style: styles.button,
                    onClick: function () {
                      controller.refreshGates(true)
                    },
                  },
                  '刷新待办',
                ),
                h('button', { type: 'button', style: styles.button, onClick: close }, '关闭'),
              ),
            ),
          )
        }

        var choices =
          Array.isArray(gate.choices) && gate.choices.length > 0 ? gate.choices : ['approve', 'reject']
        var whitelist = Array.isArray(gate.amendVarWhitelist) ? gate.amendVarWhitelist : []
        var hintLines = timeoutHintLines(gate)
        var remainingMs =
          anchorPair[0].remainingMs === null
            ? null
            : anchorPair[0].remainingMs - (Date.now() - anchorPair[0].openedAt)
        var countdown =
          remainingMs === null
            ? '—'
            : remainingMs <= 0
              ? '已超时（以服务端为准）'
              : formatRemaining(remainingMs)
        var preview = gatePreview(state, gate)
        var previewBlock =
          preview !== null
            ? h(
                'div',
                null,
                h('div', { style: styles.hintLine }, '来自 succeeded 节点 ' + textOf(preview.nodeId) + ' 的输出预览：'),
                h('pre', { style: styles.pre }, preview.text),
              )
            : h(
                'div',
                { style: styles.empty },
                state.selectedRunId === gate.runId && state.detail !== null
                  ? '该 run 暂无 succeeded 节点的输出预览——不影响决策。'
                  : '运行详情不可用（存储根不同或未在列表）——不影响决策',
              )

        return h(
          'div',
          { style: styles.modalMask },
          h(
            'div',
            { style: styles.modalCard, role: 'dialog', 'aria-modal': 'true', 'aria-label': '待办决策' },
            h(
              'div',
              { style: styles.modalHeader },
              h(
                'div',
                null,
                h('div', { style: styles.modalTitle }, '待办决策'),
                h('div', { style: styles.dim }, textOf(gate.gateId)),
              ),
              h('button', { type: 'button', style: styles.button, onClick: close }, '关闭'),
            ),
            h(
              'div',
              { style: styles.fieldGrid },
              h(Field, { label: 'runId', value: gate.runId, mono: true }),
              h(Field, {
                label: 'flow',
                value: textOf(gate.flowId) + (gate.flowTitle ? ' · ' + gate.flowTitle : ''),
              }),
              h(Field, { label: '节点', value: textOf(gate.nodeId) + ' · attempt ' + textOf(gate.attempt) }),
              h(Field, { label: '剩余时间', value: countdown }),
            ),
            h('div', { style: styles.modalSectionLabel }, 'prompt 全文'),
            h('pre', { style: styles.modalPrompt }, textOf(gate.prompt)),
            h('div', { style: styles.modalSectionLabel }, '决策（提交后立即生效，不可撤回）'),
            h(
              'div',
              { style: styles.choiceRow },
              choices.map(function (choice) {
                return h(
                  'button',
                  {
                    key: choice,
                    type: 'button',
                    style: submitting ? styles.choiceButtonDisabled : styles.choiceButton,
                    disabled: submitting,
                    onClick: function () {
                      submitDecision(choice)
                    },
                  },
                  decisionLabel(choice),
                )
              }),
            ),
            submitting
              ? h('div', { style: styles.dim }, 'submitting… 正在提交，请勿重复点击')
              : null,
            serverError
              ? h(
                  'div',
                  { style: infoError ? styles.warnLine : styles.formError },
                  (infoError ? '提示：' : '提交失败：') +
                    (serverError.code ? serverError.code + ' · ' : '') +
                    textOf(serverError.message),
                )
              : null,
            localErrorPair[0] ? h('div', { style: styles.formError }, localErrorPair[0]) : null,
            h('div', { style: styles.modalSectionLabel }, 'rationale（理由，可选）'),
            h('textarea', {
              style: styles.textarea,
              value: rationalePair[0],
              disabled: submitting,
              placeholder: '可选：填写本次决策的理由（写入 gate 审计）',
              onChange: function (event) {
                rationalePair[1](event && event.target ? event.target.value : '')
              },
            }),
            whitelist.length > 0
              ? h(
                  'div',
                  null,
                  h(
                    'div',
                    { style: styles.modalSectionLabel },
                    'amend 变量（按白名单逐键填写；值为 JSON 文本，空=不写）',
                  ),
                  whitelist.map(function (name) {
                    var value =
                      amendPair[0] && typeof amendPair[0][name] === 'string' ? amendPair[0][name] : ''
                    return h(
                      'div',
                      { key: 'amend-' + name, style: styles.amendRow },
                      h('span', { style: styles.amendLabel, title: name }, name),
                      h('input', {
                        style: styles.input,
                        value: value,
                        disabled: submitting,
                        placeholder: '例如 "新值" 或 {"k":1}',
                        onChange: function (event) {
                          var next = event && event.target ? event.target.value : ''
                          amendPair[1](function (previous) {
                            var merged = {}
                            var key
                            for (key in previous || {}) {
                              if (Object.prototype.hasOwnProperty.call(previous, key)) {
                                merged[key] = previous[key]
                              }
                            }
                            merged[name] = next
                            return merged
                          })
                        },
                      }),
                    )
                  }),
                )
              : null,
            h('div', { style: styles.modalSectionLabel }, '超时后果'),
            hintLines.map(function (line, index) {
              return h('div', { key: 'hint-' + index, style: styles.hintLine }, line)
            }),
            h('div', { style: styles.modalSectionLabel }, '上游输出预览'),
            previewBlock,
          ),
        )
      }

      /**
       * M1/T12-fix-2：右侧栏页面主体（注册进 `sidebar.right.pane.tab` 的 keyed 席位）。
       * 页面挂载即轮询、卸载即停止；布局为窄栏纵向（待办区在上，run 列表 / 详情在下）。
       */
      function SidebarBody() {
        var state = useStore()
        var modalPair = React.useState(null)
        var modalGateId = modalPair[0]
        var modalGate = modalGateId === null ? null : findGateIn(state.gates, modalGateId)
        React.useEffect(
          function () {
            controller.start()
            controller.startGatesWatch()
            return function () {
              controller.stop()
              controller.stopGatesWatch()
            }
          },
          [],
        )
        return h(
          'div',
          { style: styles.page },
          h(
            'div',
            { style: styles.pageHeader },
            h('span', { style: styles.headerTitle }, 'Flow Runs · 只读 + 待办决策'),
            h(
              'span',
              { style: styles.headerActions },
              h('span', { style: styles.dim }, '更新 ' + formatClock(state.updatedAt)),
              h(
                'button',
                {
                  type: 'button',
                  style: styles.button,
                  onClick: function () {
                    controller.refreshAll(true)
                  },
                },
                '刷新',
              ),
            ),
          ),
          h(PendingGates, {
            state: state,
            onOpen: function (gateId) {
              modalPair[1](gateId)
            },
          }),
          h(NoticeArea, { state: state }),
          h(
            'div',
            { style: styles.pageBody },
            h('div', { style: styles.pageList }, h(RunList, { state: state })),
            h('div', { style: styles.pageDetail }, h(Detail, { state: state })),
          ),
          h(
            'div',
            { style: styles.pageFooter },
            '只读 + 人工决策（M1.1）：run 数据来自 Host 只读路由 ' +
              ROUTE_BASE +
              '/*（经 hash 链 + 外部锚点校验后投影）；唯一写入口是待办决策（approve/reject/amend，一次性 nonce + CSRF），不提供运行/编辑/取消操作。',
          ),
          modalGateId === null
            ? null
            : h(DecideModal, {
                key: modalGateId,
                gateId: modalGateId,
                gate: modalGate,
                state: state,
                onClose: function () {
                  modalPair[1](null)
                },
              }),
        )
      }

      /** 右侧栏页签标题（`sidebar.right.pane.tab.title` keyed 席位）。 */
      function SidebarTitle() {
        return h('span', null, 'Flow Runs')
      }

      /** 打开面板：优先右侧栏页面；宿主无 sidebarRight 时退回 overlay（可见降级，不静默）。 */
      function openPanel() {
        var sidebarRight = serviceOf(ctx, 'sidebarRight')
        if (sidebarRight !== null && typeof sidebarRight.openTab === 'function') {
          try {
            sidebarRight.openTab(PANEL_TAB_KIND, {})
            return
          } catch (error) {
            logLine('warn', 'sidebarRight.openTab failed: ' + (error && error.message ? error.message : String(error)))
          }
        }
        store.set({ open: true })
      }

      function EntryButton() {
        var state = useStore()
        React.useEffect(
          function () {
            controller.startGatesWatch()
            return function () {
              controller.stopGatesWatch()
            }
          },
          [],
        )
        var gates = Array.isArray(state.gates) ? state.gates : []
        var count = pendingGateCount(gates)
        var showPending = state.gatesChannel !== 'disabled' && count > 0
        return h(
          'button',
          {
            type: 'button',
            style: state.open ? styles.pillActive : styles.pill,
            title: 'Flow Runs（只读运行面板 + 待办人工决策；在右侧栏打开）',
            'aria-pressed': state.open ? 'true' : 'false',
            onClick: function () {
              openPanel()
            },
          },
          h('span', { style: { width: '7px', height: '7px', borderRadius: '50%', background: tv(TOKENS.brand), display: 'inline-block' } }),
          'Flow Runs',
          showPending
            ? h(
                'span',
                { style: styles.pendingBadge, title: '待人工决策 ' + count + ' 项' },
                String(count) + ' 待办',
              )
            : null,
        )
      }

      function withBoundary(label, Component) {
        class Boundary extends React.Component {
          constructor(props) {
            super(props)
            this.state = { failed: false }
          }
          static getDerivedStateFromError() {
            return { failed: true }
          }
          componentDidCatch(error) {
            try {
              if (typeof console !== 'undefined' && console && typeof console.error === 'function') {
                console.error('[flow-panel] ' + label + ' render failed', error)
              }
            } catch (ignored) {
              /* logging must never throw */
            }
          }
          render() {
            if (this.state.failed) {
              return h('span', { style: styles.boundary }, 'Flow Runs 面板不可用（已自兜错，不影响宿主）')
            }
            return h(Component, this.props)
          }
        }
        return Boundary
      }

      function dispose() {
        controller.dispose()
      }

      return {
        store: store,
        controller: controller,
        styles: styles,
        BoundaryPanel: withBoundary('panel', Panel),
        BoundarySidebarBody: withBoundary('sidebar', SidebarBody),
        SidebarTitle: SidebarTitle,
        BoundaryEntry: withBoundary('entry', EntryButton),
        dispose: dispose,
      }
    }

    // ------------------------------------------------------------------ apply

    function serviceOf(ctx, key) {
      try {
        if (ctx && ctx[key] !== undefined && ctx[key] !== null) return ctx[key]
      } catch (error) {
        /* not injected */
      }
      try {
        if (ctx && typeof ctx.get === 'function') {
          var viaGet = ctx.get(key)
          if (viaGet !== undefined && viaGet !== null) return viaGet
        }
      } catch (error) {
        /* service lookup failed */
      }
      return null
    }

    function logLine(level, message) {
      try {
        if (typeof console === 'undefined' || !console) return
        var fn = console[level] || console.log
        if (typeof fn === 'function') fn('[flow-panel] ' + message)
      } catch (error) {
        /* logging must never throw */
      }
    }

    /**
     * URE T-U14a（P0）测试缝：暴露通知区只读视图的两个纯函数（noticeCardView / noticeAreaErrorText）
     * 供离线用例直接驱动（不依赖 React/宿主渲染；生产路径与组件用的是同款函数）。只读、无副作用。
     */
    exports.__noticeArea = { noticeCardView: noticeCardView, noticeAreaErrorText: noticeAreaErrorText }

    /**
     * URE T-U14b（阶段 1）测试缝：暴露 dag run 节点树纯视图（nodeTreeView），
     * 供离线用例直接驱动（不依赖 React/宿主渲染；生产路径 NodeTree 组件调用同款函数）。只读、无副作用。
     */
    exports.__runTree = { nodeTreeView: nodeTreeView }

    exports.inject = ['slots']
    exports.apply = function (ctx) {
      if (typeof window === 'undefined') return
      var slots = serviceOf(ctx, 'slots')
      if (!slots || typeof slots.inject !== 'function' || typeof slots.register !== 'function') {
        logLine('warn', 'slots service unavailable — Flow Runs panel stays inactive')
        return
      }
      var runtimeHolder = { current: null }
      var disposed = false
      resetGlobalTimers()

      function install() {
        if (disposed) return undefined
        var React = null
        try {
          React = loadModule ? loadModule('react') : null
        } catch (error) {
          React = null
        }
        if (
          !React ||
          typeof React.createElement !== 'function' ||
          typeof React.Component !== 'function' ||
          typeof React.useState !== 'function' ||
          typeof React.useEffect !== 'function'
        ) {
          logLine('warn', 'React module table unavailable — Flow Runs panel stays inactive')
          return undefined
        }
        var runtime = createRuntime(React, ctx)
        runtimeHolder.current = runtime
        var disposers = []
        function registerSeat(ownerKey, options, Component) {
          try {
            var dispose = slots.inject(ownerKey, function () {
              return slots.register(options, Component)
            })
            if (typeof dispose === 'function') disposers.push(dispose)
          } catch (error) {
            logLine('warn', 'slot registration failed: ' + ownerKey + ': ' + (error && error.message ? error.message : String(error)))
          }
        }
        // M1/T12-fix-2：右侧栏页面（当前运行版 sidebar-right 契约）；无该服务时退回 overlay（可见降级）。
        var sidebarRegistered = false
        function tryRegisterSidebar() {
          if (sidebarRegistered) return true
          var tabs = serviceOf(ctx, 'sidebarRightTabs')
          var sidebarRight = serviceOf(ctx, 'sidebarRight')
          if (
            !tabs ||
            typeof tabs.register !== 'function' ||
            !sidebarRight ||
            typeof sidebarRight.openTab !== 'function'
          ) {
            return false
          }
          try {
            var registerType = function () {
              return tabs.register({
                id: PANEL_TAB_ID,
                kind: PANEL_TAB_KIND,
                priority: 'extension',
                title: function () {
                  return 'Flow Runs'
                },
              })
            }
            var disposeType = typeof ctx.effect === 'function' ? ctx.effect(registerType, 'flow-engine: rightbar tab type') : registerType()
            if (typeof disposeType === 'function') disposers.push(disposeType)
          } catch (error) {
            logLine('warn', 'rightbar tab type registration failed: ' + (error && error.message ? error.message : String(error)))
            return false
          }
          registerSeat('sidebar.right.pane.tab', { name: 'sidebar.right.pane.tab', key: PANEL_TAB_ID }, runtime.BoundarySidebarBody)
          registerSeat(
            'sidebar.right.pane.tab.title',
            { name: 'sidebar.right.pane.tab.title', key: PANEL_TAB_ID },
            runtime.SidebarTitle,
          )
          sidebarRegistered = true
          logLine('info', 'right-sidebar page registered (kind=' + PANEL_TAB_KIND + ', rev=' + CLIENT_REV + ')')
          return true
        }
        registerSeat(
          'conversation.composer.dock',
          { name: 'conversation.composer.dock', id: 'flow-runs', order: 5, label: function () { return 'Flow Runs' } },
          runtime.BoundaryEntry,
        )
        if (!tryRegisterSidebar()) {
          registerSeat(
            'shell.overlay',
            { name: 'shell.overlay', id: 'flow-runs-panel', order: 50, label: function () { return 'Flow Runs' } },
            runtime.BoundaryPanel,
          )
          logLine('warn', 'sidebarRight services unavailable — Flow Runs falls back to shell.overlay (degraded)')
          if (typeof ctx.inject === 'function') {
            try {
              ctx.inject(['sidebarRightTabs', 'sidebarRight'], function () {
                try {
                  if (!disposed) tryRegisterSidebar()
                } catch (error) {
                  logLine('warn', 'deferred sidebar registration failed: ' + (error && error.message ? error.message : String(error)))
                }
              })
            } catch (error) {
              logLine('warn', 'ctx.inject unavailable for sidebar services: ' + (error && error.message ? error.message : String(error)))
            }
          }
        }
        logLine('info', 'read-only + pending-gate decision panel registered (rev ' + CLIENT_REV + ')')
        return function () {
          for (var index = 0; index < disposers.length; index += 1) {
            try {
              disposers[index]()
            } catch (error) {
              /* already disposed */
            }
          }
          disposers = []
        }
      }

      if (typeof ctx.effect === 'function') {
        ctx.effect(install, 'flow-engine: client panel')
      } else {
        install()
      }

      if (typeof ctx.effect === 'function') {
        ctx.effect(
          function () {
            return function () {
              disposed = true
              if (runtimeHolder.current) runtimeHolder.current.dispose()
              runtimeHolder.current = null
            }
          },
          'flow-engine: client panel cleanup',
        )
      }
    }

    return module.exports
  },
})
