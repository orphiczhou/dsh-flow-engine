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

    var CLIENT_REV = '2026-12-17d'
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
    /** 模板（已保存的 playbook）只读列表/详情路由。 */
    var TEMPLATES_PATH = '/flow-panel/templates'
    /**
     * T-U15a-b（PR-03b）：节点技能模板目录只读路由（后端契约 PR-03a）。
     * 只 GET、无提交语义；技能写路径仍走既有模板 PUT/validate 通道（不新开 PUT）。
     */
    var SKILL_CATALOG_PATH = '/flow-panel/skill-catalog'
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

    /**
     * 模板写请求（PUT / DELETE；与 decide 的写请求分离）：成功返回解析体；
     * 失败解析 `body.error.code/message` 并抛出带 `status/code/body` 的 Error。
     */
    function jsonSend(path, method, body, signal) {
      return fetch(path, {
        method: method,
        credentials: 'same-origin',
        cache: 'no-store',
        headers: { 'content-type': 'application/json', accept: 'application/json' },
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
                typeof parsed.message === 'string' ? parsed.message : '模板保存失败',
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
     * **绝不从其它字段（事件 payloadPreview、outputs、output.child 等）兜底渲染输出**。
     * URE T-U14b（阶段 2）：有子计划的节点行下方渲染可折叠缩进组——组头「子计划 <planId> · <status> ·
     * 节点 n[ · 节点预算 s]」；组内子节点行复用同一行交互（展开态 id = <path>/<nodeId> 防与根节点撞 id）；
     * 嵌套子计划继续缩进（depth > 3 → 一行「…更深子计划未展开」）；同父节点旧 attempt 收为
     * 「上一尝试 <planId> · <status>」一行、不可展开。flow 面（无 subplans 键）输出与阶段 1 逐字相同。
     * @param {object} runView projectRun 的 RunView（engineFace === 'dag' 时由 Detail 使用）
     * @param {string[]} expandedIds 已展开节点 id 数组（由 NodeTree 组件的 React.useState 持有，按 runId 保存）
     * @param {Function} h React.createElement（或测试用假 h）
     * @param {object} styles createStyles() 样式表（或测试用占位样式对象；只用既有键，不新增主题 token）
     * @param {Function} [badge] 状态 Badge 组件（生产传 createRuntime 的 Badge；测试可省——降级为文本 span）
     * @param {Function} [toggle] 切换展开回调（生产由 NodeTree 传入；测试可省）
     * @param {{ expanded?: string[], toggle?: Function } } [plansState] 子计划组展开态（path 为键；生产由 NodeTree 传入；测试可省 = 全收起）
     */
    function nodeTreeView(runView, expandedIds, h, styles, badge, toggle, plansState) {
      var run = runView !== null && typeof runView === 'object' ? runView : {}
      var nodes = Array.isArray(run.nodes) ? run.nodes : []
      var expanded = Array.isArray(expandedIds) ? expandedIds : []
      var subplans = Array.isArray(run.subplans) ? run.subplans : []
      var expandedPlans =
        plansState !== null && typeof plansState === 'object' && Array.isArray(plansState.expanded)
          ? plansState.expanded
          : []
      var planToggle =
        plansState !== null && typeof plansState === 'object' && typeof plansState.toggle === 'function'
          ? plansState.toggle
          : null
      var SUBPLAN_INDENT = 16
      var SUBPLAN_MAX_DEPTH = 3
      function isOpen(id) {
        for (var index = 0; index < expanded.length; index += 1) {
          if (expanded[index] === id) return true
        }
        return false
      }
      function isPlanOpen(path) {
        for (var index = 0; index < expandedPlans.length; index += 1) {
          if (expandedPlans[index] === path) return true
        }
        return false
      }
      function statusView(status) {
        return typeof badge === 'function' ? h(badge, { status: status }) : h('span', { style: styles.dim }, textOf(status))
      }
      function activate(nodeId) {
        if (typeof toggle === 'function') toggle(nodeId)
      }
      function activatePlan(path) {
        if (typeof planToggle === 'function') planToggle(path)
      }
      /** 键盘激活（节点行与子计划组头共用）：Enter / Space 触发 fire；仅 Space preventDefault。 */
      function keyFire(event, fire) {
        if (event && (event.key === 'Enter' || event.key === ' ')) {
          if (event.key === ' ' && typeof event.preventDefault === 'function') event.preventDefault()
          fire()
        }
      }
      /** 子节点行（组内）：展开态 id 用 <path>/<nodeId> 防与根节点撞 id；交互与根节点行一致。
       *  key 再带父节点后缀（keySuffix）——畸形账本里同 path 的两份子计划挂在不同父节点下且子节点 id 相同时，
       *  仅凭 <path>/<nodeId> 会在同一兄弟数组内重复（复核-2 P3）。 */
      function subNodeRow(node, scopedId, indent, keySuffix) {
        if (node === null || typeof node !== 'object') return null
        var open = isOpen(scopedId)
        var hasOutput = typeof node.outputPreview === 'string'
        return h(
          'div',
          { key: 'subnode-' + scopedId + (keySuffix ? '|' + keySuffix : ''), style: Object.assign({}, styles.nodeRow, { paddingLeft: indent }) },
          h(
            'div',
            {
              role: 'button',
              tabIndex: 0,
              'aria-expanded': open,
              style: Object.assign({}, styles.nodeHead, { cursor: 'pointer' }),
              onClick: function () {
                activate(scopedId)
              },
              onKeyDown: function (event) {
                keyFire(event, function () {
                  activate(scopedId)
                })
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
      }
      /**
       * 收集某个 (parentPath, parentNodeId) 下的子计划组；同父节点多 attempt 只把最新 attempt
       * 渲染成可展开组，其余收为「上一尝试」行。
       */
      function planGroups(parentPath, parentNodeId, indent, seen) {
        // 成环守卫（T-U14b2 BUG-2）：`seen` = 当前递归栈上已进入的计划 path；深度帽按 path 段数计，
        // 自指 / 互指的畸形账本段数不变 → 帽触发不到，必须显式查栈。缺省空数组 = 顶层调用行为不变。
        var stack = Array.isArray(seen) ? seen : []
        var members = []
        for (var i = 0; i < subplans.length; i += 1) {
          var plan = subplans[i]
          if (plan === null || typeof plan !== 'object') continue
          if (plan.parentPath !== parentPath || plan.parentNodeId !== parentNodeId) continue
          members.push(plan)
        }
        if (members.length === 0) return []
        // 最新 = attempt 最大；同 attempt 取数组靠后（subplans 按 plan/opened seq 升序）。
        var newest = members[0]
        for (var m = 1; m < members.length; m += 1) {
          var attempt = typeof members[m].attempt === 'number' ? members[m].attempt : 0
          var best = typeof newest.attempt === 'number' ? newest.attempt : 0
          if (attempt >= best) newest = members[m]
        }
        var out = []
        var indentStyle = Object.assign({}, styles.nodeRow, { paddingLeft: indent })
        for (var o = 0; o < members.length; o += 1) {
          if (members[o] === newest) continue
          out.push(
            h(
              'div',
              { key: 'prevplan-' + textOf(members[o].path) + '-' + textOf(members[o].planId), style: indentStyle },
              h('span', { style: styles.dim }, '上一尝试 ' + textOf(members[o].planId) + ' · ' + textOf(members[o].status)),
            ),
          )
        }
        var scopedPath = textOf(newest.path)
        var childNodes = Array.isArray(newest.nodes) ? newest.nodes : []
        var spent = newest.spent !== null && typeof newest.spent === 'object' ? newest.spent : null
        var spentPart = spent !== null && typeof spent.maxNodes === 'number' ? ' · 节点预算 ' + spent.maxNodes : ''
        // 复核二 P-4（F-4）：硬帽按 parentPath 祖先链（path 段数）推导真实递归层级——
        // 账本自报的 payload.depth 不再参与判定（伪造偏小值无法绕过显示帽）。
        var realDepth =
          scopedPath === '' || scopedPath === '/'
            ? 0
            : scopedPath.split('/').filter(function (segment) {
                return segment !== ''
              }).length
        if (realDepth > SUBPLAN_MAX_DEPTH) {
          out.push(
            h(
              'div',
              { key: 'deepplan-' + scopedPath + '|' + parentNodeId, style: indentStyle },
              h('span', { style: styles.dim }, '…更深子计划未展开'),
            ),
          )
          return out
        }
        if (stack.indexOf(scopedPath) >= 0) {
          out.push(
            h(
              'div',
              { key: 'cycleplan-' + scopedPath + '|' + parentNodeId, style: indentStyle },
              h('span', { style: styles.dim }, '…子计划引用成环，已停止展开'),
            ),
          )
          return out
        }
        var planOpen = isPlanOpen(scopedPath)
        var headerText =
          '子计划 ' + textOf(newest.planId) + ' · ' + textOf(newest.status) + ' · 节点 ' + childNodes.length + spentPart
        out.push(
          h(
            'div',
            { key: 'plan-' + scopedPath + '|' + parentNodeId, style: indentStyle },
            h(
              'div',
              {
                role: 'button',
                tabIndex: 0,
                'aria-expanded': planOpen,
                style: Object.assign({}, styles.nodeHead, { cursor: 'pointer' }),
                onClick: function () {
                  activatePlan(scopedPath)
                },
                onKeyDown: function (event) {
                  keyFire(event, function () {
                    activatePlan(scopedPath)
                  })
                },
              },
              h('span', { style: styles.mono }, planOpen ? '▾' : '▸'),
              h('span', { style: styles.mono }, headerText),
            ),
          ),
        )
        if (planOpen) {
          for (var c = 0; c < childNodes.length; c += 1) {
            var child = childNodes[c]
            if (child === null || typeof child !== 'object') continue
            var childScoped = scopedPath + '/' + textOf(child.id)
            out.push(subNodeRow(child, childScoped, indent + SUBPLAN_INDENT, parentNodeId))
            // 嵌套子计划挂在该子节点行下（parentPath = 本计划 path、parentNodeId = 子节点 id）。
            var nested = planGroups(scopedPath, textOf(child.id), indent + SUBPLAN_INDENT * 2, stack.concat([scopedPath]))
            for (var n = 0; n < nested.length; n += 1) out.push(nested[n])
          }
        }
        return out
      }
      // 节点行构建与阶段 1 逐字一致（黄金比对锁定快照序列化——勿改本函数体内的形状，包括缩进）。
      function renderNodeRow(node) {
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
      }
      var nodeRows = []
      nodes.forEach(function (node) {
        nodeRows.push(renderNodeRow(node))
        // URE T-U14b（阶段 2）：该根节点名下的子计划组（parentPath === '/' 且 parentNodeId === 本节点 id）。
        if (node !== null && typeof node === 'object') {
          var rootPlans = planGroups('/', node.id, SUBPLAN_INDENT)
          for (var rp = 0; rp < rootPlans.length; rp += 1) nodeRows.push(rootPlans[rp])
        }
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
        // T-U14i（C/D）：画布 ↔ 属性区分隔条（上下=横条 ns-resize / 左右=竖条 ew-resize）+ 布局方向分段按钮容器。
        canvasResizerV: {
          flex: '0 0 auto',
          height: '6px',
          margin: '2px 0',
          borderRadius: '3px',
          background: tv(TOKENS.bgLayer2),
          border: '1px solid ' + tv(TOKENS.borderL1),
          cursor: 'ns-resize',
          touchAction: 'none',
        },
        canvasResizerH: {
          flex: '0 0 auto',
          width: '6px',
          alignSelf: 'stretch',
          margin: '0 2px',
          borderRadius: '3px',
          background: tv(TOKENS.bgLayer2),
          border: '1px solid ' + tv(TOKENS.borderL1),
          cursor: 'ew-resize',
          touchAction: 'none',
        },
        canvasLayoutSeg: {
          display: 'inline-flex',
          alignItems: 'center',
          gap: '4px',
          flexWrap: 'wrap',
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
        inspectorInput: {
          // T-U14g 视觉修正：检查器行内输入框占满列宽（styles.input 是 flex:1 语义，适合表单行，
          // 在网格卡片里会回退为固定宽度导致挤压/截断），颜色仍只取 14 TOKENS。
          width: '100%',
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
          // T-U14h r2（P1-D）：运行卡 meta 单行省略（不把 integrity=verified 断词折行）。
          whiteSpace: 'nowrap',
          overflow: 'hidden',
          textOverflow: 'ellipsis',
          wordBreak: 'normal',
          minWidth: '0',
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
          // T-U14j（B）：只读 pre（输出预览 / 事件载荷）同样放宽到 360px——短内容自然收缩、超出内部滚动。
          maxHeight: '360px',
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
        // ===================== T-U14f：模板页列表行级动作 / 三段式详情布局（只用既有 token） =====================
        templateRow: {
          display: 'flex',
          flexDirection: 'column',
        },
        rowActions: {
          display: 'flex',
          flexWrap: 'wrap',
          alignItems: 'center',
          gap: '6px',
          padding: '4px 10px 6px',
        },
        rowStatus: {
          color: tv(TOKENS.labelSecondary),
          fontSize: '11px',
          wordBreak: 'break-all',
          padding: '0 10px 4px',
        },
        tabRow: {
          display: 'flex',
          flexWrap: 'wrap',
          alignItems: 'center',
          gap: '6px',
          marginBottom: '8px',
        },
        stickyBar: {
          position: 'sticky',
          top: '0',
          zIndex: '5',
          display: 'flex',
          flexWrap: 'wrap',
          alignItems: 'center',
          gap: '8px',
          padding: '8px 10px',
          borderBottom: '1px solid ' + tv(TOKENS.borderL1),
          background: tv(TOKENS.bgLayer1),
          borderRadius: '8px 8px 0 0',
        },
        statusOk: {
          color: tv(TOKENS.success),
          fontSize: '11px',
          wordBreak: 'break-all',
        },
        quickRow: {
          display: 'flex',
          flexWrap: 'wrap',
          gap: '4px',
          paddingTop: '4px',
        },
        quickBtn: {
          height: '22px',
          padding: '0 8px',
          borderRadius: '6px',
          border: '1px solid ' + tv(TOKENS.borderL2),
          background: tv(TOKENS.bgLayer1),
          color: tv(TOKENS.labelSecondary),
          font: '500 11px system-ui, sans-serif',
          cursor: 'pointer',
        },
        quickBtnActive: {
          height: '22px',
          padding: '0 8px',
          borderRadius: '6px',
          border: '1px solid ' + tv(TOKENS.brand),
          background: tv(TOKENS.bgLayer2),
          color: tv(TOKENS.labelPrimary),
          font: '500 11px system-ui, sans-serif',
          cursor: 'pointer',
        },

        // ---- T-U14g：节点检查器 / 折叠区 / 紧凑行 ----
        inspectorGrid: {
          display: 'grid',
          // T-U14g P0-1（视觉复核/UI-DESIGN §6:180）：auto-fit 280px 列（1440 视口 3 列，
          // <640px 收单列），卡间 8px——列不窄于 280px，卡内控件不被挤压。
          gridTemplateColumns: 'repeat(auto-fit, minmax(280px, 1fr))',
          gap: '8px',
        },
        inspectorCard: {
          borderRadius: '8px',
          border: '1px solid ' + tv(TOKENS.borderL2),
          background: tv(TOKENS.bgLayer1),
          padding: '10px',
          display: 'flex',
          flexDirection: 'column',
          gap: '6px',
          minWidth: '0',
        },
        inspectorCardTitle: {
          font: '700 12px system-ui, sans-serif',
          color: tv(TOKENS.labelPrimary),
          display: 'flex',
          alignItems: 'center',
          gap: '6px',
        },
        inspectorBar: {
          display: 'inline-block',
          width: '6px',
          height: '10px',
          background: tv(TOKENS.brand),
          borderRadius: '1px',
        },
        inspectorRow: {
          display: 'grid',
          // T-U14g P0-1：label 列 96px（§5.1 amendRow 口径）+ 控件列收缩安全。
          gridTemplateColumns: '96px minmax(0, 1fr)',
          alignItems: 'start',
          gap: '6px',
          minHeight: '24px',
        },
        inspectorLabel: {
          font: '11px system-ui, sans-serif',
          color: tv(TOKENS.labelSecondary),
          textAlign: 'right',
          paddingTop: '4px',
          // P0-1：单行省略 + title 属性带原始路径（渲染处传），不词中折行。
          whiteSpace: 'nowrap',
          overflow: 'hidden',
          textOverflow: 'ellipsis',
        },
        inspectorHead: {
          display: 'flex',
          alignItems: 'center',
          gap: '6px',
          flexWrap: 'wrap',
        },
        inspectorChip: {
          height: '16px',
          lineHeight: '16px',
          padding: '0 6px',
          borderRadius: '999px',
          border: '1px solid ' + tv(TOKENS.borderL2),
          background: tv(TOKENS.bgLayer2),
          color: tv(TOKENS.labelSecondary),
          font: '500 10px system-ui, sans-serif',
          whiteSpace: 'nowrap',
        },
        collapseHead: {
          width: '100%',
          textAlign: 'left',
          background: 'transparent',
          border: 'none',
          padding: '2px 0',
          font: '600 12px system-ui, sans-serif',
          color: tv(TOKENS.labelPrimary),
          cursor: 'pointer',
          display: 'flex',
          alignItems: 'baseline',
          gap: '6px',
        },
        collapseBody: {
          display: 'flex',
          flexDirection: 'column',
          gap: '6px',
          paddingTop: '2px',
        },
        nodeMiniRow: {
          width: '100%',
          textAlign: 'left',
          display: 'grid',
          gridTemplateColumns: '10px 96px 66px 1fr 62px',
          alignItems: 'center',
          gap: '6px',
          padding: '4px 6px',
          borderRadius: '6px',
          border: '1px solid transparent',
          background: 'transparent',
          color: tv(TOKENS.labelPrimary),
          font: '11px system-ui, sans-serif',
          cursor: 'pointer',
        },
        nodeMiniRowActive: {
          width: '100%',
          textAlign: 'left',
          display: 'grid',
          gridTemplateColumns: '10px 96px 66px 1fr 62px',
          alignItems: 'center',
          gap: '6px',
          padding: '4px 6px',
          borderRadius: '6px',
          border: '1px solid ' + tv(TOKENS.brand),
          borderLeft: '3px solid ' + tv(TOKENS.brand),
          background: tv(TOKENS.bgLayer2),
          color: tv(TOKENS.labelPrimary),
          font: '11px system-ui, sans-serif',
          cursor: 'pointer',
        },
        nodeMiniDot: {
          width: '8px',
          height: '8px',
          borderRadius: '50%',
          flexShrink: 0,
        },
        edgeMiniRow: {
          display: 'grid',
          gridTemplateColumns: '84px 22px 84px 1fr',
          alignItems: 'center',
          gap: '6px',
          padding: '2px 6px',
          borderRadius: '6px',
          background: tv(TOKENS.bgBase),
          border: '1px solid ' + tv(TOKENS.borderL2),
          font: '11px system-ui, sans-serif',
          color: tv(TOKENS.labelPrimary),
        },
        rowDangerBtn: {
          height: '24px',
          padding: '0 10px',
          borderRadius: '6px',
          border: '1px solid ' + tv(TOKENS.error),
          background: tv(TOKENS.error),
          color: tv(TOKENS.bgBase),
          font: '600 11px system-ui, sans-serif',
          cursor: 'pointer',
        },
        rowDangerGhost: {
          height: '24px',
          padding: '0 10px',
          borderRadius: '6px',
          border: '1px solid ' + tv(TOKENS.error),
          background: 'transparent',
          color: tv(TOKENS.error),
          font: '500 11px system-ui, sans-serif',
          cursor: 'pointer',
        },
        rowOpenBtn: {
          // T-U14g 视觉修正（lead 复核）：模板行级动作补「打开」显性主动作（品牌色描边，与
          // 复制/重命名/校验的普通按钮区分，危险删除仍用 error 色两段式）。
          height: '24px',
          padding: '0 10px',
          borderRadius: '6px',
          border: '1px solid ' + tv(TOKENS.brand),
          background: 'transparent',
          color: tv(TOKENS.brand),
          font: '600 11px system-ui, sans-serif',
          cursor: 'pointer',
        },
        primaryBtn: {
          // T-U14g r2（P2b）：dirty 主动作实底品牌色（保存按钮未保存时转主视觉）。
          height: '24px',
          padding: '0 10px',
          borderRadius: '6px',
          border: '1px solid ' + tv(TOKENS.brand),
          background: tv(TOKENS.brand),
          color: tv(TOKENS.bgBase),
          font: '600 11px system-ui, sans-serif',
          cursor: 'pointer',
        },
        violationBox: {
          // T-U14g r2（P2b）：校验违规条目红描边卡（对齐原型 shot2：message + 定位按钮）。
          display: 'flex',
          flexWrap: 'wrap',
          alignItems: 'center',
          gap: '8px',
          padding: '6px 10px',
          borderRadius: '8px',
          border: '1px solid ' + tv(TOKENS.error),
          background: tv(TOKENS.bgLayer1),
        },
        // ---- T-U14h：按 evidence/ure/P1/UI-REDESIGN 原型对齐（template-ui-prototype.html / run-detail-prototype.html）----
        miniBtn: {
          height: '20px',
          padding: '0 6px',
          borderRadius: '6px',
          border: '1px solid ' + tv(TOKENS.borderL1),
          background: tv(TOKENS.bgBase),
          color: tv(TOKENS.labelPrimary),
          font: '500 11px system-ui, -apple-system, "Segoe UI", sans-serif',
          cursor: 'pointer',
          whiteSpace: 'nowrap',
        },
        miniBtnPrimary: {
          height: '24px',
          padding: '0 10px',
          borderRadius: '6px',
          border: '1px solid ' + tv(TOKENS.brand),
          background: tv(TOKENS.brand),
          color: '#0b0c10',
          font: '600 12px system-ui, -apple-system, "Segoe UI", sans-serif',
          cursor: 'pointer',
          whiteSpace: 'nowrap',
        },
        miniBtnDanger: {
          height: '24px',
          padding: '0 10px',
          borderRadius: '6px',
          border: '1px solid ' + tv(TOKENS.error),
          background: 'transparent',
          color: tv(TOKENS.error),
          font: '500 12px system-ui, -apple-system, "Segoe UI", sans-serif',
          cursor: 'pointer',
          whiteSpace: 'nowrap',
        },
        sideHeadProto: {
          padding: '10px',
          borderBottom: '1px solid ' + tv(TOKENS.borderL1),
          display: 'flex',
          flexDirection: 'column',
          gap: '6px',
          flex: 'none',
        },
        sideRow: {
          display: 'flex',
          gap: '6px',
          alignItems: 'center',
        },
        sideList: {
          overflowY: 'auto',
          overflowX: 'hidden',
          padding: '8px',
          display: 'flex',
          flexDirection: 'column',
          gap: '6px',
          flex: '1 1 auto',
          minHeight: '0',
        },
        tplRowProto: {
          border: '1px solid ' + tv(TOKENS.borderL1),
          borderLeft: '3px solid transparent',
          borderRadius: '8px',
          background: tv(TOKENS.bgLayer1),
          padding: '8px 9px',
        },
        tplRowProtoActive: {
          border: '1px solid ' + tv(TOKENS.borderL1),
          borderLeft: '3px solid ' + tv(TOKENS.brand),
          borderRadius: '8px',
          background: tv(TOKENS.bgLayer2),
          padding: '8px 9px',
        },
        tplMain: {
          display: 'block',
          width: '100%',
          textAlign: 'left',
          background: 'transparent',
          border: 'none',
          padding: '0',
          color: tv(TOKENS.labelPrimary),
          font: 'inherit',
          cursor: 'pointer',
        },
        tplNameRow: {
          display: 'flex',
          alignItems: 'center',
          gap: '6px',
          fontWeight: '600',
          fontSize: '12.5px',
          color: tv(TOKENS.labelPrimary),
          overflow: 'hidden',
        },
        tplNameText: {
          overflow: 'hidden',
          textOverflow: 'ellipsis',
          whiteSpace: 'nowrap',
          minWidth: '0',
        },
        tplCount: {
          marginLeft: 'auto',
          fontSize: '10px',
          color: tv(TOKENS.labelSecondary),
          fontWeight: '400',
          whiteSpace: 'nowrap',
        },
        tplMeta: {
          color: tv(TOKENS.labelSecondary),
          fontSize: '11px',
          marginTop: '2px',
          overflow: 'hidden',
          textOverflow: 'ellipsis',
          whiteSpace: 'nowrap',
        },
        tplActs: {
          display: 'flex',
          gap: '4px',
          marginTop: '6px',
          flexWrap: 'wrap',
          alignItems: 'center',
        },
        listBtnOpen: {
          height: '20px',
          padding: '0 6px',
          borderRadius: '6px',
          border: '1px solid ' + tv(TOKENS.borderL1),
          background: tv(TOKENS.bgBase),
          color: tv(TOKENS.brand),
          font: '500 11px system-ui, -apple-system, "Segoe UI", sans-serif',
          cursor: 'pointer',
        },
        badgeInvalid: {
          color: tv(TOKENS.error),
          border: '1px solid ' + tv(TOKENS.error),
          borderRadius: '999px',
          padding: '0 6px',
          fontSize: '10px',
          fontWeight: '400',
          whiteSpace: 'nowrap',
        },
        tplNote: {
          color: tv(TOKENS.labelSecondary),
          fontSize: '11px',
          padding: '6px 4px',
        },
        stickyName: {
          width: '230px',
          flex: 'none',
        },
        statusLineText: {
          fontSize: '11.5px',
        },
        violationProto: {
          border: '1px solid ' + tv(TOKENS.error),
          borderRadius: '8px',
          background: tv(TOKENS.bgLayer2),
          padding: '8px 10px',
          fontSize: '11.5px',
        },
        violationHead: {
          color: tv(TOKENS.error),
          fontWeight: '700',
          marginBottom: '4px',
        },
        violationItem: {
          margin: '3px 0',
          color: tv(TOKENS.labelPrimary),
        },
        violationJump: {
          border: 'none',
          background: 'none',
          color: tv(TOKENS.brand),
          textDecoration: 'underline',
          cursor: 'pointer',
          height: 'auto',
          padding: '0',
          font: '500 11.5px system-ui, -apple-system, "Segoe UI", sans-serif',
          marginRight: '5px',
        },
        okline: {
          color: tv(TOKENS.success),
          fontSize: '11.5px',
          padding: '2px 0',
        },
        pathChip: {
          font: '400 10.5px ui-monospace, Consolas, monospace',
          color: tv(TOKENS.labelSecondary),
        },
        seg: {
          display: 'inline-flex',
          border: '1px solid ' + tv(TOKENS.borderL2),
          borderRadius: '6px',
          overflow: 'hidden',
        },
        segBtn: {
          border: 'none',
          borderRadius: '0',
          height: '22px',
          padding: '0 8px',
          background: 'transparent',
          color: tv(TOKENS.labelSecondary),
          font: '500 11px system-ui, -apple-system, "Segoe UI", sans-serif',
          cursor: 'pointer',
        },
        segBtnOn: {
          border: 'none',
          borderRadius: '0',
          height: '22px',
          padding: '0 8px',
          background: tv(TOKENS.bgLayer2),
          color: tv(TOKENS.labelPrimary),
          font: '600 11px system-ui, -apple-system, "Segoe UI", sans-serif',
          cursor: 'pointer',
        },
        chipRow: {
          display: 'flex',
          gap: '4px',
          flexWrap: 'wrap',
          paddingTop: '3px',
        },
        chipProto: {
          font: '400 10.5px ui-monospace, Consolas, monospace',
          border: '1px solid ' + tv(TOKENS.borderL2),
          borderRadius: '999px',
          padding: '1px 7px',
          color: tv(TOKENS.brand),
          background: tv(TOKENS.bgBase),
          whiteSpace: 'nowrap',
        },
        inspectorStack: {
          border: '1px solid ' + tv(TOKENS.borderL1),
          borderRadius: '10px',
          background: tv(TOKENS.bgLayer1),
          overflow: 'hidden',
        },
        insHeadProto: {
          display: 'flex',
          alignItems: 'center',
          gap: '8px',
          padding: '9px 12px',
          flexWrap: 'wrap',
        },
        insGridProto: {
          display: 'grid',
          gridTemplateColumns: 'repeat(auto-fit, minmax(300px, 1fr))',
          // T-U14j（B）：卡块高度独立按自身内容（不随同行最高卡等高拉伸——旧默认 stretch 把小卡拉空）。
          alignItems: 'start',
          gap: '8px',
          padding: '10px 12px',
        },
        gcardProto: {
          border: '1px solid ' + tv(TOKENS.borderL2),
          borderRadius: '8px',
          background: tv(TOKENS.bgLayer1),
          padding: '10px 11px 11px',
          minWidth: '0',
        },
        gcardTitleProto: {
          fontSize: '12px',
          fontWeight: '700',
          display: 'flex',
          alignItems: 'center',
          gap: '7px',
          marginBottom: '8px',
          color: tv(TOKENS.labelPrimary),
        },
        gcardBarProto: {
          display: 'inline-block',
          width: '3px',
          height: '12px',
          borderRadius: '2px',
          background: tv(TOKENS.brand),
        },
        advToggleProto: {
          display: 'flex',
          alignItems: 'center',
          gap: '7px',
          width: '100%',
          padding: '0',
          margin: '0',
          border: 'none',
          background: 'transparent',
          color: tv(TOKENS.labelPrimary),
          fontFamily: 'inherit',
          fontSize: '12px',
          fontWeight: '700',
          textAlign: 'left',
          cursor: 'pointer',
        },
        insFootProto: {
          display: 'flex',
          alignItems: 'center',
          gap: '10px',
          padding: '9px 12px',
          borderTop: '1px solid ' + tv(TOKENS.borderL1),
          flexWrap: 'wrap',
        },
        // T-U15a-b（PR-03b）：节点技能模板选择器（config.skills）紧凑样式。
        skillEntryProto: {
          border: '1px solid ' + tv(TOKENS.borderL1),
          borderRadius: '8px',
          padding: '7px 9px',
          display: 'flex',
          flexDirection: 'column',
          gap: '6px',
          minWidth: '0',
          background: tv(TOKENS.bgLayer2),
        },
        skillEntryHeadProto: {
          display: 'flex',
          alignItems: 'center',
          gap: '7px',
          flexWrap: 'wrap',
          minWidth: '0',
        },
        skillParamGridProto: {
          display: 'grid',
          gridTemplateColumns: 'repeat(auto-fit, minmax(210px, 1fr))',
          gap: '5px 8px',
        },
        skillParamRowProto: {
          display: 'flex',
          alignItems: 'center',
          gap: '5px',
          minWidth: '0',
        },
        skillKeyLabelProto: {
          fontFamily: 'ui-monospace, Consolas, monospace',
          fontSize: '10.5px',
          color: tv(TOKENS.labelSecondary),
          flex: 'none',
        },
        skillSelectProto: {
          flex: '1 1 200px',
          minWidth: '0',
          minHeight: '24px',
          fontSize: '12px',
          color: tv(TOKENS.labelPrimary),
          background: tv(TOKENS.bgBase),
          border: '1px solid ' + tv(TOKENS.borderL2),
          borderRadius: '6px',
          padding: '2px 5px',
        },
        skillMissingChipProto: {
          fontSize: '10.5px',
          fontWeight: '700',
          color: tv(TOKENS.error),
          whiteSpace: 'nowrap',
        },
        collapseCardProto: {
          border: '1px solid ' + tv(TOKENS.borderL1),
          borderRadius: '10px',
          background: tv(TOKENS.bgLayer1),
          overflow: 'hidden',
        },
        collapseCardBodyProto: {
          borderTop: '1px solid ' + tv(TOKENS.borderL1),
          padding: '10px 12px',
        },
        protoFgrid: {
          display: 'grid',
          gridTemplateColumns: 'repeat(auto-fill, minmax(220px, 1fr))',
          gap: '6px 14px',
        },
        protoFkv: {
          display: 'flex',
          gap: '6px',
          fontSize: '11px',
          borderBottom: '1px dashed ' + tv(TOKENS.borderL1),
          padding: '3px 0',
          minWidth: '0',
        },
        protoFk: {
          color: tv(TOKENS.labelSecondary),
          flex: 'none',
        },
        quickPill: {
          height: '22px',
          padding: '0 8px',
          fontSize: '11px',
          borderRadius: '999px',
          border: '1px solid ' + tv(TOKENS.borderL2),
          background: tv(TOKENS.bgLayer1),
          color: tv(TOKENS.labelSecondary),
          cursor: 'pointer',
        },
        quickPillOn: {
          height: '22px',
          padding: '0 8px',
          fontSize: '11px',
          borderRadius: '999px',
          border: '1px solid ' + tv(TOKENS.brand),
          background: tv(TOKENS.bgLayer2),
          color: tv(TOKENS.brand),
          cursor: 'pointer',
        },
        emptyProto: {
          padding: '16px 14px',
          color: tv(TOKENS.labelSecondary),
        },
        graphTitleInline: {
          display: 'flex',
          alignItems: 'center',
          gap: '8px',
          flexWrap: 'wrap',
          minWidth: '0',
          fontWeight: '700',
          fontSize: '12px',
        },
        graphCrumbInline: {
          display: 'inline-flex',
          alignItems: 'center',
          gap: '4px',
          fontWeight: '400',
          fontSize: '11px',
          color: tv(TOKENS.labelSecondary),
        },
        graphToolInline: {
          marginLeft: 'auto',
          display: 'flex',
          alignItems: 'center',
          gap: '4px',
          flexWrap: 'wrap',
          color: tv(TOKENS.labelSecondary),
          fontSize: '11px',
          fontWeight: '400',
        },
        runKvRow: {
          display: 'flex',
          alignItems: 'flex-start',
          gap: '8px',
          fontSize: '11.5px',
          padding: '3px 0',
          minWidth: '0',
        },
        runKvKey: {
          flex: 'none',
          width: '86px',
          color: tv(TOKENS.labelSecondary),
          fontSize: '11px',
        },
        runKvVal: {
          minWidth: '0',
          wordBreak: 'break-word',
          color: tv(TOKENS.labelPrimary),
        },
        runPre: {
          margin: '0',
          padding: '8px 10px',
          borderRadius: '6px',
          border: '1px solid ' + tv(TOKENS.borderL2),
          background: tv(TOKENS.bgBase),
          fontFamily: 'ui-monospace, SFMono-Regular, Consolas, monospace',
          fontSize: '11px',
          lineHeight: '1.55',
          whiteSpace: 'pre-wrap',
          wordBreak: 'break-word',
          color: tv(TOKENS.labelPrimary),
          // T-U14j（B）：只读 pre 高度按内容自适应（短内容自然收缩），上限从 180px 放宽到 360px，超出内部滚动。
          maxHeight: '360px',
          overflow: 'auto',
        },
        runPreErr: {
          margin: '0',
          padding: '8px 10px',
          borderRadius: '6px',
          border: '1px solid ' + tv(TOKENS.error),
          background: tv(TOKENS.bgBase),
          fontFamily: 'ui-monospace, SFMono-Regular, Consolas, monospace',
          fontSize: '11px',
          lineHeight: '1.55',
          whiteSpace: 'pre-wrap',
          wordBreak: 'break-word',
          color: tv(TOKENS.labelPrimary),
          maxHeight: '360px',
          overflow: 'auto',
        },
        runHint: {
          marginTop: '6px',
          fontSize: '10.5px',
          color: tv(TOKENS.labelSecondary),
        },
        runSessionDisabled: {
          height: '24px',
          padding: '0 10px',
          borderRadius: '6px',
          border: '1px solid ' + tv(TOKENS.borderL1),
          background: tv(TOKENS.bgBase),
          color: tv(TOKENS.labelSecondary),
          font: '500 12px system-ui, -apple-system, "Segoe UI", sans-serif',
          cursor: 'not-allowed',
          opacity: '0.55',
        },
        nodeTableRow: {
          width: '100%',
          display: 'grid',
          gridTemplateColumns: 'minmax(56px, 0.75fr) minmax(0, 1.25fr) minmax(0, 0.75fr) minmax(0, 0.5fr) minmax(0, 0.7fr) minmax(0, 1.5fr)',
          gap: '6px',
          alignItems: 'center',
          padding: '3px 6px',
          borderRadius: '6px',
          border: '1px solid transparent',
          background: 'transparent',
          color: tv(TOKENS.labelPrimary),
          fontFamily: 'inherit',
          fontSize: '11.5px',
          lineHeight: '1.45',
          textAlign: 'left',
          cursor: 'pointer',
          minWidth: '0',
        },
        nodeTableRowActive: {
          width: '100%',
          display: 'grid',
          gridTemplateColumns: 'minmax(56px, 0.75fr) minmax(0, 1.25fr) minmax(0, 0.75fr) minmax(0, 0.5fr) minmax(0, 0.7fr) minmax(0, 1.5fr)',
          gap: '6px',
          alignItems: 'center',
          padding: '3px 6px',
          borderRadius: '6px',
          border: '1px solid ' + tv(TOKENS.brand),
          background: tv(TOKENS.bgLayer2),
          color: tv(TOKENS.labelPrimary),
          fontFamily: 'inherit',
          fontSize: '11.5px',
          lineHeight: '1.45',
          textAlign: 'left',
          cursor: 'pointer',
          minWidth: '0',
        },
        nodeTablePlan: {
          display: 'grid',
          gridTemplateColumns: 'minmax(56px, 0.75fr) minmax(0, 1.25fr) minmax(0, 0.75fr) minmax(0, 0.5fr) minmax(0, 0.7fr) minmax(0, 1.5fr)',
          gap: '6px',
          alignItems: 'center',
          padding: '5px 6px 3px',
          marginTop: '4px',
          borderTop: '1px dashed ' + tv(TOKENS.borderL1),
          fontSize: '11px',
          fontWeight: '600',
          color: tv(TOKENS.labelSecondary),
        },
        nodeTableIndent: {
          paddingLeft: '14px',
          minWidth: '0',
        },
        nodeTableCell: {
          minWidth: '0',
          overflow: 'hidden',
          textOverflow: 'ellipsis',
          whiteSpace: 'nowrap',
        },
        nodeStatusCell: {
          display: 'inline-flex',
          alignItems: 'center',
          gap: '4px',
          minWidth: '0',
          whiteSpace: 'nowrap',
          fontSize: '11px',
          color: tv(TOKENS.labelSecondary),
        },
        gateCardProto: {
          display: 'flex',
          alignItems: 'center',
          flexWrap: 'wrap',
          gap: '6px',
          padding: '7px 9px',
          marginBottom: '5px',
          border: '1px solid ' + tv(TOKENS.borderL2),
          borderRadius: '8px',
          background: tv(TOKENS.bgBase),
          fontSize: '11px',
          color: tv(TOKENS.labelSecondary),
          minWidth: '0',
          wordBreak: 'break-word',
        },
        gateBadgeProto: {
          display: 'inline-block',
          padding: '0 6px',
          borderRadius: '999px',
          border: '1px solid ' + tv(TOKENS.borderL2),
          background: tv(TOKENS.bgLayer2),
          color: tv(TOKENS.labelSecondary),
          fontSize: '10.5px',
          fontWeight: '600',
          lineHeight: '16px',
          whiteSpace: 'nowrap',
        },
        zoomGroup: {
          marginLeft: 'auto',
          display: 'flex',
          gap: '4px',
          alignItems: 'center',
          color: tv(TOKENS.labelSecondary),
          fontSize: '11px',
        },
        protoBtn: {
          height: '24px',
          padding: '0 10px',
          borderRadius: '6px',
          border: '1px solid ' + tv(TOKENS.borderL1),
          background: tv(TOKENS.bgBase),
          color: tv(TOKENS.labelPrimary),
          font: '500 12px system-ui, -apple-system, "Segoe UI", sans-serif',
          cursor: 'pointer',
          whiteSpace: 'nowrap',
        },
      }
    }

    // --------------------------------------------------------------- runtime

    // ===================== URE T-U14b2：流程图纯函数（模块作用域；主/子图共调 + 测试缝） =====================
    // B1：把 FlowGraph「按 nodes/edges 出卡片与连线」的循环抽成本区 graphElements，主图与子计划子图共调；
    // 子图不持 React 缩放状态，跟随主图 zoom。下列 NODE_TYPE_LABELS / NODE_STATUS_LABELS / nodeTypeLabel /
    // nodeStatusLabel / statusTone / typeColor / flowLayout / bezierMidpoint 自 createRuntime 原位**原样搬移**
    // 至此（函数体逐字未改；createRuntime 内调用经闭包同名解析，行为不变）。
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
      template: '模板',
    }
    function nodeTypeLabel(type) {
      return NODE_TYPE_LABELS[type] || String(type || '?')
    }
    function nodeStatusLabel(status) {
      return NODE_STATUS_LABELS[status] || String(status || '?')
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

    /**
     * 分层布局：沿边最长路径松弛（环保护），同层按节点顺序排行。
     * PR-04b（T-C5）：`edge.back === true`（模板 DSL 或运行事件派生富化）的回边**不进**松弛与
     * `edges` 返回值（layout 恒为无环图——旧实现靠 guard 截断 + 层堆积吞环，正是要修的假环错列），
     * 单独归入 `backEdges` 供 graphElements 画底部反向弧线。无回边图 `realEdges`/返回形状与旧版逐字节一致。
     */
    function flowLayout(nodes, edges) {
      var byId = {}
      var index
      for (index = 0; index < nodes.length; index += 1) byId[nodes[index].id] = nodes[index]
      var level = {}
      for (index = 0; index < nodes.length; index += 1) level[nodes[index].id] = 0
      var realEdges = []
      var backEdges = []
      for (index = 0; index < edges.length; index += 1) {
        var candidate = edges[index]
        if (byId[candidate.from] === undefined || byId[candidate.to] === undefined) continue
        if (candidate.back === true) {
          backEdges.push(candidate)
          continue
        }
        realEdges.push(candidate)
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
      return { byId: byId, edges: realEdges, backEdges: backEdges, columns: columns, maxLevel: maxLevel }
    }

    /**
     * PR-04b（T-C5）：结构回边兜底分类（纯函数）——事件未派生 back 标志时（回环尚未激活的
     * 早期运行阶段），按**声明序**维护无环边集：加入后成环的边即布局意义上的回边（有效
     * dag 面 DSL 去掉 back:true 后必为无环图，声明序前向优先是内核夹具/示例的既有约定——
     * ure-tc0-cycle-fixtures.mjs cycleFlowDef 即前向边先声明、回边最后）。只影响布局分层，
     * 不产生标签/次数。返回 {'from->to': true} 键集。
     */
    function classifyBackEdges(edges) {
      var backSet = {}
      var list = Array.isArray(edges) ? edges : []
      var edgeIndex
      // 已显式声明 back:true 的边直接入集（模板面金标准）。
      for (edgeIndex = 0; edgeIndex < list.length; edgeIndex += 1) {
        var seed = list[edgeIndex]
        if (seed === null || typeof seed !== 'object') continue
        if (seed.back === true) backSet[edgeKeyOf(seed)] = true
      }
      // 声明序维护前向边传递闭包：加入后成环（to 已可达 from / 自环）的边归为布局回边。
      var nodeIds = {}
      for (edgeIndex = 0; edgeIndex < list.length; edgeIndex += 1) {
        var any = list[edgeIndex]
        if (any === null || typeof any !== 'object') continue
        nodeIds[String(any.from)] = true
        nodeIds[String(any.to)] = true
      }
      var closure = {}
      function reaches(x, y) {
        if (x === y) return true
        return closure[x] !== undefined && closure[x][y] === true
      }
      function addReach(x, y) {
        if (closure[x] === undefined) closure[x] = {}
        closure[x][y] = true
      }
      for (edgeIndex = 0; edgeIndex < list.length; edgeIndex += 1) {
        var candidate = list[edgeIndex]
        if (candidate === null || typeof candidate !== 'object' || candidate.back === true) continue
        var key = edgeKeyOf(candidate)
        var fromId = String(candidate.from)
        var toId = String(candidate.to)
        var cyclic = reaches(toId, fromId)
        if (cyclic) {
          backSet[key] = true
          continue
        }
        // 非环：并入闭包——凡是已到 from 的（含 from 自己）现在都能到 to，及 to 能到的一切。
        for (var srcKey in nodeIds) {
          if (!reaches(srcKey, fromId)) continue
          addReach(srcKey, toId)
          for (var dstKey in closure[toId] !== undefined ? closure[toId] : {}) {
            addReach(srcKey, dstKey)
          }
        }
      }
      return backSet
    }

    /** PR-04b（T-C5）：边 key（与 panel-view/内核 edgeKey 语义一致：'from->to'）。 */
    function edgeKeyOf(edge) {
      if (edge === null || typeof edge !== 'object') return 'null->null'
      return String(edge.from) + '->' + String(edge.to)
    }

    /**
     * PR-04b（T-C5）：回边标签文本（纯函数，模板/运行两面共用）。
     * 模板面：maxTraversals 来自 DSL → '回边 ≤N'；运行面：traversals 来自 edge/selected 事件
     * （只统计 selected:true）→ '回边 ×k'；两者都有（运行面退出 traversal-cap 时上限=已走次数可推知）
     * → '回边 ×k/≤N'；都无（仅结构兜底判出的回边）→ '回边'。
     */
    function backEdgeLabelText(edge) {
      if (edge === null || typeof edge !== 'object') return '回边'
      var traversals =
        typeof edge.traversals === 'number' && Number.isFinite(edge.traversals) && edge.traversals >= 0
          ? edge.traversals
          : null
      var max =
        typeof edge.maxTraversals === 'number' && Number.isFinite(edge.maxTraversals) && edge.maxTraversals >= 1
          ? edge.maxTraversals
          : null
      if (traversals !== null && max !== null) return '回边 ×' + traversals + '/≤' + max
      if (traversals !== null) return '回边 ×' + traversals
      if (max !== null) return '回边 ≤' + max
      return '回边'
    }

    /** 三次贝塞尔在 t=0.5 的点（用于 join 入边顺序号标注）。 */
    function bezierMidpoint(p0, p1, p2, p3) {
      var x = (p0.x + 3 * p1.x + 3 * p2.x + p3.x) / 8
      var y = (p0.y + 3 * p1.y + 3 * p2.y + p3.y) / 8
      return { x: x, y: y }
    }

    // B1：子图递归显示深度帽（与 nodeTreeView 的 SUBPLAN_MAX_DEPTH 同口径：path 段数 > 3 即帽）。
    var GRAPH_SUBPLAN_MAX_DEPTH = 3
    var GRAPH_SUBPLAN_INDENT = 16

    // T-U14c（面板子图可视化）：盒常量提为模块常量——graphElements 与 subplanFrames 共用同一几何口径（数值不变）。
    var GRAPH_BOX_W = 168
    var GRAPH_BOX_H = 56
    var GRAPH_COL_GAP = 76
    var GRAPH_ROW_GAP = 18
    var GRAPH_PAD = 12
    // T-U14c：子计划框（frame）布局常量——标题条高 / 框间距 / 占位文本框尺寸（深度帽与成环守卫的提示文本）。
    var FRAME_TITLE_H = 22
    var FRAME_GAP = 28
    var FRAME_NOTE_W = 190
    var FRAME_NOTE_H = 20

    /** T-U14c：图区键盘激活（与 nodeTreeView 的 keyFire 同语义：Enter / Space 触发；仅 Space preventDefault）。 */
    function graphKeyFire(event, fire) {
      if (event && (event.key === 'Enter' || event.key === ' ')) {
        if (event.key === ' ' && typeof event.preventDefault === 'function') event.preventDefault()
        fire()
      }
    }

    /**
     * T-U14c：可下钻卡片的外层 g 事件属性集（模块级函数——避免在 nodes 循环里闭包捕获错变量）。
     * 安全口径：aria-label 用静态串；事件属性只在 role="button" 的卡片上出现。
     */
    function drillCardProps(nodeId, onDrill) {
      return {
        role: 'button',
        tabIndex: 0,
        'aria-label': '打开子计划图',
        style: { cursor: 'pointer' },
        onClick: function () {
          onDrill(nodeId)
        },
        onKeyDown: function (event) {
          graphKeyFire(event, function () {
            onDrill(nodeId)
          })
        },
      }
    }

    /** 模板画布：可点击编辑属性的卡片（与下钻卡片同一安全口径：静态 aria-label + role=button）。 */
    function nodeClickCardProps(nodeId, path, onNodeClick) {
      return {
        role: 'button',
        tabIndex: 0,
        'aria-label': '查看节点属性',
        style: { cursor: 'pointer' },
        onClick: function () {
          onNodeClick(nodeId, path)
        },
        onKeyDown: function (event) {
          graphKeyFire(event, function () {
            onNodeClick(nodeId, path)
          })
        },
      }
    }

    /**
     * T-U14c：flowLayout + 盒常量排布（graphElements 与 subplanFrames 共用的同一几何口径；纯函数）。
     * 返回 { layout, positions, graphW, graphH }——layout 供连线/扇出/join 复用，positions 为各节点左上角。
     */
    function layoutPositions(nodes, edges, metrics) {
      var m = metrics !== null && typeof metrics === 'object' ? metrics : {}
      var boxW = typeof m.boxW === 'number' ? m.boxW : GRAPH_BOX_W
      var boxH = typeof m.boxH === 'number' ? m.boxH : GRAPH_BOX_H
      var colGap = typeof m.colGap === 'number' ? m.colGap : GRAPH_COL_GAP
      var rowGap = typeof m.rowGap === 'number' ? m.rowGap : GRAPH_ROW_GAP
      var padX = typeof m.padX === 'number' ? m.padX : GRAPH_PAD
      var padY = typeof m.padY === 'number' ? m.padY : GRAPH_PAD
      var layout = flowLayout(nodes, edges)
      var levelCount = layout.maxLevel + 1
      // 2026-12-17：长流程折叠换带——列数超过 maxColumns 时按蛇形（偶数带左→右、奇数带右→左）
      // 折成多行带，避免「左右太长只能拖来拖去」。≤maxColumns 的图完全走原线性布局，几何逐字节不变。
      var maxColumns = typeof m.maxColumns === 'number' ? Math.max(2, Math.floor(m.maxColumns)) : 5
      var wrapColumns = typeof m.wrapColumns === 'number' ? Math.max(2, Math.floor(m.wrapColumns)) : Math.min(maxColumns, 3)
      var wrapped = levelCount > maxColumns
      var colsPerBand = wrapped ? wrapColumns : levelCount
      if (wrapped) {
        colGap = typeof m.wrapColGap === 'number' ? m.wrapColGap : Math.max(colGap, 100)
        rowGap = typeof m.wrapRowGap === 'number' ? m.wrapRowGap : Math.max(rowGap, 34)
      }
      var bandGap = typeof m.bandGap === 'number' ? m.bandGap : wrapped ? 86 : 0
      var bandCount = Math.max(1, Math.ceil(levelCount / colsPerBand))
      var bandTops = []
      var top = padY
      var bandIndex
      for (bandIndex = 0; bandIndex < bandCount; bandIndex += 1) {
        var rowsInBand = 0
        var startLevel = bandIndex * colsPerBand
        var endLevel = Math.min(levelCount, startLevel + colsPerBand)
        for (var levelIndex = startLevel; levelIndex < endLevel; levelIndex += 1) {
          var levelColumn = layout.columns[levelIndex]
          if (Array.isArray(levelColumn) && levelColumn.length > rowsInBand) rowsInBand = levelColumn.length
        }
        if (rowsInBand < 1) rowsInBand = 1
        bandTops.push(top)
        top += rowsInBand * boxH + (rowsInBand - 1) * rowGap
        if (bandIndex < bandCount - 1) top += bandGap
      }
      var positions = {}
      for (var columnKey in layout.columns) {
        var column = layout.columns[columnKey]
        var level = Number(columnKey)
        var band = Math.floor(level / colsPerBand)
        var withinBand = level % colsPerBand
        var slot = band % 2 === 1 ? colsPerBand - 1 - withinBand : withinBand
        for (var row = 0; row < column.length; row += 1) {
          positions[column[row].id] = {
            x: padX + slot * (boxW + colGap),
            y: bandTops[band] + row * (boxH + rowGap),
          }
        }
      }
      var usedCols = Math.min(levelCount, colsPerBand)
      var graphW = padX * 2 + usedCols * boxW + Math.max(0, usedCols - 1) * colGap
      var graphH = top + padY
      return { layout: layout, positions: positions, graphW: graphW, graphH: graphH, wrapped: wrapped, colsPerBand: colsPerBand }
    }

    /** T-U14c：path 文本归一——空值给 ''（不落 textOf 的 '—' 兜底，'—' 会被当有效段名）。 */
    function pathTextOf(value) {
      if (value === null || value === undefined) return ''
      return String(value)
    }

    /** T-U14c：path 段数（深度帽口径：段数 > GRAPH_SUBPLAN_MAX_DEPTH 即帽；与节点树/旧图侧一致，不信账本自报 depth）。 */
    function pathDepthOf(path) {
      var scopedPath = pathTextOf(path)
      if (scopedPath === '' || scopedPath === '/') return 0
      return scopedPath.split('/').filter(function (segment) {
        return segment !== ''
      }).length
    }

    /**
     * T-U14c：(parentPath, parentNodeId) 名下最新 attempt 子计划表（键 = parentPath + '|' + parentNodeId）。
     * 最新 = attempt 最大，同 attempt 取数组靠后——与 planGroups / subplanGraphBlocks 同口径。
     */
    function newestSubplanMap(subplans) {
      var list = Array.isArray(subplans) ? subplans : []
      var map = {}
      for (var i = 0; i < list.length; i += 1) {
        var plan = list[i]
        if (plan === null || typeof plan !== 'object') continue
        var key = textOf(plan.parentPath) + '|' + textOf(plan.parentNodeId)
        var prev = map[key]
        if (prev === undefined) {
          map[key] = plan
          continue
        }
        var attempt = typeof plan.attempt === 'number' ? plan.attempt : 0
        var best = typeof prev.attempt === 'number' ? prev.attempt : 0
        if (attempt >= best) map[key] = plan
      }
      return map
    }

    // ===================== T-U14i（A/B/C/D）：画布交互纯函数区（边端口路由 / 手动位置 / 拖动与分隔条控制器）

    /**
     * T-U14i（A）：边端口路由——按源/目标卡片相对位置在四端口（右/左/底/顶）里选端口对。
     * 返回闭集 'drop'（源底 → 目标顶：纵向跨带且水平重叠）| 'reverse'（源左 → 目标右：奇数反向带）
     * | 'forward'（源右 → 目标左：同层正向，旧几何）。非换带图（wrapped !== true）恒 'forward'。
     * 主图、子计划框内图、子计划画布根图三处共用（graphElements 唯一消费点，导出 __runTree 供离线断言）。
     */
    function selectEdgeRoute(from, to, boxW, boxH, wrapped) {
      if (from === null || from === undefined || to === null || to === undefined) return 'forward'
      if (typeof from !== 'object' || typeof to !== 'object') return 'forward'
      if (wrapped !== true) return 'forward'
      var overlap =
        Math.abs((to.x + boxW / 2) - (from.x + boxW / 2)) < boxW * 0.55
      if (to.y > from.y + boxH && overlap) return 'drop'
      if (to.x + boxW <= from.x + 8) return 'reverse'
      return 'forward'
    }

    /**
     * T-U14i（A）：按路由出三次贝塞尔布线（含端口坐标与控制点）。
     * 'drop'：源底中点 → 目标顶中点（切线竖直向下/向上，与端口法向一致）；
     * 'reverse'：源左中点 → 目标右中点（切线水平向左/向右）；'forward'：与 M1 主图旧几何逐字一致。
     * bend = 扇出/汇聚避让偏移（同一源多条出边分散，避免重叠穿过卡片）。
     */
    function edgeRoutePath(route, from, to, boxW, boxH, bend) {
      if (route === 'drop') {
        var dX1 = from.x + boxW / 2
        var dY1 = from.y + boxH
        var dX2 = to.x + boxW / 2
        var dY2 = to.y
        var dReach = Math.max(26, Math.min((dY2 - dY1) * 0.45, 72))
        return {
          x1: dX1, y1: dY1, x2: dX2, y2: dY2,
          c1x: dX1 + bend, c1y: dY1 + dReach, c2x: dX2 + bend, c2y: dY2 - dReach,
          d:
            'M' + dX1 + ' ' + dY1 +
            ' C' + (dX1 + bend) + ' ' + (dY1 + dReach) +
            ' ' + (dX2 + bend) + ' ' + (dY2 - dReach) +
            ' ' + dX2 + ' ' + (dY2 - 8),
        }
      }
      if (route === 'reverse') {
        var rX1 = from.x
        var rY1 = from.y + boxH / 2
        var rX2 = to.x + boxW
        var rY2 = to.y + boxH / 2
        var rReach = Math.max(36, Math.min(Math.abs(rX1 - rX2) * 0.5, 160))
        return {
          x1: rX1, y1: rY1, x2: rX2, y2: rY2,
          c1x: rX1 - rReach, c1y: rY1 + bend, c2x: rX2 + rReach, c2y: rY2 + bend * 0.4,
          d:
            'M' + rX1 + ' ' + rY1 +
            ' C' + (rX1 - rReach) + ' ' + (rY1 + bend) +
            ' ' + (rX2 + rReach) + ' ' + (rY2 + bend * 0.4) +
            ' ' + (rX2 + 8) + ' ' + rY2,
        }
      }
      var fX1 = from.x + boxW
      var fY1 = from.y + boxH / 2
      var fX2 = to.x
      var fY2 = to.y + boxH / 2
      var forward = fX2 > fX1 + 8
      var fReach = forward ? Math.max(36, Math.min((fX2 - fX1) * 0.5, 160)) : 70
      return {
        x1: fX1, y1: fY1, x2: fX2, y2: fY2,
        c1x: forward ? fX1 + fReach : fX1 + 70, c1y: fY1 + bend,
        c2x: forward ? fX2 - fReach : fX2 - 70, c2y: fY2 + bend * 0.4,
        d:
          'M' + fX1 + ' ' + fY1 +
          ' C' + (forward ? fX1 + fReach : fX1 + 70) + ' ' + (fY1 + bend) +
          ' ' + (forward ? fX2 - fReach : fX2 - 70) + ' ' + (fY2 + bend * 0.4) +
          ' ' + (fX2 - 8) + ' ' + fY2,
      }
    }

    /** T-U14i（B）：手动位置稳定键——`path|nodeId`（根层 path 归一为 ''，即 `|nodeId`；子计划层 `/父节点|nodeId`）。 */
    function manualPositionKey(nodePath, nodeId) {
      var scope = pathTextOf(nodePath)
      if (scope === '/') scope = ''
      return scope + '|' + textOf(nodeId)
    }

    /**
     * T-U14i（B）：把手动位置叠加到 layoutPositions 结果上（只覆盖本层 nodePath 命中的键）。
     * 画布尺寸随手动最右/最下扩张（svg viewBox 不裁剪）；非本层键与非法值忽略；manual 为空原样返回。
     * 模板态叠加 flowDraft.layout.positions；运行态叠加按 runId 隔离的 localStorage 快照（只读 journal，不落盘）。
     */
    function applyManualPositions(placed, manualPositions, nodePath, metrics) {
      if (placed === null || typeof placed !== 'object') return placed
      var source = manualPositions !== null && typeof manualPositions === 'object' && !Array.isArray(manualPositions)
        ? manualPositions
        : null
      if (source === null) return placed
      var scope = pathTextOf(nodePath)
      if (scope === '/') scope = ''
      var prefix = scope + '|'
      var m = metrics !== null && typeof metrics === 'object' ? metrics : {}
      var boxW = typeof m.boxW === 'number' && m.boxW > 0 ? m.boxW : GRAPH_BOX_W
      var boxH = typeof m.boxH === 'number' && m.boxH > 0 ? m.boxH : GRAPH_BOX_H
      var padX = typeof m.padX === 'number' && m.padX >= 0 ? m.padX : GRAPH_PAD
      var padY = typeof m.padY === 'number' && m.padY >= 0 ? m.padY : GRAPH_PAD
      var positions = placed.positions !== null && typeof placed.positions === 'object' ? placed.positions : {}
      var next = {}
      var manualMaxX = 0
      var manualMaxY = 0
      for (var autoId in positions) {
        if (!Object.prototype.hasOwnProperty.call(positions, autoId)) continue
        var auto = positions[autoId]
        next[autoId] = { x: auto.x, y: auto.y }
      }
      for (var manualKey in source) {
        if (!Object.prototype.hasOwnProperty.call(source, manualKey)) continue
        if (manualKey.length <= prefix.length || manualKey.slice(0, prefix.length) !== prefix) continue
        var manualNodeId = manualKey.slice(prefix.length)
        if (!Object.prototype.hasOwnProperty.call(next, manualNodeId)) continue
        var manualValue = source[manualKey]
        if (manualValue === null || typeof manualValue !== 'object') continue
        var manualX = typeof manualValue.x === 'number' && Number.isFinite(manualValue.x) ? Math.max(0, manualValue.x) : null
        var manualY = typeof manualValue.y === 'number' && Number.isFinite(manualValue.y) ? Math.max(0, manualValue.y) : null
        if (manualX === null || manualY === null) continue
        next[manualNodeId] = { x: manualX, y: manualY }
        // 画布扩张只由手动位置驱动（自动布局的原尺寸原样透传——黄金几何不受叠加影响）。
        if (manualX + boxW > manualMaxX) manualMaxX = manualX + boxW
        if (manualY + boxH > manualMaxY) manualMaxY = manualY + boxH
      }
      return {
        layout: placed.layout,
        positions: next,
        graphW: Math.max(placed.graphW, padX + manualMaxX + padX),
        graphH: Math.max(placed.graphH, padY + manualMaxY + padY),
        wrapped: placed.wrapped,
        colsPerBand: placed.colsPerBand,
      }
    }

    /** T-U14i（C/D）：localStorage 安全读取（不可用/被拒 → null，调用方降级内存态；只碰 flow-panel 自有键）。 */
    function safePanelStorage() {
      try {
        if (typeof window !== 'undefined' && window !== null) {
          var storage = window.localStorage
          if (storage !== null && typeof storage === 'object') {
            if (typeof storage.getItem === 'function' && typeof storage.setItem === 'function' && typeof storage.removeItem === 'function') {
              return storage
            }
          }
        }
      } catch (error) {
        /* storage unavailable: degrade to in-memory */
      }
      return null
    }

    var CANVAS_LAYOUT_PREF_KEY = 'flow-panel:canvas-layout-dir'
    var CANVAS_SPLIT_PREF_PREFIX = 'flow-panel:canvas-split:'

    /** T-U14i（D）：布局方向全局偏好（'vertical' | 'horizontal'；缺省/非法/无 storage 都回 'vertical'）。 */
    function readCanvasLayoutPref(storage) {
      if (storage === null || typeof storage !== 'object') return 'vertical'
      try {
        var raw = storage.getItem(CANVAS_LAYOUT_PREF_KEY)
        if (raw === 'vertical' || raw === 'horizontal') return raw
      } catch (error) {
        /* storage read failed: default vertical */
      }
      return 'vertical'
    }

    function writeCanvasLayoutPref(storage, direction) {
      if (storage === null || typeof storage !== 'object') return false
      if (direction !== 'vertical' && direction !== 'horizontal') return false
      try {
        storage.setItem(CANVAS_LAYOUT_PREF_KEY, direction)
        return true
      } catch (error) {
        return false
      }
    }

    /** T-U14i（C）：分隔尺寸全局偏好（按方向分键存；读不到/非法返回 null → 调用方用缺省）。 */
    function readCanvasSplitPref(storage, direction) {
      if (storage === null || typeof storage !== 'object') return null
      try {
        var raw = storage.getItem(CANVAS_SPLIT_PREF_PREFIX + (direction === 'horizontal' ? 'horizontal' : 'vertical'))
        if (typeof raw !== 'string' || raw === '') return null
        var value = Number(raw)
        if (!Number.isFinite(value) || value <= 0) return null
        return value
      } catch (error) {
        return null
      }
    }

    function writeCanvasSplitPref(storage, direction, px) {
      if (storage === null || typeof storage !== 'object') return false
      if (typeof px !== 'number' || !Number.isFinite(px)) return false
      try {
        storage.setItem(CANVAS_SPLIT_PREF_PREFIX + (direction === 'horizontal' ? 'horizontal' : 'vertical'), String(Math.round(px)))
        return true
      } catch (error) {
        return false
      }
    }

    var CANVAS_MIN_WIDTH = 360
    var CANVAS_MIN_HEIGHT = 240
    var CANVAS_INSPECTOR_MIN = 260
    var CANVAS_MAX_HEIGHT = 1400

    /**
     * T-U14i（C）：分隔数值钳制——上下模式钳画布高度（≥240 ≤1400）；左右模式钳画布宽度
     * （≥360，≤ containerWidth-260；容器宽未知/过窄时上限 2000 由外层横向滚动兜底）。
     */
    function clampCanvasSplit(direction, value, containerWidth) {
      var horizontal = direction === 'horizontal'
      var min = horizontal ? CANVAS_MIN_WIDTH : CANVAS_MIN_HEIGHT
      var max = horizontal
        ? typeof containerWidth === 'number' && containerWidth > CANVAS_MIN_WIDTH + CANVAS_INSPECTOR_MIN
          ? containerWidth - CANVAS_INSPECTOR_MIN
          : 2000
        : CANVAS_MAX_HEIGHT
      var num = typeof value === 'number' && Number.isFinite(value) ? value : min
      return Math.max(min, Math.min(max, Math.round(num)))
    }

    /**
     * T-U14i（B）：节点拖动控制器（纯闭包，无 React 依赖）——卡片 pointerdown 立即捕获指针
     * 并阻断冒泡（视口延迟捕获平移 handler 不被触发：画布不平移）；位移 ≥4px 才算拖动并回调
     * onMove（绝对坐标 = 起点位置 + 指针位移 / 缩放）；pointerup 释放并回调 onEnd；拖动后的
     * 首个 click 被吞（不误触节点选中/下钻）。bindings 的 getScale/onMove/onEnd 在**调用时**动态
     * 读取（T-U14j-live：生产组件首渲染用 stub 构造 controller、之后每渲染才替换 ref 上的字段——
     * 构造期捕获函数引用会把 stub 冻死、拖动恒 no-op，即用户 17:36 反馈的根因）。
     */
    function createNodeDragController(bindings) {
      var state = { active: null, suppressNextClick: false }

      // T-U14j-live（PR-01 回归）：bindings 字段动态读取（对象引用由组件 ref 持有、稳定；字段每渲染
      // 可替换）。字段缺失 / bindings 非 object 时回落到旧缺省（scale 1 / no-op 回调），不抛错。
      var defaultScale = function () { return 1 }
      var noop = function () {}

      function readBinding(field, fallback) {
        if (bindings === null || bindings === undefined || typeof bindings !== 'object') return fallback
        var value = bindings[field]
        return typeof value === 'function' ? value : fallback
      }

      // T-U14j（A）：拖动期 window 级原生监听兜底——保护域 = pointerdown 已成功（begin 已执行）之后
      // move / up 链失效的组合（卡片 <g> 上 setPointerCapture 失败、React 合成 pointermove/up 不派发、
      // 事件被外层吞掉等）：begin 时即在 window 挂 pointermove / pointerup / pointercancel 原生监听
      //（capture 阶段，先于 React 根监听），保证位移与收尾总能送达；pointerdown 本身失效则 begin
      // 不执行、兜底不挂载（此时无拖动可保）。与卡片上的合成事件重复派发幂等（track 同坐标重算、
      // end 二次调用空返回）；无 addEventListener 的环境（离线测试 fake window）自动跳过，不影响既有用例。
      function attachWindowFallback(drag) {
        if (typeof window !== 'object' || window === null || typeof window.addEventListener !== 'function') return
        drag.windowHandlers = [
          { type: 'pointermove', fn: function (event) { track(event) } },
          { type: 'pointerup', fn: function (event) { end(event) } },
          { type: 'pointercancel', fn: function (event) { end(event) } },
        ]
        for (var attachIndex = 0; attachIndex < drag.windowHandlers.length; attachIndex += 1) {
          var entry = drag.windowHandlers[attachIndex]
          window.addEventListener(entry.type, entry.fn, true)
        }
      }

      function detachWindowFallback(drag) {
        if (drag.windowHandlers === null || drag.windowHandlers === undefined) return
        if (typeof window !== 'object' || window === null || typeof window.removeEventListener !== 'function') return
        for (var detachIndex = 0; detachIndex < drag.windowHandlers.length; detachIndex += 1) {
          var entry = drag.windowHandlers[detachIndex]
          window.removeEventListener(entry.type, entry.fn, true)
        }
        drag.windowHandlers = null
      }

      function begin(nodeKey, nodePath, position, event) {
        if (state.active !== null) return
        state.suppressNextClick = false
        if (event !== null && typeof event === 'object') {
          if (typeof event.button === 'number' && event.button !== 0) return
          var target = event.currentTarget
          if (target !== null && target !== undefined && typeof target.setPointerCapture === 'function' && event.pointerId !== undefined) {
            try {
              target.setPointerCapture(event.pointerId)
            } catch (error) {
              /* pointer no longer active */
            }
          }
          if (typeof event.stopPropagation === 'function') {
            try {
              event.stopPropagation()
            } catch (error) {
              /* synthetic event without propagation state */
            }
          }
        }
        state.active = {
          key: nodeKey,
          path: nodePath,
          originX: position !== null && typeof position === 'object' && typeof position.x === 'number' ? position.x : 0,
          originY: position !== null && typeof position === 'object' && typeof position.y === 'number' ? position.y : 0,
          startX: event !== null && typeof event === 'object' && typeof event.clientX === 'number' ? event.clientX : 0,
          startY: event !== null && typeof event === 'object' && typeof event.clientY === 'number' ? event.clientY : 0,
          moved: false,
        }
        attachWindowFallback(state.active)
      }

      function track(event) {
        var drag = state.active
        if (drag === null || event === null || typeof event !== 'object') return
        // T-U14j（A）：拖动中 buttons 已为 0（左键在别处释放、up 未送达——捕获丢失场景）→ 立即收尾，不留挂起态。
        if (typeof event.buttons === 'number' && event.buttons === 0) {
          end(event)
          return
        }
        var dx = (typeof event.clientX === 'number' ? event.clientX : drag.startX) - drag.startX
        var dy = (typeof event.clientY === 'number' ? event.clientY : drag.startY) - drag.startY
        if (!drag.moved) {
          if (Math.abs(dx) < 4 && Math.abs(dy) < 4) return
          drag.moved = true
        }
        var scale = readBinding('getScale', defaultScale)()
        var divisor = typeof scale === 'number' && scale > 0 ? scale : 1
        readBinding('onMove', noop)(drag.key, drag.path, drag.originX + dx / divisor, drag.originY + dy / divisor)
      }

      function end(event) {
        var drag = state.active
        if (drag === null) return
        state.active = null
        detachWindowFallback(drag)
        state.suppressNextClick = drag.moved
        readBinding('onEnd', noop)(drag.key, drag.path, drag.moved)
      }

      function cardProps(nodeId, nodePath, baseProps, position) {
        var base = baseProps !== null && typeof baseProps === 'object' ? baseProps : {}
        var props = Object.assign({}, base)
        var key = String(nodeId)
        props.onPointerDown = function (event) { begin(key, nodePath, position, event) }
        props.onPointerMove = function (event) { track(event) }
        props.onPointerUp = function (event) { end(event) }
        props.onPointerCancel = function (event) { end(event) }
        var styleMerged = Object.assign({ cursor: 'grab' }, base.style !== null && typeof base.style === 'object' ? base.style : null)
        // T-U14j（A）：拖动中的卡片给可见反馈（grabbing 光标 + 轻微下沉透明）——位移过阈值后的首帧即可见，
        // 不再「拖了没反应」。匹配键 = path|nodeId（同构 manualPositionKey）：主图与子计划框共用同一
        // controller 时，跨层同名节点（主图 n1 与子计划层 n1）不会同时 grabbing。
        var visualMatch = state.active !== null
          && manualPositionKey(state.active.path, state.active.key) === manualPositionKey(nodePath, key)
        if (visualMatch) {
          styleMerged = Object.assign({}, styleMerged, { cursor: 'grabbing', opacity: '0.85' })
        }
        props.style = styleMerged
        if (typeof base.onClick === 'function') {
          var baseClick = base.onClick
          props.onClick = function (event) {
            var suppressed = state.suppressNextClick
            state.suppressNextClick = false
            if (suppressed) return
            baseClick(event)
          }
        }
        return props
      }

      return { cardProps: cardProps }
    }

    /**
     * T-U14j（B）：按文本估算 textarea 的显示行数（硬换行 + 宽度加权的软换行估算），钳到
     * [minRows, maxRows]。宽度加权：逐 Unicode code point 计量，码点 > 0x2E7F（CJK 表意区段及以上，
     * 含扩展区/emoji）记 2 个宽度单位、其余记 1；每行容量 40 单位（textarea 列宽 minmax(300px,1fr)
     * + 12px system-ui 下中文约 20 字/行、英文约 40 字符/行——取保守值），单行超容量按 ceil 折行累加。
     * 纯文本推导、零 DOM 测量（scrollHeight 在不可测量环境为 0 会把内容压没；行数法天然优雅退化）；
     * rows 随每次输入重算 → 打字即增长，超上限交给容器内部滚动。
     */
    function autoHeightRows(value, minRows, maxRows) {
      var text = value === null || value === undefined ? '' : String(value)
      var hardLines = text.split('\n')
      var total = 0
      for (var lineIndex = 0; lineIndex < hardLines.length; lineIndex += 1) {
        var line = hardLines[lineIndex]
        if (line.length === 0) {
          total += 1
          continue
        }
        var units = 0
        for (var cpIndex = 0; cpIndex < line.length; ) {
          var codePoint = line.codePointAt(cpIndex)
          units += codePoint > 0x2E7F ? 2 : 1
          cpIndex += codePoint > 0xFFFF ? 2 : 1
        }
        total += Math.ceil(units / 40)
      }
      var min = typeof minRows === 'number' && minRows > 0 ? minRows : 3
      var max = typeof maxRows === 'number' && maxRows > min ? maxRows : min
      if (total < min) return min
      if (total > max) return max
      return total
    }

    /**
     * T-U14i（C）：画布/属性区分隔条控制器（纯闭包）——pointerdown 捕获 + 阻断冒泡，
     * move 回调 setSize(delta, 'live')（组件钳制后即时应用），up 时若发生过移动再回调
     * setSize(last, 'commit')（组件落 localStorage）。
     */
    function createSplitResizer(bindings) {
      var opts = bindings !== null && typeof bindings === 'object' ? bindings : {}
      var state = { active: false, startX: 0, startY: 0, startSize: 0, last: null, moved: false }

      function readDirection() {
        return typeof opts.direction === 'function' ? opts.direction() : 'vertical'
      }

      function down(event) {
        if (event !== null && typeof event === 'object') {
          if (typeof event.button === 'number' && event.button !== 0) return
          var target = event.currentTarget
          if (target !== null && target !== undefined && typeof target.setPointerCapture === 'function' && event.pointerId !== undefined) {
            try {
              target.setPointerCapture(event.pointerId)
            } catch (error) {
              /* pointer no longer active */
            }
          }
          if (typeof event.stopPropagation === 'function') {
            try {
              event.stopPropagation()
            } catch (error) {
              /* synthetic event without propagation state */
            }
          }
        }
        state.active = true
        state.moved = false
        state.last = null
        state.startX = event !== null && typeof event === 'object' && typeof event.clientX === 'number' ? event.clientX : 0
        state.startY = event !== null && typeof event === 'object' && typeof event.clientY === 'number' ? event.clientY : 0
        state.startSize = typeof opts.getSize === 'function' ? opts.getSize() : 0
      }

      function move(event) {
        if (!state.active || event === null || typeof event !== 'object') return
        if (typeof event.clientX !== 'number' || typeof event.clientY !== 'number') return
        var horizontal = readDirection() === 'horizontal'
        var delta = horizontal ? event.clientX - state.startX : event.clientY - state.startY
        state.moved = true
        state.last = state.startSize + delta
        if (typeof opts.setSize === 'function') opts.setSize(state.last, 'live')
      }

      function up(event) {
        if (!state.active) return
        state.active = false
        if (state.moved && state.last !== null && typeof opts.setSize === 'function') {
          opts.setSize(state.last, 'commit')
        }
      }

      function barProps() {
        return {
          onPointerDown: function (event) { down(event) },
          onPointerMove: function (event) { move(event) },
          onPointerUp: function (event) { up(event) },
          onPointerCancel: function (event) { up(event) },
        }
      }

      return { barProps: barProps }
    }

    /**
     * T-U14i（B）：位置防抖自动保存（纯闭包，定时器可注入供测试）——schedule 重置计时（600ms），
     * 到点回调 save；cancel 清挂起计时。组件里 save 走既有模板 PUT 通道（不新增请求面）。
     */
    function createLayoutAutosave(options) {
      var opts = options !== null && typeof options === 'object' ? options : {}
      var save = typeof opts.save === 'function' ? opts.save : function () {}
      var delay = typeof opts.delay === 'number' && opts.delay > 0 ? opts.delay : 600
      var customSet = typeof opts.setTimeout === 'function' ? opts.setTimeout : null
      var customClear = typeof opts.clearTimeout === 'function' ? opts.clearTimeout : null
      var timer = null

      function clearTimer() {
        if (timer === null) return
        if (customClear !== null) {
          customClear(timer)
        } else {
          try {
            clearTimeout(timer)
          } catch (error) {
            /* no timer api */
          }
        }
        timer = null
      }

      function schedule() {
        clearTimer()
        if (customSet !== null) {
          timer = customSet(save, delay)
          return
        }
        try {
          timer = setTimeout(save, delay)
        } catch (error) {
          // 无定时器环境：直接保存（降级不丢位置）。
          save()
        }
      }

      function cancel() {
        clearTimer()
      }

      return { schedule: schedule, cancel: cancel }
    }

    /** T-U14i（B）：运行态手动位置的 localStorage 键（含 runId，按 run 隔离）。 */
    function runLayoutStorageKey(runId) {
      return 'flow-panel:canvas-layout:run:' + textOf(runId)
    }

    /**
     * T-U14i（B）：运行态手动位置存取（journal 只读——位置只叠加在客户端；storage 缺失/被拒
     * 时 read 返回 null、write 返回 false，调用方降级内存态；值四舍五入取整持久化）。
     */
    function createRunLayoutStore(runId, storage) {
      var key = runLayoutStorageKey(runId)

      function read() {
        if (storage === null || typeof storage !== 'object') return null
        try {
          var raw = storage.getItem(key)
          if (typeof raw !== 'string' || raw === '') return null
          var parsed = JSON.parse(raw)
          if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) return null
          var map = {}
          for (var entryKey in parsed) {
            if (!Object.prototype.hasOwnProperty.call(parsed, entryKey)) continue
            var entry = parsed[entryKey]
            if (entry === null || typeof entry !== 'object') continue
            if (typeof entry.x !== 'number' || !Number.isFinite(entry.x)) continue
            if (typeof entry.y !== 'number' || !Number.isFinite(entry.y)) continue
            map[entryKey] = { x: Math.round(entry.x), y: Math.round(entry.y) }
          }
          return map
        } catch (error) {
          return null
        }
      }

      function write(map) {
        if (storage === null || typeof storage !== 'object') return false
        var rounded = {}
        var source = map !== null && typeof map === 'object' && !Array.isArray(map) ? map : {}
        for (var sourceKey in source) {
          if (!Object.prototype.hasOwnProperty.call(source, sourceKey)) continue
          var value = source[sourceKey]
          if (value === null || typeof value !== 'object') continue
          if (typeof value.x !== 'number' || !Number.isFinite(value.x)) continue
          if (typeof value.y !== 'number' || !Number.isFinite(value.y)) continue
          rounded[sourceKey] = { x: Math.round(value.x), y: Math.round(value.y) }
        }
        try {
          storage.setItem(key, JSON.stringify(rounded))
          return true
        } catch (error) {
          return false
        }
      }

      function clear() {
        if (storage === null || typeof storage !== 'object') return
        try {
          storage.removeItem(key)
        } catch (error) {
          /* removal failed: stale entry stays, next write overwrites */
        }
      }

      return { read: read, write: write, clear: clear }
    }

    /**
     * T-U14i（D）：画布工具栏的分段按钮（上下布局 / 左右布局）——当前方向高亮，
     * 点击回调 onPick('vertical'|'horizontal')（组件写全局偏好并重排）。
     */
    function canvasLayoutToggleNodes(h, styles, direction, onPick) {
      var current = direction === 'horizontal' ? 'horizontal' : 'vertical'
      function segNode(label, value) {
        var active = current === value
        return h(
          'button',
          {
            type: 'button',
            style: active ? styles.miniBtnPrimary : styles.graphBtn,
            title: value === 'vertical' ? '上下布局（画布在上，默认）' : '左右布局（画布在左，检查器在右）',
            onClick: function () {
              if (value !== current && typeof onPick === 'function') onPick(value)
            },
          },
          label,
        )
      }
      return h(
        'span',
        { style: styles.canvasLayoutSeg, title: '画布与属性区布局方向' },
        segNode('上下布局', 'vertical'),
        segNode('左右布局', 'horizontal'),
      )
    }

    /**
     * T-U14j（A）：画布工具栏的客户端构建版本角标——刷新后页面若没有这一项，说明浏览器仍跑旧
     * 求值模块（宿主插件重载不会自动替换已打开页面的脚本，需整页刷新），用于真机自检新代码是否生效。
     */
    function canvasRevChipNodes(h, styles) {
      return h(
        'span',
        {
          style: Object.assign({}, styles.dim, { fontSize: '10px', marginLeft: 'auto' }),
          title: '面板客户端构建版本（旧页面没有这一项；没有它说明页面还是旧代码，请整页刷新）',
        },
        '面板 r' + CLIENT_REV,
      )
    }

    /** T-U14i（C）：分隔条视图（role=separator；pointer 事件来自 resizer.barProps()）。 */
    function canvasSplitBarView(h, styles, direction, resizer) {
      var horizontal = direction === 'horizontal'
      var barProps = resizer !== null && typeof resizer === 'object' && typeof resizer.barProps === 'function'
        ? resizer.barProps()
        : {}
      var props = Object.assign(
        {
          role: 'separator',
          'aria-orientation': horizontal ? 'vertical' : 'horizontal',
          'aria-label': horizontal ? '拖动调整画布宽度' : '拖动调整画布高度',
          title: horizontal ? '拖动调整画布宽度' : '拖动调整画布高度',
          style: horizontal ? styles.canvasResizerH : styles.canvasResizerV,
        },
        barProps,
      )
      return h('div', props)
    }

    /**
     * T-U14i（C/D）：画布 ↔ 属性区排布——上下（现状顺序）：返回 [画布, 分隔条, 检查器] 数组
     * （平铺进既有 children 列表，输出顺序不变）；左右：单行 flex（画布列宽 = 分隔值，
     * 检查器列 flex≥260 可内部滚动；minWidth:0 防窄面板溢出）。rowRef 供左右模式量容器宽。
     */
    function canvasDetailRow(h, styles, direction, splitPx, graphNode, inspectorNode, resizerBar, rowRef) {
      if (direction !== 'horizontal') {
        return [graphNode, resizerBar, inspectorNode]
      }
      return h(
        'div',
        {
          style: { display: 'flex', alignItems: 'stretch', gap: '0px', minWidth: '0', flex: '0 0 auto' },
          ref: rowRef !== null && rowRef !== undefined ? rowRef : undefined,
        },
        h(
          'div',
          { style: { flex: '0 0 auto', width: Math.max(CANVAS_MIN_WIDTH, splitPx) + 'px', minWidth: '0' } },
          graphNode,
        ),
        resizerBar,
        h(
          'div',
          { style: { flex: '1 1 auto', minWidth: CANVAS_INSPECTOR_MIN + 'px', overflow: 'auto' } },
          inspectorNode,
        ),
      )
    }

    /**
     * B1（T-U14b2）：按 nodes/edges 出卡片与连线（主/子图共调的内部函数）。
     * opts: { zoom: number, labelSubtitle: boolean }——labelSubtitle=true 时卡片副标题 = 节点 label
     * 字符串（文本子节点；缺省/空 label 回退类型+状态），类型/状态并入 detail 行；缺省时与 M1 主图逐字一致。
     * @param {Function} h React.createElement（或测试假 h）——显式传入（本函数在模块作用域，
     *   不得隐式依赖 createRuntime 的局部量 h；BUG-1 修复，Lead 验收发现）
     * @returns {{ children: any[], graphW: number, graphH: number }}
     */
    function graphElements(nodes, edges, opts, h) {
      var options = opts !== null && typeof opts === 'object' ? opts : {}
      var zoom = typeof options.zoom === 'number' ? options.zoom : 1
      var labelSubtitle = options.labelSubtitle === true
      // T-U14c：可下钻卡片——subplanParents（{nodeId:true} 集）与 onDrill 两者都在场才生效（缺任一 → 输出不变）。
      var subplanParents = options.subplanParents !== null && typeof options.subplanParents === 'object' ? options.subplanParents : null
      var onDrill = typeof options.onDrill === 'function' ? options.onDrill : null
      var drillable = subplanParents !== null && onDrill !== null
      // 模板编辑：任意节点卡片可点击（onNodeClick 在场时；runtime 运行图不传，输出不变）。
      var onNodeClick = typeof options.onNodeClick === 'function' ? options.onNodeClick : null
      var nodeClickPath = typeof options.nodePath === 'string' && options.nodePath !== '' ? options.nodePath : '/'
      // T-U14g r2：可下钻徽标文案可覆盖（模板画布传「▣ 含子计划」；缺省 run 面保持「子计划 ▸」不变）。
      var subplanBadge = typeof options.subplanBadge === 'string' && options.subplanBadge !== '' ? options.subplanBadge : null
      // T-U14h：模板画布原型视觉分支（default off：运行态画卷输出逐字节不变）。
      var templateVisual = options.templateVisual === true
      // T-U14h r2：运行面子计划层原型紧凑卡（W=108/H=56；仅子计划下钻层启用，根图保持 T-U14c 原貌）。
      var runStatusVisual = options.runStatusVisual === true
      var compactVisual = templateVisual || runStatusVisual
      // T-U14i（B）：手动节点位置叠加（模板态 = flowDraft.layout.positions；运行态 = 按 runId 隔离的
      // localStorage 快照）。键 = `path|nodeId`（根层 `|nodeId`）；只覆盖本层（nodePath）命中的卡片。
      var manualPositions =
        options.manualPositions !== null && options.manualPositions !== undefined &&
        typeof options.manualPositions === 'object' && !Array.isArray(options.manualPositions)
          ? options.manualPositions
          : null
      // T-U14i（B）：节点拖动控制器（卡片 pointer 事件由其 cardProps 注入；独立于画布平移/节点选中）。
      var nodeDrag = options.nodeDrag !== null && options.nodeDrag !== undefined && typeof options.nodeDrag === 'object'
        ? options.nodeDrag
        : null
      // T-U14c：盒常量改引模块常量、排布共用 layoutPositions（同一几何口径，行为不变）。
      var BOX_W = GRAPH_BOX_W
      var BOX_H = GRAPH_BOX_H
      var COL_GAP = GRAPH_COL_GAP
      var ROW_GAP = GRAPH_ROW_GAP
      var PAD = GRAPH_PAD
      var placed = layoutPositions(
        nodes,
        edges,
        compactVisual
          ? {
              boxW: 140,
              boxH: 56,
              colGap: 48,
              rowGap: 28,
              padX: 26,
              padY: 20,
              maxColumns: 5,
              wrapColumns: 4,
              wrapColGap: 56,
              wrapRowGap: 34,
              bandGap: 70,
            }
          : null,
      )
      if (compactVisual) {
        BOX_W = 140
        BOX_H = 56
        ROW_GAP = 28
        PAD = 20
      }
      var layout = placed.layout
      var positions = placed.positions
      var graphW = placed.graphW
      var graphH = placed.graphH
      if (manualPositions !== null) {
        // T-U14i（B）：手动位置叠加——卡片/连线/画布尺寸同源重算（nodePath 即本层 scope，箭头与框不错位）。
        placed = applyManualPositions(
          placed,
          manualPositions,
          nodeClickPath,
          { boxW: BOX_W, boxH: BOX_H, padX: PAD, padY: PAD },
        )
        positions = placed.positions
        graphW = placed.graphW
        graphH = placed.graphH
      }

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
      // T-U14i（B）：卡片 g 生成统一出口——无 nodeDrag 时与旧三处 push 变体逐字节一致；
      // 有 nodeDrag 时把卡片的 pointer 事件（拖动/捕获/点击抑制）并进 props。
      function cardShell(nodeId, baseProps, cardContent, position) {
        if (nodeDrag === null) {
          if (baseProps !== null && typeof baseProps === 'object') {
            return h('g', Object.assign({ key: 'n-' + nodeId }, baseProps), cardContent)
          }
          return h('g', { key: 'n-' + nodeId }, cardContent)
        }
        return h('g', Object.assign({ key: 'n-' + nodeId }, nodeDrag.cardProps(nodeId, nodeClickPath, baseProps, position)), cardContent)
      }
      for (var edgeIndex = 0; edgeIndex < layout.edges.length; edgeIndex += 1) {
        var edge = layout.edges[edgeIndex]
        var from = positions[edge.from]
        var to = positions[edge.to]
        if (from === undefined || to === undefined) continue
        var fanTotal = fanCount[edge.from] || 1
        var fanOffset = (fanSeen[edge.from] = (fanSeen[edge.from] || 0) + 1) - 1
        var bend = fanTotal > 1 ? (fanOffset - (fanTotal - 1) / 2) * 14 : 0
        // T-U14i（A）：边端口路由（换带图共用 helper——主图 / 子计划框内图 / 子计划画布根图三处同源）。
        // drop = 纵向跨带且水平重叠（源底端口 → 目标顶端口，切线竖直与端口法向一致）；
        // reverse = 奇数反向带（源左端口 → 目标右端口，切线水平）；forward = 同层正向（旧几何逐字保持）。
        // 非换带图（layout.wrapped=false）恒走 forward 旧路径（ure-t14c 黄金逐字节不变）。
        // bend = 扇出/汇聚避让（同一源多条出边分散，回边/跨带不叠在卡片上）。
        var wrappedEdges = placed.wrapped === true
        var route = selectEdgeRoute(from, to, BOX_W, BOX_H, wrappedEdges)
        var routed = edgeRoutePath(route, from, to, BOX_W, BOX_H, bend)
        var x1 = routed.x1
        var y1 = routed.y1
        var x2 = routed.x2
        var y2 = routed.y2
        var c1x = routed.c1x
        var c1y = routed.c1y
        var c2x = routed.c2x
        var c2y = routed.c2y
        var path = routed.d
        children.push(
          h('path', {
            key: 'e-' + edge.from + '-' + edge.to,
            d: path,
            stroke: edge.selected ? tv(TOKENS.brand) : tv(TOKENS.labelSecondary),
            strokeWidth: (edge.selected ? (compactVisual ? 1.6 : 2.1) : (compactVisual ? 1.2 : 1.3)) * scaleComp,
            strokeDasharray: compactVisual
              ? edge.when ? String(5 * scaleComp) + ' ' + String(3 * scaleComp) : undefined
              : edge.selected ? undefined : String(7 * scaleComp) + ' ' + String(5 * scaleComp),
            fill: 'none',
            markerEnd: 'url(#flow-panel-arrow' + (edge.selected ? '-on' : '-off') + ')',
            opacity: edge.selected ? 1 : 0.85,
          }),
        )
        if (compactVisual && typeof edge.label === 'string' && edge.label !== '') {
          children.push(
            h(
              'text',
              {
                key: 'el-' + edge.from + '-' + edge.to,
                x: x1 + (x2 - x1) * 0.38,
                y: y1 + (y2 - y1) * 0.38 - 6,
                textAnchor: 'middle',
                style: { fill: tv(TOKENS.labelSecondary), fontSize: '9.5px' },
              },
              edge.label,
            ),
          )
        }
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
      // PR-04b（T-C5）：回边渲染——flowLayout 已把 back:true 剔出分层松弛（布局恒无环），
      // 此处以**底部反向弧线**绘制：源底中点 → 本层节点带下方共享弧线带（每条错 18px）→
      // 目标底中点（终点留 8px，箭头向上入卡片且不遮卡片内容）。琥珀色 8/4 虚线 + 专用
      // marker + 「回边 ×N/≤N」标签（backEdgeLabelText）；已走（selected）加粗提亮。
      var backEdges = Array.isArray(layout.backEdges) ? layout.backEdges : []
      var backArcBottom = 0
      if (backEdges.length > 0) {
        var backBaseY = 0
        for (var backPosKey in positions) {
          var backPosBox = positions[backPosKey]
          if (backPosBox !== null && typeof backPosBox === 'object' && Number.isFinite(backPosBox.y)) {
            var backPosBottom = backPosBox.y + BOX_H
            if (backPosBottom > backBaseY) backBaseY = backPosBottom
          }
        }
        var backBandStart = backBaseY + Math.max(36, ROW_GAP * 1.8)
        for (var backIndex = 0; backIndex < backEdges.length; backIndex += 1) {
          var backEdge = backEdges[backIndex]
          var backFrom = positions[backEdge.from]
          var backTo = positions[backEdge.to]
          if (backFrom === undefined || backTo === undefined) continue
          var backArcY = backBandStart + backIndex * 18
          var backStartX = backFrom.x + BOX_W / 2
          var backStartY = backFrom.y + BOX_H
          var backEndX = backTo.x + BOX_W / 2
          var backEndY = backTo.y + BOX_H + 8
          if (backStartX === backEndX) backEndX = backStartX + 30
          var backMid = bezierMidpoint(
            { x: backStartX, y: backStartY },
            { x: backStartX, y: backArcY },
            { x: backEndX, y: backArcY },
            { x: backEndX, y: backEndY },
          )
          var backTaken = backEdge.selected === true
          children.push(
            h('path', {
              key: 'be-' + backEdge.from + '-' + backEdge.to,
              d: 'M' + backStartX + ' ' + backStartY + ' C' + backStartX + ' ' + backArcY + ' ' + backEndX + ' ' + backArcY + ' ' + backEndX + ' ' + backEndY,
              stroke: tv(TOKENS.warn),
              strokeWidth: (backTaken ? (compactVisual ? 1.6 : 2.1) : (compactVisual ? 1.1 : 1.3)) * scaleComp,
              strokeDasharray: String(8 * scaleComp) + ' ' + String(4 * scaleComp),
              fill: 'none',
              markerEnd: 'url(#flow-panel-arrow-back)',
              opacity: backTaken ? 1 : 0.8,
            }),
            h(
              'text',
              {
                key: 'bel-' + backEdge.from + '-' + backEdge.to,
                x: backMid.x,
                y: backMid.y - 5 * scaleComp,
                textAnchor: 'middle',
                style: {
                  fill: tv(TOKENS.warn),
                  fontSize: String(9.5 * scaleComp) + 'px',
                  fontWeight: '600',
                  paintOrder: 'stroke',
                  stroke: tv(TOKENS.bgLayer1),
                  strokeWidth: 3 * scaleComp,
                },
              },
              backEdgeLabelText(backEdge),
            ),
          )
          if (backArcY + 20 > backArcBottom) backArcBottom = backArcY + 20
        }
        // 弧线带计入画布高度（滚动区不裁弧线与标签；graphH 按手动拖动后的最终 positions 计）。
        if (backArcBottom + 6 > graphH) graphH = backArcBottom + 6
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
        // T-U14h（对齐 template-ui-prototype.html 卡片）：W=108/H=56、halo 外扩 3px、左侧 3px 色条、
        // 主行=节点名称（title/label，截断 11 字 + …）、副行=id · type、有子计划时右端 ⤳N、下方 '● 已选中'。
        if (templateVisual) {
          var tplSelected = node.selected === true
          var tplPrimary =
            typeof node.title === 'string' && node.title !== ''
              ? node.title
              : typeof node.label === 'string' && node.label !== ''
                ? node.label
                : String(node.id)
          if (tplPrimary.length > 11) tplPrimary = tplPrimary.slice(0, 11) + '…'
          var tplCard = []
          if (tplSelected) {
            tplCard.push(
              h('rect', {
                key: 'halo', x: pos.x - 3, y: pos.y - 3, width: BOX_W + 6, height: BOX_H + 6, rx: 11,
                fill: 'none', stroke: tv(TOKENS.brand), opacity: 0.35, strokeWidth: 4 * scaleComp,
              }),
            )
          }
          tplCard.push(
            h('rect', {
              key: 'card', x: pos.x, y: pos.y, width: BOX_W, height: BOX_H, rx: 8,
              fill: tv(TOKENS.bgLayer2),
              stroke: node.status === 'failed' ? tv(TOKENS.error) : tplSelected ? tv(TOKENS.brand) : tv(TOKENS.borderL1),
              strokeWidth: (node.status === 'failed' ? 2 : tplSelected ? 2 : 1) * scaleComp,
            }),
            h('rect', {
              key: 'strip', x: pos.x, y: pos.y + 8, width: 3, height: BOX_H - 16, rx: 1.5, fill: typeTone,
            }),
            h('text', {
              key: 'title', x: pos.x + 11, y: pos.y + 21,
              style: { fill: tv(TOKENS.labelPrimary), fontSize: '11.5px', fontWeight: '600' },
            }, tplPrimary),
            h('text', {
              key: 'sub', x: pos.x + 11, y: pos.y + 38,
              style: { fill: tv(TOKENS.labelSecondary), fontSize: '9.5px' },
            }, String(node.id) + ' · ' + String(node.type)),
          )
          // T-U14h r2（P0-07）：模板画布点卡片 = 选中节点（原型：点 arch 选中并可看「⤓ 下钻子计划」）；
          // 下钻由检查器头按钮/面包屑触发，不再把带子计划的卡片变成一点即跳层。无 onNodeClick 时保持旧下钻语义。
          var tplHasSubplan = drillable && subplanParents[node.id] === true
          var tplDrill = tplHasSubplan && onNodeClick === null
          if (tplHasSubplan) {
            tplCard.push(
              h('text', {
                key: 'subtag', x: pos.x + BOX_W - 8, y: pos.y + 38, textAnchor: 'end',
                style: { fill: tv(TOKENS.brand), fontSize: '9.5px', fontWeight: '700' },
              }, '⤳' + (typeof node.subplanNodeCount === 'number' ? node.subplanNodeCount : '')),
            )
          }
          if (tplSelected) {
            tplCard.push(
              h('text', {
                key: 'sel', x: pos.x + 9, y: pos.y + BOX_H + 13,
                style: { fill: tv(TOKENS.brand), fontSize: '9.5px', fontWeight: '700' },
              }, '● 已选中'),
            )
          }
          children.push(
            tplDrill
              ? cardShell(node.id, drillCardProps(node.id, onDrill), tplCard, pos)
              : onNodeClick !== null
                ? cardShell(node.id, nodeClickCardProps(node.id, nodeClickPath, onNodeClick), tplCard, pos)
                : cardShell(node.id, null, tplCard, pos),
          )
          continue
        }
        // T-U14h r2（对齐 run-detail-prototype.html 节点卡）：运行面子计划层的紧凑状态卡——
        // 选中光晕 + 左侧类型色条 + 主行 id + 类型副行 + 底部状态点/状态文字/耗时 + 失败右上 ! + 子计划 ⤳N。
        if (runStatusVisual) {
          var rsSelected = node.selected === true
          var rsFailed = node.status === 'failed'
          var rsId = String(node.id)
          if (rsId.length > 13) rsId = rsId.slice(0, 13) + '…'
          var rsCard = []
          if (rsSelected) {
            rsCard.push(
              h('rect', {
                key: 'halo', x: pos.x - 3, y: pos.y - 3, width: BOX_W + 6, height: BOX_H + 6, rx: 11,
                fill: 'none', stroke: tv(TOKENS.brand), opacity: 0.35, strokeWidth: 4 * scaleComp,
              }),
            )
          }
          rsCard.push(
            h('rect', {
              key: 'card', x: pos.x, y: pos.y, width: BOX_W, height: BOX_H, rx: 8,
              fill: tv(TOKENS.bgLayer2),
              stroke: rsFailed ? tv(TOKENS.error) : rsSelected ? tv(TOKENS.brand) : tv(TOKENS.borderL1),
              strokeWidth: (rsFailed ? 2 : rsSelected ? 2 : 1) * scaleComp,
            }),
            h('rect', {
              key: 'strip', x: pos.x, y: pos.y + 8, width: 3, height: BOX_H - 16, rx: 1.5, fill: typeTone,
            }),
            h('text', {
              key: 'title', x: pos.x + 11, y: pos.y + 21,
              style: { fill: tv(TOKENS.labelPrimary), fontSize: '11.5px', fontWeight: '700' },
            }, rsId),
            h('text', {
              key: 'sub', x: pos.x + 11, y: pos.y + 36,
              style: { fill: tv(TOKENS.labelSecondary), fontSize: '9.5px' },
            }, String(node.type)),
            h('circle', { key: 'stdot', cx: pos.x + 15, cy: pos.y + 46, r: 3, fill: tone }),
            h('text', {
              key: 'sttext', x: pos.x + 22, y: pos.y + 49,
              style: { fill: tone, fontSize: '9px', fontWeight: '600' },
            }, statusLabel + (Number.isFinite(node.durationMs) ? ' · ' + formatMs(node.durationMs) : '')),
          )
          if (rsFailed) {
            rsCard.push(
              h('circle', { key: 'err', cx: pos.x + BOX_W - 10, cy: pos.y + 10, r: 6, fill: tv(TOKENS.error) }),
              h('text', {
                key: 'errt', x: pos.x + BOX_W - 10, y: pos.y + 13.2, textAnchor: 'middle',
                style: { fill: tv(TOKENS.bgLayer1), fontSize: '9px', fontWeight: '700' },
              }, '!'),
            )
          }
          var rsHasSubplan = drillable && subplanParents[node.id] === true
          var rsDrill = rsHasSubplan && onNodeClick === null
          if (rsHasSubplan) {
            rsCard.push(
              h('text', {
                key: 'subtag', x: pos.x + BOX_W - 8, y: pos.y + 36, textAnchor: 'end',
                style: { fill: tv(TOKENS.brand), fontSize: '9.5px', fontWeight: '700' },
              }, '⤳' + (typeof node.subplanNodeCount === 'number' ? node.subplanNodeCount : '')),
            )
          }
          if (rsSelected) {
            rsCard.push(
              h('text', {
                key: 'sel', x: pos.x + 9, y: pos.y + BOX_H + 13,
                style: { fill: tv(TOKENS.brand), fontSize: '9.5px', fontWeight: '700' },
              }, '● 已选中'),
            )
          }
          children.push(
            rsDrill
              ? cardShell(node.id, drillCardProps(node.id, onDrill), rsCard, pos)
              : onNodeClick !== null
                ? cardShell(node.id, nodeClickCardProps(node.id, nodeClickPath, onNodeClick), rsCard, pos)
                : cardShell(node.id, null, rsCard, pos),
          )
          continue
        }
        // T-U14f：模板画布选中节点高亮（仅 node.selected === true 时改描边/加文本行；
        // 运行态 flow_* 视图节点不带 selected 键 → 缺省输出逐字节不变，tu14c L8 锚不受影响）。
        var nodeSelected = node.selected === true
        var cardChildren = [
          h('rect', {
            key: 'card',
            x: pos.x,
            y: pos.y,
            width: BOX_W,
            height: BOX_H,
            rx: 9,
            fill: tv(TOKENS.bgLayer2),
            stroke: node.status === 'failed' ? tv(TOKENS.error) : nodeSelected ? tv(TOKENS.brand) : tv(TOKENS.borderL1),
            strokeWidth: (node.status === 'failed' ? 2 : nodeSelected ? 2.4 : 1.2) * scaleComp,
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
          }, String(node.id).slice(0, nodeSelected ? 12 : 18)),
          nodeSelected
            ? h('text', {
                key: 'sel',
                x: pos.x + BOX_W - 10,
                y: pos.y + 21,
                textAnchor: 'end',
                style: { fill: tv(TOKENS.brand), fontSize: '10px', fontWeight: '700' },
              }, '● 已选中')
            : null,
          node.status === 'failed'
            ? h('circle', { key: 'err', cx: pos.x + BOX_W - 12, cy: pos.y + 13, r: 6 * scaleComp, fill: tv(TOKENS.error) })
            : null,
          node.status === 'failed'
            ? h('text', { key: 'errt', x: pos.x + BOX_W - 12, y: pos.y + 17, textAnchor: 'middle', style: { fill: tv(TOKENS.bgLayer1), fontSize: String(9 * scaleComp) + 'px', fontWeight: '700' } }, '!')
            : null,
        ]
        var nodeLabel = labelSubtitle && typeof node.label === 'string' && node.label !== '' ? node.label : null
        if (showLabels) {
          if (nodeLabel !== null) {
            // B1：子图卡片副标题 = 节点 label 字符串（动态串只进文本子节点）。
            cardChildren.push(
              h('text', {
                key: 'label',
                x: pos.x + 19,
                y: pos.y + 38,
                style: { fill: tv(TOKENS.labelSecondary), fontSize: '11px', fontWeight: '600' },
              }, String(nodeLabel)),
            )
          } else {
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
        }
        var detailText =
          nodeLabel !== null
            ? [typeLabel + ' · ' + statusLabel].concat(secondary).join(' · ').slice(0, 40)
            : secondary.join(' · ').slice(0, 40)
        if (showDetail && detailText !== '') {
          cardChildren.push(
            h('text', {
              key: 'detail',
              x: pos.x + 19,
              y: pos.y + 50,
              style: { fill: tv(TOKENS.labelSecondary), fontSize: '10px' },
            }, detailText),
          )
        }
        var hasSubplanCard = drillable && subplanParents[node.id] === true
        var isDrillCard = hasSubplanCard && onNodeClick === null
        var nodeClickProps = onNodeClick !== null ? nodeClickCardProps(node.id, nodeClickPath, onNodeClick) : null
        if (hasSubplanCard && showLabels) {
          // T-U14c：可下钻卡片右下角小标签（静态串；showLabels 假时不画——缩太小看不清）。
          // T-U14g r2：模板画布徽标「▣ 含子计划」更宽，几何按文案宽度分档（缺省 run 面不变）。
          var badgeWide = subplanBadge !== null
          var badgeW = badgeWide ? 72 : 54
          var badgeText = badgeWide ? subplanBadge : '子计划 ▸'
          cardChildren.push(
            h('rect', {
              key: 'subtag-bg',
              x: pos.x + BOX_W - badgeW - 8,
              y: pos.y + BOX_H - 14,
              width: badgeW,
              height: 12,
              rx: 3,
              fill: tv(TOKENS.brand),
              opacity: 0.16,
            }),
            h('text', {
              key: 'subtag',
              x: pos.x + BOX_W - badgeW / 2 - 8,
              y: pos.y + BOX_H - 4.5,
              textAnchor: 'middle',
              style: { fill: tv(TOKENS.brand), fontSize: '9px', fontWeight: '700' },
            }, badgeText),
          )
        }
        children.push(
          isDrillCard
            ? cardShell(node.id, drillCardProps(node.id, onDrill), cardChildren, pos)
            : nodeClickProps !== null
              ? cardShell(node.id, nodeClickProps, cardChildren, pos)
              : cardShell(node.id, null, cardChildren, pos),
        )
      }
      return { children: children, graphW: graphW, graphH: graphH }
    }

    /**
     * B2（T-U14b2）：NodeTree 子计划组默认展开初值（纯函数；可测）。
     * dag run 首次渲染（切换 run 后）默认展开「挂根节点名下（parentPath === '/'）最新 attempt 子计划」组；
     * flow 面（无 subplans 键）恒 []——flow 视图输出逐字不变。
     * @returns {string[]} 默认展开的计划 path 数组
     */
    function initialPlanExpansion(runView) {
      var run = runView !== null && typeof runView === 'object' ? runView : {}
      if (run.engineFace !== 'dag') return []
      var subplans = Array.isArray(run.subplans) ? run.subplans : []
      if (subplans.length === 0) return []
      var newestByParent = {}
      for (var i = 0; i < subplans.length; i += 1) {
        var plan = subplans[i]
        if (plan === null || typeof plan !== 'object') continue
        if (plan.parentPath !== '/') continue
        var key = textOf(plan.parentNodeId)
        var prev = newestByParent[key]
        if (prev === undefined) {
          newestByParent[key] = plan
          continue
        }
        // 与 nodeTreeView.planGroups 同款「最新 attempt；同 attempt 取数组靠后」。
        var attempt = typeof plan.attempt === 'number' ? plan.attempt : 0
        var best = typeof prev.attempt === 'number' ? prev.attempt : 0
        if (attempt >= best) newestByParent[key] = plan
      }
      var out = []
      for (var key2 in newestByParent) {
        var newest = newestByParent[key2]
        if (typeof newest.path === 'string' && newest.path !== '' && newest.path !== '/') out.push(newest.path)
      }
      return out
    }

    /**
     * B1：单个子计划的子图块（标题行 + 卡片图 + 嵌套子计划递归）。
     * 标题行纯文本 `子计划 <planId> · <status>（<parentNodeId> 名下 · n 节点 / m 边）`；
     * 显示深度帽 GRAPH_SUBPLAN_MAX_DEPTH 层（path 段数口径，与节点树一致），超过 → 「…更深子计划未展开」。
     */
    function planGraphBlock(plan, subplans, zoom, h, styles, indentPx, seen) {
      var scopedPath = textOf(plan.path)
      // 成环守卫（T-U14b2 BUG-2）：`seen` = 当前递归栈上已进入的计划 path（口径同节点树 planGroups）。
      var stack = Array.isArray(seen) ? seen : []
      var parentKey = textOf(plan.parentNodeId)
      var realDepth =
        scopedPath === '' || scopedPath === '/'
          ? 0
          : scopedPath.split('/').filter(function (segment) {
              return segment !== ''
            }).length
      var wrapStyle = { paddingLeft: indentPx }
      if (realDepth > GRAPH_SUBPLAN_MAX_DEPTH) {
        return h(
          'div',
          { key: 'deepgraph-' + scopedPath + '|' + parentKey, style: wrapStyle },
          h('div', { style: styles.dim }, '…更深子计划未展开'),
        )
      }
      if (stack.indexOf(scopedPath) >= 0) {
        return h(
          'div',
          { key: 'cyclegraph-' + scopedPath + '|' + parentKey, style: wrapStyle },
          h('div', { style: styles.dim }, '…子计划引用成环，已停止展开'),
        )
      }
      var childNodes = Array.isArray(plan.nodes) ? plan.nodes : []
      var childEdges = Array.isArray(plan.edges) ? plan.edges : []
      var parts = graphElements(childNodes, childEdges, { zoom: zoom, labelSubtitle: true }, h)
      var titleText =
        '子计划 ' + textOf(plan.planId) + ' · ' + textOf(plan.status) +
        '（' + textOf(plan.parentNodeId) + ' 名下 · ' + childNodes.length + ' 节点 / ' + childEdges.length + ' 边）'
      var nested = []
      for (var c = 0; c < childNodes.length; c += 1) {
        var child = childNodes[c]
        if (child === null || typeof child !== 'object') continue
        // 嵌套子计划挂该子卡片（parentPath = 本计划 path、parentNodeId = 子节点 id）。
        var nestedBlock = subplanGraphBlocks(subplans, zoom, h, styles, scopedPath, textOf(child.id), indentPx + GRAPH_SUBPLAN_INDENT, stack.concat([scopedPath]))
        if (nestedBlock !== null) nested.push(nestedBlock)
      }
      return h(
        'div',
        { key: 'subgraph-' + scopedPath + '|' + parentKey, style: wrapStyle },
        h('div', { style: styles.sectionTitle }, titleText),
        h(
          'div',
          { style: styles.graphViewport },
          h(
            'div',
            { style: { position: 'relative', width: parts.graphW * zoom, height: parts.graphH * zoom } },
            h(
              'svg',
              {
                width: parts.graphW * zoom,
                height: parts.graphH * zoom,
                viewBox: '0 0 ' + parts.graphW + ' ' + parts.graphH,
                role: 'img',
                // 复核 F-1：aria-label 用静态串——动态串（planId 等）只进文本子节点，口径同主图 svg。
                'aria-label': '子计划只读流程图',
                style: { display: 'block' },
              },
              parts.children,
            ),
          ),
        ),
        nested,
      )
    }

    /**
     * B1：(parentPath, parentNodeId) 名下子计划组——同 parentNodeId 多 attempt 只取 attempt 最大
     * （同 attempt 取数组靠后 = subplans 按 plan/opened seq 升序的最新者）；返回子图块或 null。
     */
    function subplanGraphBlocks(subplans, zoom, h, styles, parentPath, parentNodeId, indentPx, seen) {
      var list = Array.isArray(subplans) ? subplans : []
      var newest = null
      for (var i = 0; i < list.length; i += 1) {
        var plan = list[i]
        if (plan === null || typeof plan !== 'object') continue
        if (plan.parentPath !== parentPath || plan.parentNodeId !== parentNodeId) continue
        if (newest === null) {
          newest = plan
          continue
        }
        var attempt = typeof plan.attempt === 'number' ? plan.attempt : 0
        var best = typeof newest.attempt === 'number' ? newest.attempt : 0
        if (attempt >= best) newest = plan
      }
      if (newest === null) return null
      return planGraphBlock(newest, list, zoom, h, styles, indentPx, seen)
    }

    /**
     * T-U14c：构造单个子计划框的几何（自底向上先定尺寸；不接收 h）。
     * 框 = 带标题条的圆角框，框内是子计划自己的节点图；嵌套子计划排在子图下方一条带里。
     * 深度帽（path 段数 > 3）→ capped 框只出占位文本；成环（path 已在递归栈上）→ cycled 框只出停止文本。
     * 框内子图左上角 = (x + GRAPH_PAD, y + FRAME_TITLE_H + GRAPH_PAD)；
     * 框高 = 标题条 + 子图高 + （嵌套带高 + FRAME_GAP）+ 内边距；框宽 = max(子图宽, 嵌套带宽) + 2×内边距。
     * 同层嵌套框从左到右按父节点（子图卡片）中心 x 排序，一行排开不换行：
     * x = max(父中心 − w/2, 左边界, 前框右边 + FRAME_GAP)（坐标相对本框左上角；左边界 = GRAPH_PAD）。
     * 返回帧的 x/y 为相对坐标，由 placeFrameAbsolute 在父框定位后折算到最外层坐标系。
     * 附带字段（超集，供渲染/箭头复用）：plan（子计划本体）、positions（框内子图节点位置表）。
     */
    function buildSubplanFrame(plan, newest, seenStack, manualPositions) {
      var path = textOf(plan.path)
      var parentKey = textOf(plan.parentNodeId)
      var depth = pathDepthOf(path)
      var stack = Array.isArray(seenStack) ? seenStack : []
      var capped = depth > GRAPH_SUBPLAN_MAX_DEPTH
      var cycled = stack.indexOf(path) >= 0
      var base = {
        path: path,
        planId: textOf(plan.planId),
        parentNodeId: parentKey,
        parentPath: textOf(plan.parentPath),
        status: textOf(plan.status),
        depth: depth,
        plan: plan,
      }
      if (capped || cycled) {
        // 帽 / 环：只出占位文本（不出标题条不出图——标题里的 planId 也不出现，口径同旧图侧占位行）。
        return {
          path: base.path, planId: base.planId, parentNodeId: base.parentNodeId, parentPath: base.parentPath,
          status: base.status, depth: depth, plan: plan,
          x: 0, y: 0, w: FRAME_NOTE_W, h: FRAME_NOTE_H, graphW: 0, graphH: 0,
          children: [], positions: null, capped: capped, cycled: !capped,
        }
      }
      var childNodes = Array.isArray(plan.nodes) ? plan.nodes : []
      var childEdges = Array.isArray(plan.edges) ? plan.edges : []
      var placed = layoutPositions(childNodes, childEdges)
      // T-U14i（B）：框内手动位置叠加（键 = frame.path + '|' + nodeId，与渲染层同口径 →
      // 从属箭头起点 / 框尺寸与卡片重算后的位置一致，不错位）。缺省（null）原样。
      if (manualPositions !== null && typeof manualPositions === 'object') {
        placed = applyManualPositions(placed, manualPositions, path, null)
      }
      var childFrames = []
      for (var c = 0; c < childNodes.length; c += 1) {
        var child = childNodes[c]
        if (child === null || typeof child !== 'object') continue
        var nested = newest[path + '|' + textOf(child.id)]
        if (nested === undefined) continue
        childFrames.push(buildSubplanFrame(nested, newest, stack.concat([path]), manualPositions))
      }
      // 同层排序：按父节点（本框子图卡片）中心 x 从左到右（稳定排序，同 x 保持声明序）。
      childFrames.sort(function (a, b) {
        var ax = (placed.positions[a.parentNodeId] || { x: 0 }).x
        var bx = (placed.positions[b.parentNodeId] || { x: 0 }).x
        return ax - bx
      })
      // 一行排开（不换行）：x = max(父中心 − w/2, 左边界 GRAPH_PAD, 前框右边 + FRAME_GAP)；
      // y = 带顶 = 标题条 + 内边距 + 子图高 + FRAME_GAP（相对本框左上角）。
      var prevRight = GRAPH_PAD - FRAME_GAP
      var bandRight = GRAPH_PAD
      var bandH = 0
      for (var f = 0; f < childFrames.length; f += 1) {
        var frame = childFrames[f]
        var center = (placed.positions[frame.parentNodeId] || { x: 0 }).x + GRAPH_BOX_W / 2
        var x = Math.max(center - frame.w / 2, GRAPH_PAD, prevRight + FRAME_GAP)
        frame.x = x
        frame.y = FRAME_TITLE_H + GRAPH_PAD + placed.graphH + FRAME_GAP
        prevRight = x + frame.w
        if (prevRight > bandRight) bandRight = prevRight
        if (frame.h > bandH) bandH = frame.h
      }
      var hasBand = childFrames.length > 0
      return {
        path: base.path, planId: base.planId, parentNodeId: base.parentNodeId, parentPath: base.parentPath,
        status: base.status, depth: depth, plan: plan,
        x: 0, y: 0,
        w: Math.max(placed.graphW, bandRight - GRAPH_PAD) + GRAPH_PAD * 2,
        h: FRAME_TITLE_H + GRAPH_PAD + placed.graphH + (hasBand ? FRAME_GAP + bandH : 0) + GRAPH_PAD,
        graphW: placed.graphW, graphH: placed.graphH,
        children: childFrames, positions: placed.positions, capped: false, cycled: false,
      }
    }

    /** T-U14c：帧定位折算——父框 x/y 定下后，把 children 的相对坐标递归平移到最外层坐标系。 */
    function placeFrameAbsolute(frame) {
      for (var i = 0; i < frame.children.length; i += 1) {
        var child = frame.children[i]
        child.x += frame.x
        child.y += frame.y
        placeFrameAbsolute(child)
      }
    }

    /** T-U14c：从属箭头收集——父卡片底边中点 → 子计划框顶边中点（占位帧不出箭头）。 */
    function collectFrameArrows(frame, arrows) {
      var contentX = frame.x + GRAPH_PAD
      var contentY = frame.y + FRAME_TITLE_H + GRAPH_PAD
      for (var i = 0; i < frame.children.length; i += 1) {
        var child = frame.children[i]
        var pos = frame.positions ? frame.positions[child.parentNodeId] : undefined
        if (pos !== undefined && !child.capped && !child.cycled) {
          arrows.push({
            fromPath: frame.path,
            fromNodeId: child.parentNodeId,
            toPath: child.path,
            x1: contentX + pos.x + GRAPH_BOX_W / 2,
            y1: contentY + pos.y + GRAPH_BOX_H,
            x2: child.x + child.w / 2,
            y2: child.y,
          })
        }
        if (!child.capped && !child.cycled) collectFrameArrows(child, arrows)
      }
    }

    /**
     * T-U14c：画布几何（全部展开口径）——顶层主图 + 挂在 originPath 名下各节点的子计划框带 + 从属箭头。
     * originPath = '/'（根图）或某子计划 path（下钻视图把该子计划当画布根）。
     * 顶层框行：y = 主图高 + FRAME_GAP，x = max(父中心 − w/2, 0, 前框右边 + FRAME_GAP)（左边界顶层为 0）。
     */
    function subplanFramesGeometry(nodes, edges, subplans, originPath, rootMetrics, manualPositions) {
      var root = rootMetrics !== null && typeof rootMetrics === 'object' ? rootMetrics : null
      var rootBoxW = root !== null && typeof root.boxW === 'number' ? root.boxW : GRAPH_BOX_W
      var rootBoxH = root !== null && typeof root.boxH === 'number' ? root.boxH : GRAPH_BOX_H
      var placed = layoutPositions(nodes, edges, root)
      // T-U14i（B）：手动位置双通道——显式第 6 参优先，root.manualPositions（subplanCanvasView 经
      // canvasMetrics 携带）次之；叠加先于框带几何 → 框行 y / 从属箭头起点 / parents 与卡片同口径。
      var manual =
        manualPositions !== null && manualPositions !== undefined && typeof manualPositions === 'object' && !Array.isArray(manualPositions)
          ? manualPositions
          : root !== null && root.manualPositions !== null && root.manualPositions !== undefined &&
            typeof root.manualPositions === 'object' && !Array.isArray(root.manualPositions)
            ? root.manualPositions
            : null
      if (manual !== null) {
        placed = applyManualPositions(placed, manual, originPath, root)
      }
      var newest = newestSubplanMap(subplans)
      var top = []
      for (var n = 0; n < nodes.length; n += 1) {
        var node = nodes[n]
        if (node === null || typeof node !== 'object') continue
        var plan = newest[originPath + '|' + textOf(node.id)]
        if (plan === undefined) continue
        top.push(buildSubplanFrame(plan, newest, [], manual))
      }
      top.sort(function (a, b) {
        var ax = (placed.positions[a.parentNodeId] || { x: 0 }).x
        var bx = (placed.positions[b.parentNodeId] || { x: 0 }).x
        return ax - bx
      })
      var prevRight = -FRAME_GAP
      var bandRight = 0
      var bandH = 0
      for (var t = 0; t < top.length; t += 1) {
        var frame = top[t]
        var center = (placed.positions[frame.parentNodeId] || { x: 0 }).x + rootBoxW / 2
        var x = Math.max(center - frame.w / 2, 0, prevRight + FRAME_GAP)
        frame.x = x
        frame.y = placed.graphH + FRAME_GAP
        prevRight = x + frame.w
        if (prevRight > bandRight) bandRight = prevRight
        if (frame.h > bandH) bandH = frame.h
        placeFrameAbsolute(frame)
      }
      var arrows = []
      for (var a = 0; a < top.length; a += 1) {
        var topFrame = top[a]
        var pos = placed.positions[topFrame.parentNodeId]
        if (pos !== undefined && !topFrame.capped && !topFrame.cycled) {
          arrows.push({
            fromPath: originPath,
            fromNodeId: topFrame.parentNodeId,
            toPath: topFrame.path,
            x1: pos.x + rootBoxW / 2,
            y1: pos.y + rootBoxH,
            x2: topFrame.x + topFrame.w / 2,
            y2: topFrame.y,
          })
        }
        collectFrameArrows(topFrame, arrows)
      }
      var parents = {}
      for (var p = 0; p < nodes.length; p += 1) {
        var node2 = nodes[p]
        if (node2 === null || typeof node2 !== 'object') continue
        if (newest[originPath + '|' + textOf(node2.id)] !== undefined) parents[node2.id] = true
      }
      var hasBand = top.length > 0
      return {
        root: { graphW: placed.graphW, graphH: placed.graphH, positions: placed.positions },
        frames: top,
        arrows: arrows,
        width: Math.max(placed.graphW, bandRight),
        height: placed.graphH + (hasBand ? FRAME_GAP + bandH : 0),
        parents: parents,
      }
    }

    /**
     * T-U14c：子计划框几何（纯函数、确定性；不接收 h）。
     * 根层 = 顶层主图布局（flowLayout + 同一套盒常量）；frames = 挂根节点名下各子计划框（嵌套 children
     * 坐标已折算到最外层坐标系；只画每个 (parentPath, parentNodeId) 的最新一次 attempt，历史 attempt 不画）。
     * 返回 { root, frames, arrows, width, height }（含超集字段 parents：根图中「名下有子计划」的节点集）。
     */
    function subplanFrames(runView) {
      var view = runView !== null && typeof runView === 'object' ? runView : {}
      return subplanFramesGeometry(
        Array.isArray(view.nodes) ? view.nodes : [],
        Array.isArray(view.edges) ? view.edges : [],
        Array.isArray(view.subplans) ? view.subplans : [],
        '/',
      )
    }

    /**
     * T-U14c：名下子计划焦点目标——(focusPath 域, nodeId) 名下最新 attempt 子计划的 path；没有 → null。
     * focusPath ''/'/' = 根域（父 path 记 '/'）。
     */
    function drillTargetOf(runView, nodeId, focusPath) {
      var view = runView !== null && typeof runView === 'object' ? runView : {}
      var subplans = Array.isArray(view.subplans) ? view.subplans : []
      var scope = pathTextOf(focusPath)
      var parentPath = scope === '' || scope === '/' ? '/' : scope
      var newest = newestSubplanMap(subplans)
      var plan = newest[parentPath + '|' + textOf(nodeId)]
      if (plan === undefined) return null
      var path = typeof plan.path === 'string' ? plan.path : ''
      if (path === '' || path === '/') return null
      return path
    }

    /**
     * T-U14c：焦点计划本体——focusPath 指向的子计划；''/'/'（根图）或焦点不存在 → null。
     * 同 path 多条取 attempt 最大、同 attempt 取数组靠后（与最新 attempt 口径一致）。
     */
    function focusPlanOf(runView, focusPath) {
      var view = runView !== null && typeof runView === 'object' ? runView : {}
      var scope = pathTextOf(focusPath)
      if (scope === '' || scope === '/') return null
      var subplans = Array.isArray(view.subplans) ? view.subplans : []
      var newest = null
      for (var i = 0; i < subplans.length; i += 1) {
        var plan = subplans[i]
        if (plan === null || typeof plan !== 'object') continue
        if (plan.path !== scope) continue
        if (newest === null) {
          newest = plan
          continue
        }
        var attempt = typeof plan.attempt === 'number' ? plan.attempt : 0
        var best = typeof newest.attempt === 'number' ? newest.attempt : 0
        if (attempt >= best) newest = plan
      }
      return newest
    }

    /**
     * T-U14c P2-①（异族复核）：有效焦点——focusPath 的计划仍存在时原样返回，否则 ''（根域）。
     * 渲染、面包屑、drillTargetOf 三处同用这一个值：焦点计划在刷新后从数据消失时，
     * 渲染回根图、面包屑不出现、根图卡片下钻按根域解析——不允许「看起来可点、点了没反应」。
     */
    function effectiveFocusOf(runView, focusPath) {
      var view = runView !== null && typeof runView === 'object' ? runView : {}
      var scope = pathTextOf(focusPath)
      if (scope === '' || scope === '/') return ''
      return focusPlanOf(view, scope) !== null ? scope : ''
    }

    /**
     * T-U14h：某层（'/' 根或子计划 path）的首个节点 id——下钻/面包屑后选中与检查器同步到该层
     * （原型下钻动作直接切到子层首节点语义）。层不存在/空层返回 ''。
     */
    function firstRunNodeIdAtPath(runView, focusPath) {
      var view = runView !== null && typeof runView === 'object' ? runView : {}
      var path = pathTextOf(focusPath)
      var plan = path === '/' || path === '' ? null : focusPlanOf(view, path)
      var nodes = plan === null ? (Array.isArray(view.nodes) ? view.nodes : []) : (Array.isArray(plan.nodes) ? plan.nodes : [])
      for (var i = 0; i < nodes.length; i += 1) {
        if (nodes[i] !== null && typeof nodes[i] === 'object') return textOf(nodes[i].id)
      }
      return ''
    }

    /**
     * T-U14c：面包屑——根图 + 逐段 path（label = 段名 = 父节点 id）。点任一级返回该层；
     * 第一项「根图」（path ''）= 回到全部展开。
     */
    function breadcrumbItems(runView, focusPath) {
      var scope = pathTextOf(focusPath)
      var items = [{ path: '', label: '根图' }]
      if (scope === '' || scope === '/') return items
      var segments = scope.split('/').filter(function (segment) {
        return segment !== ''
      })
      var cumulative = ''
      for (var i = 0; i < segments.length; i += 1) {
        cumulative += '/' + segments[i]
        items.push({ path: cumulative, label: segments[i] })
      }
      return items
    }

    /**
     * T-U14g r2（P1-b）：模板画布单层渲染——当前层带子计划的节点集（{nodeId:true}）。
     * 与 subplanFramesGeometry 的 parents 同构，但不画嵌套框：模板画布只画当前层节点 +
     * ▣ 徽标（点击下钻）；run 面仍走嵌套框语义（不变）。
     * @param {object} runView templateFlowView 输出（subplans 数组）
     * @param {string} originPath 当前层路径（根 '/' 或 '/parentId'…）
     * @returns {object|null} {nodeId:true} 映射；无匹配返回 {}
     */
    function subplanParentsAt(runView, originPath) {
      var view = runView !== null && typeof runView === 'object' ? runView : {}
      var subplans = Array.isArray(view.subplans) ? view.subplans : []
      var scope = pathTextOf(originPath)
      if (scope === '') scope = '/'
      var parents = {}
      for (var i = 0; i < subplans.length; i += 1) {
        var plan = subplans[i]
        if (plan === null || typeof plan !== 'object') continue
        if (pathTextOf(plan.parentPath) !== scope) continue
        parents[textOf(plan.parentNodeId)] = true
      }
      return parents
    }

    /**
     * B1/B2（T-U14b2）：只读流程图纯视图（FlowGraph 组件转调；主图画完后逐个画挂根节点名下子计划的子图，
     * 嵌套递归、深度帽 3 层；子图不嵌 React 缩放状态，跟随主图 zoom）。
     * @param {object} run projectRun 的 RunView
     * @param {number} zoom 主图缩放值
     * @param {Function} h React.createElement（或测试假 h）
     * @param {object} styles createStyles() 样式表（只用既有键）
     * @param {{ setZoom?: Function, wrapRef?: any, dragRef?: any }} [interactions] 组件交互（测试可省）
     */
    function flowGraphView(run, zoom, h, styles, interactions) {
      var view = run !== null && typeof run === 'object' ? run : {}
      var nodes = Array.isArray(view.nodes) ? view.nodes : []
      var edges = Array.isArray(view.edges) ? view.edges : []
      var inter = interactions !== null && typeof interactions === 'object' ? interactions : {}
      var setZoom = typeof inter.setZoom === 'function' ? inter.setZoom : function () {}
      var wrapRef = inter.wrapRef !== null && typeof inter.wrapRef === 'object' ? inter.wrapRef : { current: null }
      var dragRef = inter.dragRef !== null && typeof inter.dragRef === 'object' ? inter.dragRef : { current: null }
      if (nodes.length === 0) return null

      // T-U14c：dag 面 run 且有子计划 → 子图画布（单 SVG 全部展开 + 可下钻 + 从属箭头 + 面包屑）；
      // 其余（flow 面 / 无子计划）走下方原路径，输出保持逐字节不变。
      if (view.engineFace === 'dag' && Array.isArray(view.subplans) && view.subplans.length > 0) {
        return subplanCanvasView(view, zoom, h, styles, inter)
      }

      var mainOpts = { zoom: zoom, labelSubtitle: inter.labelSubtitle === true }
      if (view.templateMode === true) {
        mainOpts.templateVisual = true
        mainOpts.labelSubtitle = true
      }
      if (typeof inter.onNodeClick === 'function') {
        mainOpts.onNodeClick = inter.onNodeClick
        mainOpts.nodePath = '/'
      }
      // T-U14i（B）：手动位置叠加 + 节点拖动（模板/运行画布主路径；无注入时输出不变）。
      if (inter.manualPositions !== null && inter.manualPositions !== undefined && typeof inter.manualPositions === 'object' && !Array.isArray(inter.manualPositions)) {
        mainOpts.manualPositions = inter.manualPositions
      }
      if (inter.nodeDrag !== null && inter.nodeDrag !== undefined && typeof inter.nodeDrag === 'object') {
        mainOpts.nodeDrag = inter.nodeDrag
      }
      var main = graphElements(nodes, edges, mainOpts, h)
      var graphW = main.graphW
      var graphH = main.graphH

      function applyZoom(nextZoom, pointerX, pointerY) {
        var wrap = wrapRef.current
        var clamped = Math.max(view.templateMode === true ? 0.85 : 0.25, Math.min(2.5, nextZoom))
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
        dragRef.current = {
          x: event.clientX,
          y: event.clientY,
          left: wrap.scrollLeft,
          top: wrap.scrollTop,
          pointerId: event.pointerId,
          moved: false,
        }
        // 修复（2026-12-17）：pointerdown 时不得提前 setPointerCapture——捕获会把后续
        // pointerup/click 重定向到视口 div，SVG 节点卡片 <g onClick> 永远收不到 click。
        // 仅在 pointermove 位移超过 4px、确认进入拖拽平移后才捕获。
      }
      function onPointerMove(event) {
        var drag = dragRef.current
        var wrap = wrapRef.current
        if (!drag || !wrap) return
        if (drag.pointerId !== undefined && event.pointerId !== undefined && drag.pointerId !== event.pointerId) return
        var dx = event.clientX - drag.x
        var dy = event.clientY - drag.y
        if (!drag.moved) {
          if (Math.abs(dx) < 4 && Math.abs(dy) < 4) return
          drag.moved = true
          if (drag.pointerId !== undefined && typeof event.currentTarget.setPointerCapture === 'function') {
            try {
              event.currentTarget.setPointerCapture(drag.pointerId)
            } catch (error) {
              /* pointer no longer active */
            }
          }
        }
        wrap.scrollLeft = drag.left - dx
        wrap.scrollTop = drag.top - dy
      }
      function onPointerUp(event) {
        var drag = dragRef.current
        if (drag && drag.moved && drag.pointerId !== undefined && event && event.currentTarget && typeof event.currentTarget.releasePointerCapture === 'function') {
          try {
            event.currentTarget.releasePointerCapture(drag.pointerId)
          } catch (error) {
            /* already released */
          }
        }
        dragRef.current = null
      }

      // B1：主图画完后，逐个画「挂根节点名下（parentPath === '/'）子计划」的子图（run.nodes 序）。
      var subBlocks = []
      for (var rootIndex = 0; rootIndex < nodes.length; rootIndex += 1) {
        var rootNode = nodes[rootIndex]
        if (rootNode === null || typeof rootNode !== 'object') continue
        var block = subplanGraphBlocks(view.subplans, zoom, h, styles, '/', textOf(rootNode.id), 0)
        if (block !== null) subBlocks.push(block)
      }

      return h(
        'div',
        { style: styles.section },
        h(
          'div',
          { style: styles.sectionTitle },
          // T-U14g 视觉复核：模板模式标题不带「只读/缩放」（无运行态语义，与子图画布口径一致）。
          view.templateMode === true
            ? '模板流程图（' + nodes.length + ' 节点 / ' + edges.length + ' 边）'
            : '流程图（只读 · ' + nodes.length + ' 节点 / ' + edges.length + ' 边 · 缩放 ' + Math.round(zoom * 100) + '%）',
        ),
        h(
          'div',
          { style: styles.graphToolbar },
          h('button', { type: 'button', style: styles.graphBtn, onClick: function () { applyZoom(zoom / 1.2) } }, '缩小 −'),
          h('button', { type: 'button', style: styles.graphBtn, onClick: function () { applyZoom(zoom * 1.2) } }, '放大 ＋'),
          h('button', { type: 'button', style: styles.graphBtn, onClick: fitWidth }, '适应宽度'),
          h('button', { type: 'button', style: styles.graphBtn, onClick: function () { setZoom(1) } }, '100%'),
          // T-U14g r2（P1-a）：模板画布工具栏常显当前缩放%（默认 100%，无挂载自动缩放）。
          view.templateMode === true
            ? h('span', { style: styles.dim }, '缩放 ' + Math.round(zoom * 100) + '%')
            : null,
          h(
            'span',
            { style: styles.dim },
            view.templateMode === true
              ? 'Ctrl/⌘+滚轮 缩放 · 点节点查看/编辑属性'
              : 'Ctrl/⌘+滚轮 缩放 · 拖拽平移 · 虚线=未走的边',
          ),
          // T-U14i（C/D）：画布工具栏附加节点（上下/左右布局切换 + 重置布局，调用方经 inter 注入）。
          inter.toolbarExtra !== null && inter.toolbarExtra !== undefined ? inter.toolbarExtra : null,
        ),
        // T-U14g 视觉复核：模板模式（flow 面模板态）无运行态语义——隐藏运行图例。
        view.templateMode === true
          ? null
          : h(
              'div',
              { style: styles.graphLegend },
              h('span', null, '● 成功'),
              h('span', null, '● 失败'),
              h('span', null, '● 跳过'),
              h('span', null, '● 运行中/待执行'),
              h('span', { style: { opacity: 0.9 } }, '—— 已走边（品牌色实线+实心箭头）'),
              h('span', { style: { opacity: 0.9 } }, '┄┄ 未走边（灰色虚线+空心箭头）'),
              // PR-04b（T-C5）：有回边才追加图例行（无回边图渲染输出保持逐字节不变）。
              hasBackEdges(view)
                ? h('span', { style: { opacity: 0.9 } }, '┈┈ 回边（琥珀色虚线弧 + ×次数/≤上限）')
                : null,
              h('span', null, '类型：会话 / 条件 / 汇聚 / 代码 / 判定 / 人工门禁 / 起终点'),
            ),
        h(
          'div',
          {
            ref: wrapRef,
            // T-U14g 视觉修正：调用方可透传 viewportStyle（模板画布限高首屏可见）；
            // 未透传时保持原 styles.graphViewport（flow_* 面输出逐字节不变）。
            style:
              inter.viewportStyle !== null && typeof inter.viewportStyle === 'object'
                ? Object.assign({}, styles.graphViewport, inter.viewportStyle)
                : styles.graphViewport,
            onWheel: onWheel,
            onPointerDown: onPointerDown,
            onPointerMove: onPointerMove,
            onPointerUp: onPointerUp,
            onPointerCancel: onPointerUp,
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
                // PR-04b（T-C5）：回边专用箭头（琥珀实心）；仅当该视图存在回边时输出——
                // 无回环旧 run 的 defs 与既有黄金回放逐字节一致（零变化红线）。
                hasBackEdges(view)
                  ? h(
                      'marker',
                      { id: 'flow-panel-arrow-back', markerWidth: 8, markerHeight: 8, refX: 6, refY: 3, orient: 'auto' },
                      h('path', { d: 'M0,0 L6,3 L0,6 z', fill: tv(TOKENS.warn) }),
                    )
                  : null,
              ),
              main.children,
            ),
          ),
        ),
        subBlocks,
      )
    }

    /** PR-04b（T-C5）：视图（根层 edges + 子计划层 edges）是否含回边（图例行按需出现）。 */
    function hasBackEdges(view) {
      if (view === null || typeof view !== 'object') return false
      var list = Array.isArray(view.edges) ? view.edges : []
      for (var i = 0; i < list.length; i += 1) {
        if (list[i] !== null && typeof list[i] === 'object' && list[i].back === true) return true
      }
      var subplans = Array.isArray(view.subplans) ? view.subplans : []
      for (var k = 0; k < subplans.length; k += 1) {
        var plan = subplans[k]
        if (plan === null || typeof plan !== 'object' || !Array.isArray(plan.edges)) continue
        for (var e = 0; e < plan.edges.length; e += 1) {
          if (plan.edges[e] !== null && typeof plan.edges[e] === 'object' && plan.edges[e].back === true) return true
        }
      }
      return false
    }

    /**
     * PR-04b（T-C5）：从事件尾派生回环事实（纯函数；数据源 = panel 事件端点 EventRow 数组——
     * `type` + `payloadPreview`(JSON 字符串)，与 EventRow 渲染同一形状）。
     * 只解析 cycle/rearm、cycle/exit、edge/selected 三类事件；payloadPreview 非法 JSON 容错跳过。
     * 分层口径与内核根表隔离一致：payload.path 非字符串或 '/' → 根层；字符串子路径按该 path 分桶
     * （子计划帧内回环归帧层，不污染根层）。
     * 事件形状（内核 PR-04 落账）：cycle/rearm {regionId,iteration,traversals}、
     * cycle/exit {regionId,iterations,traversals,reason}、edge/selected 回边恒带 traversal 键
     * （非回边永无 → 回边判定金标准）。
     * @returns {{ byPath: {'/': {regions:[], backEdges:{}}, '<path>': …}, hasCycles: boolean }}
     *  regions 元素：{regionId,status:'active'|'exited',iteration?,iterations?,traversals,reason?,maxTraversals?}
     *  maxTraversals 仅在 exit reason='traversal-cap' 时可推知（退出时 traversals 恰为上限值）。
     */
    function deriveCycleFacts(events) {
      var byPath = {}
      function bucketOf(pathKey) {
        if (byPath[pathKey] === undefined) byPath[pathKey] = { regions: [], backEdges: {} }
        return byPath[pathKey]
      }
      var list = Array.isArray(events) ? events : []
      for (var i = 0; i < list.length; i += 1) {
        var event = list[i]
        if (event === null || typeof event !== 'object') continue
        var type = event.type
        if (type !== 'cycle/rearm' && type !== 'cycle/exit' && type !== 'edge/selected') continue
        var payload = null
        if (typeof event.payloadPreview === 'string' && event.payloadPreview !== '') {
          try {
            payload = JSON.parse(event.payloadPreview)
          } catch (error) {
            payload = null
          }
        }
        if (payload === null || typeof payload !== 'object') continue
        var rawPath = typeof payload.path === 'string' && payload.path !== '' ? payload.path : '/'
        var bucket = bucketOf(rawPath)
        if (type === 'edge/selected') {
          // 回边判定：traversal 键存在（内核只对回边 stamp 1-based 次数）或 reason 是回边专属闭集值。
          var isBack =
            (typeof payload.traversal === 'number' && Number.isFinite(payload.traversal)) ||
            payload.reason === 'loop' ||
            payload.reason === 'traversal-cap'
          if (!isBack) continue
          var key = String(payload.from) + '->' + String(payload.to)
          var entry = bucket.backEdges[key]
          if (entry === undefined) {
            entry = { from: payload.from, to: payload.to, traversed: 0, traversals: 0, selected: false }
            bucket.backEdges[key] = entry
          }
          if (payload.selected === true) {
            entry.traversed += 1
            entry.traversals = entry.traversed
            entry.selected = true
          } else {
            entry.selected = false
          }
          continue
        }
        var regionId = payload.regionId !== undefined && payload.regionId !== null ? String(payload.regionId) : null
        if (regionId === null) continue
        var region = null
        for (var r = 0; r < bucket.regions.length; r += 1) {
          if (bucket.regions[r].regionId === regionId) {
            region = bucket.regions[r]
            break
          }
        }
        if (region === null) {
          region = { regionId: regionId, status: 'active', traversals: 0 }
          bucket.regions.push(region)
        }
        if (type === 'cycle/rearm') {
          region.status = 'active'
          region.traversals = typeof payload.traversals === 'number' ? payload.traversals : region.traversals
          if (typeof payload.iteration === 'number') region.iteration = payload.iteration
          delete region.reason
          delete region.iterations
        } else {
          region.status = 'exited'
          region.traversals = typeof payload.traversals === 'number' ? payload.traversals : region.traversals
          if (typeof payload.iterations === 'number') region.iterations = payload.iterations
          if (typeof payload.reason === 'string' && payload.reason !== '') region.reason = payload.reason
          // 上限推断：traversal-cap 退出时 traversals 恰等于 maxTraversals（域先耗尽次数再退出）。
          if (region.reason === 'traversal-cap') region.maxTraversals = region.traversals
        }
      }
      var hasCycles = false
      for (var pathKey in byPath) {
        if (byPath[pathKey].regions.length > 0 || Object.keys(byPath[pathKey].backEdges).length > 0) {
          hasCycles = true
          break
        }
      }
      return { byPath: byPath, hasCycles: hasCycles }
    }

    /**
     * PR-04b（T-C5）：把派生的回环事实叠加进 RunView（纯函数，浅拷贝；原 run 不被改动）。
     * 根层 edges + subplans[].edges 中命中「事件派生回边」或「结构兜底闭环边」的边加
     * {back:true, traversals, maxTraversals?}；其余边保持原引用（无回环 run 输出形状与
     * 旧版逐字节一致——只有 regions 非空时才挂 cycles 键）。
     */
    function attachBackEdgeFacts(runView, cycleFacts) {
      var run = runView !== null && typeof runView === 'object' ? runView : {}
      var facts = cycleFacts !== null && typeof cycleFacts === 'object' && cycleFacts.byPath !== undefined ? cycleFacts : { byPath: {} }
      function enrichEdges(edges, pathKey) {
        if (!Array.isArray(edges) || edges.length === 0) return edges
        var bucket = facts.byPath[pathKey]
        var backEdges = bucket !== undefined ? bucket.backEdges : null
        var structural = classifyBackEdges(edges)
        var changed = false
        var next = edges.map(function (edge) {
          if (edge === null || typeof edge !== 'object') return edge
          if (edge.back === true) return edge
          var key = edgeKeyOf(edge)
          var known = backEdges !== null ? backEdges[key] : undefined
          var isStructural = structural[key] === true
          if (known !== undefined && known !== null) {
            changed = true
            var enriched = Object.assign({}, edge, { back: true, traversals: known.traversals })
            return enriched
          }
          if (isStructural) {
            changed = true
            return Object.assign({}, edge, { back: true })
          }
          return edge
        })
        return changed ? next : edges
      }
      var edges = enrichEdges(run.edges, '/')
      var subplans = Array.isArray(run.subplans) ? run.subplans : null
      var subplansChanged = false
      var nextSubplans = null
      if (subplans !== null) {
        nextSubplans = subplans.map(function (plan) {
          if (plan === null || typeof plan !== 'object') return plan
          var planEdges = enrichEdges(plan.edges, typeof plan.path === 'string' && plan.path !== '' ? plan.path : null)
          if (planEdges === plan.edges) return plan
          subplansChanged = true
          return Object.assign({}, plan, { edges: planEdges })
        })
      }
      var rootBucket = facts.byPath['/']
      var regions = rootBucket !== undefined ? rootBucket.regions : null
      var next = Object.assign({}, run)
      if (edges !== run.edges) next.edges = edges
      if (subplansChanged) next.subplans = nextSubplans
      if (regions !== null && regions.length > 0) next.cycles = regions
      return next
    }

    /**
     * PR-04b（T-C5）：回环摘要行（纯函数，Detail 渲染与离线断言共用）。
     * 输入 deriveCycleFacts 的 region（active/exited + traversals/iterations/iteration/reason），
     * 输出人类可读单行：'cycle-0 · 回环中 · 已走 2 次（上限 2）· 第 3 轮' /
     * 'cycle-0 · 已出口 · 已走 2 次（上限 2）· 共 3 轮 · 回边条件不成立'。
     */
    function cycleRegionLine(region) {
      if (region === null || typeof region !== 'object') return ''
      var parts = []
      parts.push(String(region.regionId !== undefined && region.regionId !== null ? region.regionId : '?'))
      var status = region.status === 'exited' ? '已出口' : '回环中'
      parts.push(status)
      var traversals = typeof region.traversals === 'number' ? region.traversals : 0
      var maxKnown = typeof region.maxTraversals === 'number' ? region.maxTraversals : null
      parts.push('已走 ' + traversals + ' 次' + (maxKnown !== null ? '（上限 ' + maxKnown + '）' : ''))
      if (region.status === 'exited' && typeof region.iterations === 'number') {
        parts.push('共 ' + region.iterations + ' 轮')
      } else if (typeof region.iteration === 'number') {
        parts.push('第 ' + region.iteration + ' 轮')
      }
      if (region.status === 'exited' && typeof region.reason === 'string' && region.reason !== '') {
        parts.push(cycleExitReasonText(region.reason))
      }
      return parts.join(' · ')
    }

    /** PR-04b（T-C5）：退出原因人类可读映射（reason 闭集 condition|traversal-cap|skipped|failed）。 */
    function cycleExitReasonText(reason) {
      if (reason === 'condition') return '回边条件不成立'
      if (reason === 'traversal-cap') return '达到次数上限'
      if (reason === 'skipped') return '判定源被跳过'
      if (reason === 'failed') return '判定源失败'
      return String(reason)
    }

    /**
     * 模板（playbook）记录 → 只读流程图视图。
     * 模板的 flow DSL 没有运行态；节点 status 统一为 'template'（图形只读展示），
     * label 取节点 title/name，配合 FlowGraph labelSubtitle 显示在卡片副标题。
     */
    function templateFlowView(template, selectedNodeId, selectedNodePath) {
      var record = template !== null && typeof template === 'object' ? template : {}
      var flow = record.flow !== null && typeof record.flow === 'object' ? record.flow : {}
      var rawNodes = Array.isArray(flow.nodes) ? flow.nodes : []
      var rawEdges = Array.isArray(flow.edges) ? flow.edges : []
      // T-U14f：可选选中节点 id（第二参缺省/空时输出与旧版逐字节一致——tu14d-4 deepEqual 锚）。
      // 复核 P2-③：第三参 = 选中节点 path（'/' = 根层，'/父/子' = 子计划层）；提供时 id+path 双匹配，
      // 根层/子计划同名节点不再双双高亮；缺省仅按 id（兼容旧行为）。
      var selectedId = typeof selectedNodeId === 'string' && selectedNodeId !== '' ? selectedNodeId : null
      var selectedPath =
        typeof selectedNodePath === 'string' && selectedNodePath !== '' ? selectedNodePath : null
      function nodeIsSelected(id, nodePath) {
        if (selectedId === null || id !== selectedId) return false
        if (selectedPath === null) return true
        return nodePath === selectedPath
      }

      function templateNodeLabel(item, fallbackId) {
        if (typeof item.label === 'string' && item.label !== '') return item.label
        if (typeof item.title === 'string' && item.title !== '') return item.title
        if (typeof item.name === 'string' && item.name !== '') return item.name
        return fallbackId
      }
      function subplanOfNode(item) {
        var cfg = item !== null && typeof item === 'object' ? item.config : null
        var sub = cfg !== null && typeof cfg === 'object' ? cfg.subplan : null
        return sub !== null && typeof sub === 'object' && Array.isArray(sub.nodes) ? sub : null
      }
      function subplanNodesOf(rawList, framePath) {
        var out = []
        for (var s = 0; s < rawList.length; s += 1) {
          var child = rawList[s]
          if (child === null || typeof child !== 'object') continue
          var childId = child.id !== undefined && child.id !== null ? String(child.id) : 'node-' + s
          // 子节点 path = 所属子计划帧 path（与 templateNodeListAtPath/templateNodeAt 同源：
          // 「/a」即 a 的子计划内的节点清单；嵌套子计划的帧路径递归拼接）。
          if (nodeIsSelected(childId, framePath)) {
            var childEntry = {
              id: childId,
              type: child.type,
              status: 'template',
              attempts: 0,
              label: templateNodeLabel(child, childId),
              title: templateNodeLabel(child, childId),
              selected: true,
            }
            var childSub = subplanOfNode(child)
            if (childSub !== null) childEntry.subplanNodeCount = childSub.nodes.length
            out.push(childEntry)
          } else {
            var childPlain = {
              id: childId,
              type: child.type,
              status: 'template',
              attempts: 0,
              label: templateNodeLabel(child, childId),
              title: templateNodeLabel(child, childId),
            }
            var childSubPlain = subplanOfNode(child)
            if (childSubPlain !== null) childPlain.subplanNodeCount = childSubPlain.nodes.length
            out.push(childPlain)
          }
        }
        return out
      }
      function subplanEdgesOf(rawList) {
        var out = []
        for (var e = 0; e < rawList.length; e += 1) {
          var childEdge = rawList[e]
          if (childEdge === null || typeof childEdge !== 'object') continue
          // PR-04b（T-C5）：回边字段透传（back/maxTraversals/when）——非回边输出形状与旧版逐字节一致。
          var childEntry = { from: childEdge.from, to: childEdge.to, selected: false }
          if (childEdge.back === true) {
            childEntry.back = true
            if (typeof childEdge.maxTraversals === 'number' && Number.isFinite(childEdge.maxTraversals) && childEdge.maxTraversals >= 1) {
              childEntry.maxTraversals = childEdge.maxTraversals
            }
            if (typeof childEdge.when === 'string' && childEdge.when !== '') childEntry.when = childEdge.when
          }
          out.push(childEntry)
        }
        return out
      }

      var subplans = []
      var seenSubplans = {}
      function collectSubplans(nodeList, parentPath) {
        if (!Array.isArray(nodeList)) return
        for (var k = 0; k < nodeList.length; k += 1) {
          var item = nodeList[k]
          if (item === null || typeof item !== 'object') continue
          var sub = subplanOfNode(item)
          if (sub === null) continue
          var parentId = item.id !== undefined && item.id !== null ? String(item.id) : 'node-' + k
          var planPath = parentPath === '/' ? '/' + parentId : parentPath + '/' + parentId
          if (seenSubplans[planPath] === true) continue
          seenSubplans[planPath] = true
          subplans.push({
            planId: parentId + '#1',
            parentPath: parentPath,
            parentNodeId: parentId,
            path: planPath,
            status: 'template',
            attempt: 1,
            nodes: subplanNodesOf(sub.nodes, planPath),
            edges: subplanEdgesOf(Array.isArray(sub.edges) ? sub.edges : []),
          })
          collectSubplans(sub.nodes, planPath)
        }
      }
      collectSubplans(rawNodes, '/')

      var nodes = []
      for (var i = 0; i < rawNodes.length; i += 1) {
        var item = rawNodes[i]
        if (item === null || typeof item !== 'object') continue
        var id = item.id !== undefined && item.id !== null ? String(item.id) : 'node-' + i
        var label = templateNodeLabel(item, id)
        var entry = { id: id, type: item.type, status: 'template', attempts: 0, label: label, title: label }
        var subplanHere = subplanOfNode(item)
        if (subplanHere !== null) entry.subplanNodeCount = subplanHere.nodes.length
        if (nodeIsSelected(id, '/')) entry.selected = true
        nodes.push(entry)
      }
      var edges = []
      for (var j = 0; j < rawEdges.length; j += 1) {
        var edge = rawEdges[j]
        if (edge === null || typeof edge !== 'object') continue
        // PR-04b（T-C5）：根层回边字段透传（同 subplanEdgesOf；模板 JSON 编辑器可写 back/maxTraversals
        // → 预览画布即渲染回边弧线与 ≤N 标签；非回边输出形状与旧版逐字节一致）。
        var edgeEntry = { from: edge.from, to: edge.to, selected: false }
        if (edge.back === true) {
          edgeEntry.back = true
          if (typeof edge.maxTraversals === 'number' && Number.isFinite(edge.maxTraversals) && edge.maxTraversals >= 1) {
            edgeEntry.maxTraversals = edge.maxTraversals
          }
          if (typeof edge.when === 'string' && edge.when !== '') edgeEntry.when = edge.when
        }
        edges.push(edgeEntry)
      }
      return {
        runId: record.id !== undefined && record.id !== null ? String(record.id) : 'template',
        flowId: flow.id !== undefined && flow.id !== null ? String(flow.id) : record.flowId !== undefined && record.flowId !== null ? String(record.flowId) : '',
        flowName:
          flow.title !== undefined && flow.title !== null
            ? String(flow.title)
            : flow.name !== undefined && flow.name !== null
              ? String(flow.name)
              : record.name !== undefined && record.name !== null
                ? String(record.name)
                : '',
        engineFace: subplans.length > 0 ? 'dag' : 'flow',
        status: 'template',
        templateMode: true,
        nodes: nodes,
        edges: edges,
        subplans: subplans,
      }
    }

    /** 模板 JSON 安全序列化（只进文本子节点；序列化失败返回空串，不抛）。 */
    function templateJsonText(value) {
      try {
        var text = JSON.stringify(value, null, 2)
        return typeof text === 'string' ? text : ''
      } catch (error) {
        return ''
      }
    }

    /** 模板节点定位（path='/' 根层；否则逐段下钻 config.subplan.nodes）。 */
    function templateNodeListAtPath(flow, path) {
      var nodes = flow !== null && typeof flow === 'object' && Array.isArray(flow.nodes) ? flow.nodes : []
      var text = typeof path === 'string' && path !== '' ? path : '/'
      var parts = text.split('/').filter(function (part) { return part !== '' })
      for (var i = 0; i < parts.length; i += 1) {
        var found = null
        for (var j = 0; j < nodes.length; j += 1) {
          if (nodes[j] && String(nodes[j].id) === parts[i]) {
            found = nodes[j]
            break
          }
        }
        if (found === null) return null
        var cfg = found.config && typeof found.config === 'object' ? found.config : null
        var sub = cfg && cfg.subplan && typeof cfg.subplan === 'object' ? cfg.subplan : null
        nodes = sub && Array.isArray(sub.nodes) ? sub.nodes : []
      }
      return nodes
    }

    function templateNodeAt(flow, nodeId, path) {
      var nodes = templateNodeListAtPath(flow, path)
      if (nodes === null) return null
      for (var i = 0; i < nodes.length; i += 1) {
        if (nodes[i] && String(nodes[i].id) === String(nodeId)) return nodes[i]
      }
      return null
    }

    /** T-U14h：模板某层首节点 id（下钻/面包屑同步选中；层不存在或为空返回 ''）。 */
    function firstTemplateNodeIdAtPath(flow, path) {
      var nodes = templateNodeListAtPath(flow, path)
      if (nodes === null) return ''
      for (var i = 0; i < nodes.length; i += 1) {
        if (nodes[i] && nodes[i].id !== undefined && nodes[i].id !== null && String(nodes[i].id) !== '') return String(nodes[i].id)
      }
      return ''
    }

    /** 用 nextNode 替换模板内指定节点（深拷贝；节点 id 不可改变）。找不到返回 null。 */
    function replaceTemplateNode(flow, nodeId, path, nextNode) {
      var cloned
      try {
        cloned = JSON.parse(JSON.stringify(flow))
      } catch (error) {
        return null
      }
      var nodes = templateNodeListAtPath(cloned, path)
      if (nodes === null) return null
      for (var i = 0; i < nodes.length; i += 1) {
        if (nodes[i] && String(nodes[i].id) === String(nodeId)) {
          nodes[i] = nextNode
          return cloned
        }
      }
      return null
    }

    /**
     * T-U14f：模板节点字段合并（节点编辑「字段轨」用）——深拷贝 node 后按 fields 覆写；
     * 空串 / null / undefined 值视为删键；fields.id 与 node.id 不一致时拒绝（返回 null，id 拒改）。
     * 纯函数：不改入参、不抛、可离线驱动。
     */
    function mergeTemplateNodeFields(node, fields) {
      if (node === null || typeof node !== 'object' || Array.isArray(node)) return null
      if (fields === null || typeof fields !== 'object' || Array.isArray(fields)) return null
      var nodeId = node.id === undefined || node.id === null ? '' : String(node.id)
      if (fields.id !== undefined && fields.id !== null && String(fields.id) !== nodeId) return null
      var cloned
      try {
        cloned = JSON.parse(JSON.stringify(node))
      } catch (error) {
        return null
      }
      var keys = Object.keys(fields)
      for (var i = 0; i < keys.length; i += 1) {
        var key = keys[i]
        if (key === 'id') continue
        var value = fields[key]
        if (value === '' || value === null || value === undefined) {
          if (Object.prototype.hasOwnProperty.call(cloned, key)) delete cloned[key]
          continue
        }
        cloned[key] = value
      }
      return cloned
    }

    /**
     * T-U14f：模板全节点清单（详情页「节点速选行」数据源）——根层 + 递归子计划层，
     * 每项 { path, node }；path 语义与 templateNodeListAtPath 一致（'/' 为根层）。
     * 成环守卫按 path 去重；纯函数。
     */
    function templateNodeEntries(flow) {
      var out = []
      var flowObj = flow !== null && typeof flow === 'object' ? flow : {}
      var seen = {}
      function walk(currentPath) {
        if (seen[currentPath] === true) return
        seen[currentPath] = true
        var list = templateNodeListAtPath(flowObj, currentPath)
        if (list === null) return
        for (var i = 0; i < list.length; i += 1) {
          var node = list[i]
          if (node === null || typeof node !== 'object') continue
          out.push({ path: currentPath, node: node })
          var cfg = node.config !== null && typeof node.config === 'object' ? node.config : null
          var sub = cfg !== null && typeof cfg === 'object' && cfg.subplan !== null && typeof cfg.subplan === 'object' ? cfg.subplan : null
          if (sub !== null && Array.isArray(sub.nodes)) {
            var childPath = currentPath === '/' ? '/' + String(node.id) : currentPath + '/' + String(node.id)
            walk(childPath)
          }
        }
      }
      walk('/')
      return out
    }

    /**
     * T-U14f：草稿保护判定（纯函数）——同一模板的远端刷新（key 变化）撞上未保存草稿时，
     * 详情页不得静默清空草稿，改为提示「模板已在别处更新」；key 形如 '<id>|<updatedAt>'。
     */
    function templateDraftConflict(prevKey, nextKey, dirty) {
      if (typeof prevKey !== 'string' || typeof nextKey !== 'string') return false
      if (prevKey === '' || nextKey === '' || prevKey === nextKey) return false
      var prevId = String(prevKey.split('|')[0])
      var nextId = String(nextKey.split('|')[0])
      return prevId === nextId && dirty === true
    }

    /**
     * T-U14g：结构化节点检查器字段矩阵（纯函数；测试缝 __templatePanel.nodeInspectorGroups）。
     * 按节点 type 返回五组行描述（基础信息 / 提示词与输入 / 模型与执行 / 输出与抽取 / 高级）；
     * 行 = { path, label, kind, value, options? }，kind ∈ readonly | text | number | textarea | json | select | readonlyJson。
     * 已知键按矩阵分到前四组；config / 节点顶层的未知键落入「高级」原文 JSON 兜底行（不丢键）。
     * 默认只显示有值行（P0-2：空占位不常显）；未设置的已知键收进该组 hiddenRows，UI 提供
     * 「显示全部已知键（N）」展开；未知键行随键消失（JSON 轨兜底补回）。
     * 第三参 options.includeEmpty=true → 全矩阵行常显（兼容/测试口径）。
     * agentOptions 容器读取 node.agentOptions ?? node.config.agentOptions（DSH 五键闭集）。
     * 可选第二参 path（选中路径）→ 基础信息组追加 path 只读行（'/' 根层）。
     * 通用执行键（executor/retry/onError/timeoutMs/maxResultBytes）折叠进「模型与执行」组
     * commonRows 小节（§5.2：全 type 折叠进本组「通用执行键」，默认收起不常显空占位）。
     */
    var INSPECTOR_EFFORTS = Object.freeze(['', 'off', 'low', 'high', 'max'])
    var INSPECTOR_SESSION_MODES = Object.freeze(['', 'caller', 'continuable'])
    var INSPECTOR_ON_INVALID = Object.freeze(['', 'fallback', 'retry-once', 'fail'])
    // T-U14g r2（P2a）：subplan.onChildFailed 三形状（引擎闭集 fail/degrade/ask）。
    var INSPECTOR_ON_CHILD_FAILED = Object.freeze(['', 'fail', 'degrade', 'ask'])
    var INSPECTOR_AGENT_KEYS = Object.freeze(['provider', 'model', 'reasoningEffort', 'maxTokens', 'subagentDepth'])
    var INSPECTOR_TOP_KEYS = Object.freeze(['id', 'type', 'title', 'name', 'prompt', 'config', 'outputSchema', 'agentOptions', 'io'])
    // T-U14g r2（P2a）：outputPolicy 归入已知通用执行键（不再落高级未知键兜底）。
    var INSPECTOR_CONFIG_COMMON = Object.freeze(['executor', 'retry', 'onError', 'timeoutMs', 'requireVars', 'maxResultBytes', 'outputPolicy'])
    var INSPECTOR_CONFIG_BY_TYPE = Object.freeze({
      // T-U15a-b（PR-03b）：config.skills 是 session 已知键（技能模板选择器分区管理），
      // 不落高级未知键兜底（无专用检查器行——编辑入口在技能分区）。
      session: ['prompt', 'agentOptions', 'cwd', 'sessionMode', 'outputSchema', 'outputExtract', 'simulate', 'output', 'sessionId', 'skills'],
      code: ['expr', 'fn', 'set'],
      condition: ['test'],
      join: ['mode'],
      end: ['value'],
      judge: ['prompt', 'rubric', 'choices', 'labels', 'minConfidence', 'onInvalid', 'fallbackVar', 'agentOptions'],
      human_gate: ['prompt', 'choices', 'amendVarWhitelist', 'onTimeout', 'onReject', 'sideEffects'],
      loop: ['maxIterations', 'times'],
      start: [],
    })

    /**
     * 行值解析：agentOptions.k → 容器（顶层或 config）；config.subplan.k → 声明子计划内键
     * （T-U14g r2 P2a）；config.k → node.config.k；其余 → node.k。
     */
    function inspectorPathValue(node, path) {
      if (node === null || typeof node !== 'object') return undefined
      if (path.indexOf('agentOptions.') === 0) {
        var container = node.agentOptions
        if (container === undefined && node.config !== null && typeof node.config === 'object') {
          container = node.config.agentOptions
        }
        if (container === null || typeof container !== 'object') return undefined
        return container[path.slice('agentOptions.'.length)]
      }
      if (path.indexOf('config.subplan.') === 0) {
        if (node.config === null || typeof node.config !== 'object') return undefined
        var subplanContainer = node.config.subplan
        if (subplanContainer === null || typeof subplanContainer !== 'object') return undefined
        return subplanContainer[path.slice('config.subplan.'.length)]
      }
      if (path.indexOf('config.') === 0) {
        if (node.config === null || typeof node.config !== 'object') return undefined
        return node.config[path.slice('config.'.length)]
      }
      return node[path]
    }

    /**
     * 行值写入（草稿副本上）：'' → 删除键并清理空容器；agentOptions 保持顶层/config 双落点；
     * config.subplan.k（T-U14g r2 P2a）只删键——不删空 subplan 容器（保留声明，JSON 轨可续编辑）。
     */
    function applyInspectorSet(target, path, value) {
      if (target === null || typeof target !== 'object') return
      var container = null
      var key = path
      if (path.indexOf('agentOptions.') === 0) {
        key = path.slice('agentOptions.'.length)
        container = target.agentOptions
        if (container === undefined && target.config !== null && typeof target.config === 'object') {
          container = target.config.agentOptions
        }
        if (value !== '' && (container === null || container === undefined)) {
          container = {}
          if (target.agentOptions !== undefined) target.agentOptions = container
          else {
            if (target.config === null || typeof target.config !== 'object' || Array.isArray(target.config)) {
              target.config = {}
            }
            target.config.agentOptions = container
          }
        }
      } else if (path.indexOf('config.subplan.') === 0) {
        key = path.slice('config.subplan.'.length)
        if (target.config === null || typeof target.config !== 'object') return
        container = target.config.subplan
        if (value !== '' && (container === null || container === undefined)) {
          container = {}
          target.config.subplan = container
        }
        if (value === '') {
          // subplan 声明容器即使删空也保留（与通用 config 键的空容器清理语义不同）。
          if (container === null || container === undefined) return
          delete container[key]
          return
        }
        container[key] = value
        return
      } else if (path.indexOf('config.') === 0) {
        key = path.slice('config.'.length)
        container = target.config
        if (value !== '' && (container === null || container === undefined)) {
          container = {}
          target.config = container
        }
      } else {
        container = target
      }
      if (value === '') {
        if (container === null || container === undefined) return
        delete container[key]
        if (container !== target && Object.keys(container).length === 0) {
          if (target.agentOptions === container) delete target.agentOptions
          else if (target.config === container) delete target.config
          else if (target.config !== null && typeof target.config === 'object') delete target.config.agentOptions
        }
        return
      }
      container[key] = value
    }

    function inspectorRow(node, path, label, kind, options) {
      var row = { path: path, label: label, kind: kind, value: inspectorPathValue(node, path) }
      if (options !== undefined) row.options = options
      return row
    }

    /**
     * T-U14g P0-2（视觉复核）：行值视为「已设置」当且仅当非 undefined/null/''（数字 0、
     * false 是合法已设值）；未设置的已知键默认不渲染，收进该组 hiddenRows（「显示全部
     * 已知键（N）」展开），避免空占位把检查器推出首屏。prompt / 基础信息行恒显（核心字段）。
     */
    function inspectorRowHasValue(value) {
      return value !== undefined && value !== null && value !== ''
    }

    /**
     * T-U14g r2（P2a）：声明子计划只读摘要（紧凑一行；不把大 JSON 常驻 textarea）。
     * mode/节点数/边数/share —— 全量编辑走 JSON 轨或画布下钻。
     */
    function subplanSummaryText(subplan) {
      if (subplan === null || typeof subplan !== 'object') return '（subplan 非 object）'
      var nodeCount = Array.isArray(subplan.nodes) ? subplan.nodes.length : 0
      var parts = ['mode=' + textOf(subplan.mode)]
      if (subplan.share !== undefined && subplan.share !== null) parts.push('share=' + textOf(subplan.share))
      parts.push(nodeCount + ' 节点')
      return parts.join(' · ')
    }

    function inspectorSplitRows(rows, includeEmpty) {
      var visible = []
      var hidden = []
      for (var index = 0; index < rows.length; index += 1) {
        var row = rows[index]
        if (includeEmpty || row.always === true || inspectorRowHasValue(row.value)) visible.push(row)
        else hidden.push(row)
      }
      return { visible: visible, hidden: hidden }
    }

    function nodeInspectorGroups(node, path, options) {
      if (node === null || typeof node !== 'object') {
        return { type: '', labelKey: 'title', groups: [], includeEmpty: false }
      }
      var includeEmpty = options !== null && typeof options === 'object' && options.includeEmpty === true
      var nodeType = node.type !== undefined && node.type !== null ? String(node.type) : ''
      var labelKey = node.title === undefined && node.name !== undefined ? 'name' : 'title'
      var configKeys = INSPECTOR_CONFIG_BY_TYPE[nodeType] !== undefined ? INSPECTOR_CONFIG_BY_TYPE[nodeType] : []
      var knownConfig = {}
      for (var commonIndex = 0; commonIndex < INSPECTOR_CONFIG_COMMON.length; commonIndex += 1) {
        knownConfig[INSPECTOR_CONFIG_COMMON[commonIndex]] = true
      }
      for (var configIndex = 0; configIndex < configKeys.length; configIndex += 1) {
        knownConfig[configKeys[configIndex]] = true
      }
      knownConfig.subplan = true
      // r4（编辑正确性，Lead 复审）：onChildFailed 是节点级 config 键（flow-core schema：
      // SUBPLAN_KEYS 闭集仅 mode/share/nodes/edges；schema.js SUBPLAN_ORPHAN_POLICY——只能与
      // config.subplan 同用）。声明 subplan 的 session 节点登记为已知键 → select 行展示在
      // 「模型与执行」组，不落高级组；未声明 subplan 的节点不登记（孤儿值保留在高级组原文可见）。
      var nodeHasSubplan =
        node.config !== null && typeof node.config === 'object' && node.config.subplan !== undefined
      if (nodeType === 'session' && nodeHasSubplan) knownConfig.onChildFailed = true

      var basicRows = [
        Object.assign(inspectorRow(node, 'id', '节点 id（只读）', 'readonly'), { always: true }),
        Object.assign(inspectorRow(node, 'type', 'type', 'text'), { always: true }),
        Object.assign(inspectorRow(node, labelKey, '标题（' + labelKey + '）', 'text'), { always: true }),
      ]
      if (typeof path === 'string' && path !== '') {
        basicRows.push({ path: '__path', label: 'path', kind: 'readonly', value: path })
      }

      var inputRows = []
      if (nodeType === 'session' || nodeType === 'judge' || nodeType === 'human_gate') {
        // prompt 双形状：面板生成的模板用顶层 prompt；内核原生/human_gate 必填形状是 config.prompt。
        // prompt 是核心字段：值缺省也恒显（P0-2 例外）。
        inputRows.push(
          Object.assign(inspectorRow(node, node.prompt !== undefined ? 'prompt' : 'config.prompt', 'prompt', 'textarea'), {
            always: true,
          }),
        )
      }
      if (nodeType === 'session') inputRows.push(inspectorRow(node, 'config.requireVars', 'requireVars（JSON）', 'json'))
      if (nodeType === 'condition') inputRows.push(inspectorRow(node, 'config.test', 'test（JSON）', 'json'))
      if (nodeType === 'join') inputRows.push(inspectorRow(node, 'config.mode', 'mode', 'text'))
      // §5.2 矩阵：human_gate 的 choices / amendVarWhitelist 属「提示词与输入」组。
      if (nodeType === 'human_gate') {
        inputRows.push(inspectorRow(node, 'config.choices', 'choices（JSON）', 'json'))
        inputRows.push(inspectorRow(node, 'config.amendVarWhitelist', 'amendVarWhitelist（JSON）', 'json'))
      }

      // 通用执行键（executor/retry/onError/timeoutMs/maxResultBytes）：§5.2「全 type 折叠进
      // 本组『通用执行键』」——独立小节默认收起，不常显空占位（P0-2）。
      var commonExecRows = [
        inspectorRow(node, 'config.executor', 'executor', 'text'),
        inspectorRow(node, 'config.retry', 'retry', 'number'),
        inspectorRow(node, 'config.onError', 'onError', 'text'),
        inspectorRow(node, 'config.timeoutMs', 'timeoutMs', 'number'),
        inspectorRow(node, 'config.maxResultBytes', 'maxResultBytes', 'number'),
        // r4（编辑正确性）：outputPolicy 值是对象（{ combine: 'own'|'child' }，schema
        // SUBPLAN_OUTPUT_POLICY_KEYS）——kind:'text' 会显示 [object Object] 且按字符串保存破坏
        // 数据；改 JSON 轨（对象往返无损，空文本 = 删键）。
        inspectorRow(node, 'config.outputPolicy', 'outputPolicy（JSON）', 'json'),
      ]
      var commonExecSetCount = 0
      for (var commonExecIndex = 0; commonExecIndex < commonExecRows.length; commonExecIndex += 1) {
        if (inspectorRowHasValue(commonExecRows[commonExecIndex].value)) commonExecSetCount += 1
      }
      var executionRows = []
      if (nodeType === 'session' || nodeType === 'judge') {
        for (var agentIndex = 0; agentIndex < INSPECTOR_AGENT_KEYS.length; agentIndex += 1) {
          var agentKey = INSPECTOR_AGENT_KEYS[agentIndex]
          var agentPath = 'agentOptions.' + agentKey
          // T-U14g 视觉修正：可视 label 用短名（provider/model/…），路径仍为 agentOptions.*
          // （保持 applyInspectorSet 写入落点与 JSON 轨/测试语义不变），118px label 列不换行拥挤。
          if (agentKey === 'reasoningEffort') {
            executionRows.push(inspectorRow(node, agentPath, agentKey, 'select', INSPECTOR_EFFORTS))
          } else if (agentKey === 'maxTokens' || agentKey === 'subagentDepth') {
            executionRows.push(inspectorRow(node, agentPath, agentKey, 'number'))
          } else {
            executionRows.push(inspectorRow(node, agentPath, agentKey, 'text'))
          }
        }
      }
      if (nodeType === 'session') {
        executionRows.push(inspectorRow(node, 'config.cwd', 'cwd', 'text'))
        executionRows.push(inspectorRow(node, 'config.sessionMode', 'sessionMode', 'select', INSPECTOR_SESSION_MODES))
        if (nodeHasSubplan) {
          // T-U14g r2（P2a）：紧凑只读摘要（不再是整段大 JSON textarea）。
          executionRows.push({
            path: 'config.subplan',
            label: 'subplan（声明子计划）',
            kind: 'subplanSummary',
            value: subplanSummaryText(node.config.subplan),
          })
          // r4：三形状 select 写节点级 config.onChildFailed（schema 真键；旧 r2 写
          // config.subplan.onChildFailed 是非法落点——SUBPLAN_KEYS 闭集会拒）。
          executionRows.push(inspectorRow(node, 'config.onChildFailed', 'onChildFailed', 'select', INSPECTOR_ON_CHILD_FAILED))
        }
      }
      if (nodeType === 'code') {
        executionRows.push(inspectorRow(node, 'config.expr', 'expr', 'textarea'))
        executionRows.push(inspectorRow(node, 'config.fn', 'fn', 'textarea'))
        executionRows.push(inspectorRow(node, 'config.set', 'set（JSON）', 'json'))
      }
      if (nodeType === 'loop') {
        executionRows.push(inspectorRow(node, 'config.maxIterations', 'maxIterations', 'number'))
        executionRows.push(inspectorRow(node, 'config.times', 'times', 'number'))
      }

      var outputRows = []
      if (nodeType === 'session') {
        outputRows.push(inspectorRow(node, 'outputSchema', 'outputSchema（JSON）', 'json'))
        outputRows.push(inspectorRow(node, 'config.outputExtract', 'outputExtract（JSON）', 'json'))
        // output（含 maxBytes）/io.setVariables 按 §5.2 矩阵合并为两行 JSON；simulate/sessionId
        // 仍是已知键（不落高级），改经 JSON 轨编辑（P2：输出组矩阵对齐设计）。
        outputRows.push(inspectorRow(node, 'config.output', 'output（JSON）', 'json'))
        outputRows.push(inspectorRow(node, 'io', 'io（JSON）', 'json'))
      }
      if (nodeType === 'end') outputRows.push(inspectorRow(node, 'config.value', 'value（JSON）', 'json'))
      if (nodeType === 'judge') {
        outputRows.push(inspectorRow(node, 'config.rubric', 'rubric（JSON）', 'json'))
        outputRows.push(inspectorRow(node, 'config.choices', 'choices（JSON）', 'json'))
        outputRows.push(inspectorRow(node, 'config.labels', 'labels（JSON）', 'json'))
        outputRows.push(inspectorRow(node, 'config.minConfidence', 'minConfidence', 'number'))
        outputRows.push(inspectorRow(node, 'config.onInvalid', 'onInvalid', 'select', INSPECTOR_ON_INVALID))
        outputRows.push(inspectorRow(node, 'config.fallbackVar', 'fallbackVar', 'text'))
      }
      if (nodeType === 'human_gate') {
        outputRows.push(inspectorRow(node, 'config.onTimeout', 'onTimeout（JSON）', 'json'))
        outputRows.push(inspectorRow(node, 'config.onReject', 'onReject（JSON）', 'json'))
        outputRows.push(inspectorRow(node, 'config.sideEffects', 'sideEffects（JSON）', 'json'))
      }

      // 高级组：未知 config 键 + 节点顶层未知键，原文 JSON 兜底（键不丢）。
      var advancedRows = []
      if (node.config !== null && typeof node.config === 'object') {
        for (var unknownConfigKey in node.config) {
          if (!Object.prototype.hasOwnProperty.call(node.config, unknownConfigKey)) continue
          if (knownConfig[unknownConfigKey]) continue
          advancedRows.push(inspectorRow(node, 'config.' + unknownConfigKey, 'config.' + unknownConfigKey + '（未知键 JSON）', 'json'))
        }
      }
      for (var topKey in node) {
        if (!Object.prototype.hasOwnProperty.call(node, topKey)) continue
        if (INSPECTOR_TOP_KEYS.indexOf(topKey) !== -1) continue
        advancedRows.push(inspectorRow(node, topKey, topKey + '（顶层未知键 JSON）', 'json'))
      }

      var inputSplit = inspectorSplitRows(inputRows, includeEmpty)
      var executionSplit = inspectorSplitRows(executionRows, includeEmpty)
      var outputSplit = inspectorSplitRows(outputRows, includeEmpty)
      var groups = [
        { id: 'basic', title: '基础信息', rows: basicRows, hiddenRows: [], emptyText: '' },
        {
          id: 'input',
          title: '提示词与输入',
          rows: inputSplit.visible,
          hiddenRows: inputSplit.hidden,
          emptyText: '（无提示词/输入配置）',
        },
        {
          id: 'execution',
          title: '模型与执行',
          rows: executionSplit.visible,
          hiddenRows: executionSplit.hidden,
          commonRows: commonExecRows,
          commonSetCount: commonExecSetCount,
          emptyText: '（无模型/执行配置）',
        },
        {
          id: 'output',
          title: '输出与抽取',
          rows: outputSplit.visible,
          hiddenRows: outputSplit.hidden,
          emptyText: '（无输出/抽取配置）',
        },
        // 高级组恒呈现（P0-2）：无未知键时给「切 JSON 轨」提示，不隐藏卡片。
        {
          id: 'advanced',
          title: '高级（JSON 原文 · 折叠）',
          rows: advancedRows,
          hiddenRows: [],
          emptyText: '（无未知键）',
        },
      ]
      return { type: nodeType, labelKey: labelKey, groups: groups, includeEmpty: includeEmpty }
    }

    /**
     * T-U14g P2（视觉复核）：prompt 占位符静态分析——去重提取 {{name}} 列表
     * （纯函数，无正则 lastIndex 复用风险：每次新建 exec）。动态串只进文本子节点。
     */
    function inspectorPlaceholderNames(text) {
      if (typeof text !== 'string' || text === '') return []
      var names = []
      var seen = {}
      var pattern = /\{\{\s*([A-Za-z0-9_.$-]+)\s*\}\}/g
      var match = pattern.exec(text)
      while (match !== null) {
        if (!seen[match[1]]) {
          seen[match[1]] = true
          names.push(match[1])
        }
        match = pattern.exec(text)
      }
      return names
    }

    /**
     * T-U15a-b（PR-03b）：节点技能模板（config.skills）纯函数面。
     * 内核契约：config.skills = [{ id, version?, mode?: 'append'|'replace', params?: {KEY: string|number|boolean} }]，
     * 仅 type:'session'；目录响应（PR-03a 后端）：{ ok, catalogId, version, sha256, templates: [...] }。
     * 全部函数只做归一与 JSON round-trip 不可变拷贝（不污染原 node），无网络/存储副作用；
     * 组件层把返回的 next node 经「应用节点修改」并入草稿，再走既有模板保存通道。
     */
    function normalizeSkillEntry(rawEntry) {
      if (rawEntry === null || typeof rawEntry !== 'object' || Array.isArray(rawEntry)) return null
      var id = typeof rawEntry.id === 'string' ? rawEntry.id : ''
      if (id === '') return null
      var entry = { id: id, mode: rawEntry.mode === 'replace' ? 'replace' : 'append' }
      if (typeof rawEntry.version === 'string' && rawEntry.version !== '') entry.version = rawEntry.version
      var rawParams =
        rawEntry.params !== null && typeof rawEntry.params === 'object' && !Array.isArray(rawEntry.params)
          ? rawEntry.params
          : null
      if (rawParams !== null) {
        var params = {}
        var paramKeys = Object.keys(rawParams)
        for (var paramIndex = 0; paramIndex < paramKeys.length; paramIndex += 1) {
          var paramValue = rawParams[paramKeys[paramIndex]]
          if (typeof paramValue === 'string' || typeof paramValue === 'number' || typeof paramValue === 'boolean') {
            params[paramKeys[paramIndex]] = paramValue
          }
        }
        entry.params = params
      }
      return entry
    }

    /** config.skills 数组防御性归一：丢弃无 id / 形状非法的条目（后端校验兜底，不在此报错）。 */
    function normalizeSkillEntries(rawSkills) {
      if (!Array.isArray(rawSkills)) return []
      var entries = []
      for (var index = 0; index < rawSkills.length; index += 1) {
        var entry = normalizeSkillEntry(rawSkills[index])
        if (entry !== null) entries.push(entry)
      }
      return entries
    }

    /** 技能目录响应归一：只保留字符串 id 的模板记录（去重）；缺失字段补默认；不假设响应含模板正文。 */
    function skillCatalogIndex(catalogBody) {
      var body = catalogBody !== null && typeof catalogBody === 'object' ? catalogBody : null
      var rawList = body !== null && Array.isArray(body.templates) ? body.templates : []
      var templates = []
      var byId = {}
      for (var index = 0; index < rawList.length; index += 1) {
        var raw = rawList[index]
        if (raw === null || typeof raw !== 'object') continue
        var id = typeof raw.id === 'string' ? raw.id : ''
        if (id === '' || byId[id] !== undefined) continue
        var placeholders = []
        if (Array.isArray(raw.placeholders)) {
          for (var placeholderIndex = 0; placeholderIndex < raw.placeholders.length; placeholderIndex += 1) {
            var name = raw.placeholders[placeholderIndex]
            if (typeof name === 'string' && name !== '') placeholders.push(name)
          }
        }
        var record = {
          id: id,
          version: typeof raw.version === 'string' ? raw.version : '',
          name: typeof raw.name === 'string' && raw.name !== '' ? raw.name : id,
          description: typeof raw.description === 'string' ? raw.description : '',
          roles: Array.isArray(raw.roles) ? raw.roles.join(', ') : '',
          placeholders: placeholders,
        }
        templates.push(record)
        byId[id] = record
      }
      return { templates: templates, byId: byId }
    }

    /** 节点草稿上的 config.skills 归一视图（无 config / 形状异常 → 空数组）。 */
    function skillEntriesOf(nodeDraft) {
      var config =
        nodeDraft !== null && typeof nodeDraft === 'object' && nodeDraft.config !== null && typeof nodeDraft.config === 'object'
          ? nodeDraft.config
          : null
      return normalizeSkillEntries(config !== null ? config.skills : undefined)
    }

    /** 返回条目列表的统一 mode：全部同 mode 时返回该值，混合/空列表返回 null（node-level 统一 mode 语义）。 */
    function skillUniformMode(entries) {
      if (!entries.length) return null
      var first = entries[0].mode
      for (var index = 1; index < entries.length; index += 1) {
        if (entries[index].mode !== first) return null
      }
      return first
    }

    /**
     * 添加技能条目（重复 id 拒绝）；version 取目录记录；params 初始空对象。
     * mode 采用 node-level 统一语义：既有条目同 mode 时新条目继承该 mode；既有列表为空或混合
     * （外部模板可能带入混合）时取 'append'，并把混合既有条目一并统一为 'append'——保证本面板
     * 任何一次添加都不会产出混合 mode 列表（编译期混用会被内核拒绝）。
     */
    function skillEntryAdd(nodeDraft, record) {
      if (nodeDraft === null || typeof nodeDraft !== 'object' || Array.isArray(nodeDraft)) {
        return { ok: false, error: '节点草稿不可用' }
      }
      var id = record !== null && typeof record === 'object' && typeof record.id === 'string' ? record.id : ''
      if (id === '') return { ok: false, error: '技能模板 id 缺失' }
      var existing = skillEntriesOf(nodeDraft)
      for (var index = 0; index < existing.length; index += 1) {
        if (existing[index].id === id) return { ok: false, error: '该技能已添加：' + id }
      }
      var targetMode = skillUniformMode(existing) || 'append'
      var entry = { id: id, mode: targetMode, params: {} }
      if (typeof record.version === 'string' && record.version !== '') entry.version = record.version
      var next = JSON.parse(JSON.stringify(nodeDraft))
      if (next.config === null || typeof next.config !== 'object' || Array.isArray(next.config)) next.config = {}
      next.config.skills = existing
        .map(function (item) {
          if (item.mode === targetMode) return item
          var unified = { id: item.id, mode: targetMode }
          if (item.version !== undefined) unified.version = item.version
          if (item.params !== undefined) unified.params = item.params
          return unified
        })
        .concat([entry])
      return { ok: true, node: next }
    }

    /** 移除技能条目；最后一项移除后删 config.skills（后端要求非空数组），config 空容器一并清掉。 */
    function skillEntryRemove(nodeDraft, index) {
      if (nodeDraft === null || typeof nodeDraft !== 'object' || Array.isArray(nodeDraft)) {
        return { ok: false, error: '节点草稿不可用' }
      }
      var existing = skillEntriesOf(nodeDraft)
      if (typeof index !== 'number' || index !== Math.floor(index) || index < 0 || index >= existing.length) {
        return { ok: false, error: '技能序号无效' }
      }
      var next = JSON.parse(JSON.stringify(nodeDraft))
      if (next.config === null || typeof next.config !== 'object' || Array.isArray(next.config)) {
        return { ok: false, error: '节点 config 不可用' }
      }
      next.config.skills = existing.slice(0, index).concat(existing.slice(index + 1))
      if (next.config.skills.length === 0) delete next.config.skills
      if (Object.keys(next.config).length === 0) delete next.config
      return { ok: true, node: next }
    }

    /**
     * 切换 mode（闭集 append|replace）：node-level 统一语义——把该节点全部技能条目的 mode
     * 同步为所选值（index 仅定位被点击的条目，须在界内），UI 永远不能产出混合 mode。
     */
    function skillEntrySetMode(nodeDraft, index, mode) {
      if (nodeDraft === null || typeof nodeDraft !== 'object' || Array.isArray(nodeDraft)) {
        return { ok: false, error: '节点草稿不可用' }
      }
      if (mode !== 'append' && mode !== 'replace') return { ok: false, error: 'mode 只能是 append 或 replace' }
      var existing = skillEntriesOf(nodeDraft)
      if (typeof index !== 'number' || index !== Math.floor(index) || index < 0 || index >= existing.length) {
        return { ok: false, error: '技能序号无效' }
      }
      var next = JSON.parse(JSON.stringify(nodeDraft))
      if (next.config === null || typeof next.config !== 'object' || Array.isArray(next.config)) {
        return { ok: false, error: '节点 config 不可用' }
      }
      next.config.skills = existing.map(function (item) {
        if (item.mode === mode) return item
        var entry = { id: item.id, mode: mode }
        if (item.version !== undefined) entry.version = item.version
        if (item.params !== undefined) entry.params = item.params
        return entry
      })
      return { ok: true, node: next }
    }

    /** 写单个技能条目的 params[KEY]；空串/undefined = 删该参数（不写入），params 空则删 params 键。 */
    function skillEntrySetParam(nodeDraft, index, key, value) {
      if (nodeDraft === null || typeof nodeDraft !== 'object' || Array.isArray(nodeDraft)) {
        return { ok: false, error: '节点草稿不可用' }
      }
      var name = typeof key === 'string' ? key : ''
      if (name === '') return { ok: false, error: '参数名缺失' }
      if (
        value !== undefined &&
        value !== null &&
        value !== '' &&
        typeof value !== 'string' &&
        typeof value !== 'number' &&
        typeof value !== 'boolean'
      ) {
        return { ok: false, error: '参数值只支持字符串/数字/布尔' }
      }
      var existing = skillEntriesOf(nodeDraft)
      if (typeof index !== 'number' || index !== Math.floor(index) || index < 0 || index >= existing.length) {
        return { ok: false, error: '技能序号无效' }
      }
      var current = existing[index]
      var params = {}
      if (current.params !== undefined && current.params !== null) {
        var copyKeys = Object.keys(current.params)
        for (var copyIndex = 0; copyIndex < copyKeys.length; copyIndex += 1) {
          params[copyKeys[copyIndex]] = current.params[copyKeys[copyIndex]]
        }
      }
      if (value === undefined || value === null || value === '') delete params[name]
      else params[name] = value
      var entry = { id: current.id, mode: current.mode }
      if (current.version !== undefined) entry.version = current.version
      if (Object.keys(params).length > 0) entry.params = params
      var next = JSON.parse(JSON.stringify(nodeDraft))
      if (next.config === null || typeof next.config !== 'object' || Array.isArray(next.config)) {
        return { ok: false, error: '节点 config 不可用' }
      }
      next.config.skills = existing.slice(0, index).concat([entry], existing.slice(index + 1))
      return { ok: true, node: next }
    }

    /**
     * T-U14g：运行详情节点选中视图（纯函数；镜像 templateFlowView 的 id+path 双匹配语义）。
     * nodeId 空 → 浅拷贝 run（nodes/subplans 引用不变，字段等值）；
     * 选中 → 仅匹配节点换成 {...node, selected:true} 浅拷贝，其余节点原引用（不写 selected:false）；
     * path 空 / null → id-only 匹配（根层 + 全部子计划层同名都选中）；path '/' → 只根层；子计划路径 → 只该层。
     */
    function runFlowSelectionView(runView, nodeId, path) {
      var run = runView !== null && typeof runView === 'object' ? runView : {}
      var nodes = Array.isArray(run.nodes) ? run.nodes : []
      var subplans = Array.isArray(run.subplans) ? run.subplans : []
      if (nodeId === null || nodeId === undefined || nodeId === '') {
        return Object.assign({}, run, { nodes: nodes, subplans: subplans })
      }
      var wantId = String(nodeId)
      var wantPath = typeof path === 'string' && path !== '' ? path : null
      var nextNodes = nodes.map(function (node) {
        if (node === null || typeof node !== 'object' || String(node.id) !== wantId) return node
        if (wantPath !== null && wantPath !== '/') return node
        return Object.assign({}, node, { selected: true })
      })
      var nextSubplans = subplans.map(function (subplan) {
        if (subplan === null || typeof subplan !== 'object') return subplan
        var subPath = typeof subplan.path === 'string' ? subplan.path : null
        var layerMatch = wantPath === null || subPath === wantPath
        if (!layerMatch) return subplan
        var subNodes = Array.isArray(subplan.nodes) ? subplan.nodes : []
        return Object.assign({}, subplan, {
          nodes: subNodes.map(function (node) {
            if (node === null || typeof node !== 'object' || String(node.id) !== wantId) return node
            return Object.assign({}, node, { selected: true })
          }),
        })
      })
      return Object.assign({}, run, { nodes: nextNodes, subplans: nextSubplans })
    }

    /** T-U14g：运行详情选中节点取值（根层 path '/' / 空；子计划层按 subplan.path 匹配）。 */
    function runNodeAt(runView, nodeId, path) {
      var run = runView !== null && typeof runView === 'object' ? runView : {}
      var nodes = Array.isArray(run.nodes) ? run.nodes : []
      var wantPath = typeof path === 'string' && path !== '' ? path : '/'
      if (wantPath === '/') {
        for (var rootIndex = 0; rootIndex < nodes.length; rootIndex += 1) {
          var rootNode = nodes[rootIndex]
          if (rootNode !== null && typeof rootNode === 'object' && String(rootNode.id) === String(nodeId)) {
            return rootNode
          }
        }
        return null
      }
      var subplans = Array.isArray(run.subplans) ? run.subplans : []
      for (var subIndex = 0; subIndex < subplans.length; subIndex += 1) {
        var subplan = subplans[subIndex]
        if (subplan === null || typeof subplan !== 'object' || subplan.path !== wantPath) continue
        var subNodes = Array.isArray(subplan.nodes) ? subplan.nodes : []
        for (var subNodeIndex = 0; subNodeIndex < subNodes.length; subNodeIndex += 1) {
          var subNode = subNodes[subNodeIndex]
          if (subNode !== null && typeof subNode === 'object' && String(subNode.id) === String(nodeId)) {
            return subNode
          }
        }
      }
      return null
    }

    /** T-U14g：检查器容器 scrollIntoView 安全调用（jsdom / 无 window 容错，永不抛）。 */
    function inspectorScrollIntoView(ref) {
      var element = ref !== null && ref !== undefined ? ref.current : null
      if (element === null || typeof element.scrollIntoView !== 'function') return
      try {
        element.scrollIntoView({ block: 'nearest' })
      } catch (error) {
        // 忽略滚动失败（不因滚动抛错渲染失败界面）。
      }
    }

    /**
     * T-U14c：单个子计划框的 SVG 渲染（capped/cycled → 只出占位文本；正常帧 → 标题条 + 圆角框 + 框内子图 + 嵌套框递归）。
     * key 口径沿用旧侧：占位帧 'deepgraph-<path>|<parentNodeId>' / 'cyclegraph-<path>|<parentNodeId>'，正常帧 'frame-<path>|<parentNodeId>'。
     */
    function subplanFrameView(frame, zoom, h, onNodeClick, frameInter) {
      var path = frame.path
      var keySuffix = path + '|' + frame.parentNodeId
      if (frame.capped) {
        return h('text', {
          key: 'deepgraph-' + keySuffix,
          x: frame.x + 2,
          y: frame.y + 13,
          style: { fill: tv(TOKENS.labelSecondary), fontSize: '11px' },
        }, '…更深子计划未展开')
      }
      if (frame.cycled) {
        return h('text', {
          key: 'cyclegraph-' + keySuffix,
          x: frame.x + 2,
          y: frame.y + 13,
          style: { fill: tv(TOKENS.labelSecondary), fontSize: '11px' },
        }, '…子计划引用成环，已停止展开')
      }
      var nodes = Array.isArray(frame.plan.nodes) ? frame.plan.nodes : []
      var edges = Array.isArray(frame.plan.edges) ? frame.plan.edges : []
      // 框内卡片副标题 = 节点 label（与旧子图块口径一致——B1 label 可见性沿用）。
      var graphOpts = { zoom: zoom, labelSubtitle: true, nodePath: path }
      if (typeof onNodeClick === 'function') {
        graphOpts.onNodeClick = onNodeClick
      }
      // T-U14i（B）：框内卡片手动位置叠加与拖动（与几何层 buildSubplanFrame 同一套键 → 箭头不错位）。
      var inter = frameInter !== null && frameInter !== undefined && typeof frameInter === 'object' ? frameInter : null
      if (inter !== null) {
        if (inter.manualPositions !== null && inter.manualPositions !== undefined && typeof inter.manualPositions === 'object') {
          graphOpts.manualPositions = inter.manualPositions
        }
        if (inter.nodeDrag !== null && inter.nodeDrag !== undefined && typeof inter.nodeDrag === 'object') {
          graphOpts.nodeDrag = inter.nodeDrag
        }
      }
      var main = graphElements(nodes, edges, graphOpts, h)
      var titleText =
        '子计划 ' + textOf(frame.plan.planId) + ' · ' + textOf(frame.plan.status) +
        '（' + textOf(frame.parentNodeId) + ' 名下 · ' + nodes.length + ' 节点 / ' + edges.length + ' 边）'
      var contentX = frame.x + GRAPH_PAD
      var contentY = frame.y + FRAME_TITLE_H + GRAPH_PAD
      return h(
        'g',
        { key: 'frame-' + keySuffix },
        h('rect', {
          key: 'frame-title',
          x: frame.x,
          y: frame.y,
          width: frame.w,
          height: FRAME_TITLE_H,
          rx: 6,
          fill: tv(TOKENS.bgLayer2),
        }),
        h('text', {
          key: 'frame-title-text',
          x: contentX,
          y: frame.y + 15,
          style: { fill: tv(TOKENS.labelPrimary), fontSize: '11px', fontWeight: '600' },
        }, titleText),
        h('rect', {
          key: 'frame-border',
          x: frame.x,
          y: frame.y,
          width: frame.w,
          height: frame.h,
          rx: 10,
          fill: 'none',
          stroke: tv(TOKENS.brand),
          strokeWidth: 1.2,
          opacity: 0.55,
        }),
        h('g', { key: 'frame-graph', transform: 'translate(' + contentX + ',' + contentY + ')' }, main.children),
        frame.children.map(function (child) {
          return subplanFrameView(child, zoom, h, onNodeClick, frameInter)
        }),
      )
    }

    /** T-U14c：从属箭头（父卡片底边中点 → 子计划框顶边中点；品牌色三次贝塞尔，竖向出入）。 */
    function subplanArrowView(arrow, zoom, h) {
      var scaleComp = 1 / Math.max(zoom, 0.25)
      var dy = Math.max(24, (arrow.y2 - arrow.y1) * 0.45)
      var d = 'M' + arrow.x1 + ' ' + arrow.y1 + ' C' + arrow.x1 + ' ' + (arrow.y1 + dy) + ' ' + arrow.x2 + ' ' + (arrow.y2 - dy) + ' ' + arrow.x2 + ' ' + arrow.y2
      return h('path', {
        key: 'sa-' + arrow.fromPath + '|' + arrow.fromNodeId + '->' + arrow.toPath,
        d: d,
        fill: 'none',
        stroke: tv(TOKENS.brand),
        strokeWidth: 1.8 * scaleComp,
        opacity: 0.85,
        markerEnd: 'url(#flow-panel-arrow-on)',
      })
    }

    /**
     * T-U14c：子图画布纯视图（单 SVG：根图（或焦点子计划图）+ 各子计划框 + 从属箭头 + 面包屑）。
     * @param {object} runView projectRun 的 RunView（dag 面带 subplans）
     * @param {number} zoom 缩放
     * @param {Function} h React.createElement（或测试假 h）
     * @param {object} styles createStyles() 样式表（只用既有键）
     * @param {{ setZoom?: Function, wrapRef?: any, dragRef?: any, focusPath?: string, onFocus?: Function, onDrill?: Function }} [interactions]
     * focusPath ''/'/' = 根图（全部展开）；否则该子计划为画布根（只画它的图 + 更深层框与箭头）。
     */
    function subplanCanvasView(runView, zoom, h, styles, interactions) {
      var view = runView !== null && typeof runView === 'object' ? runView : {}
      var inter = interactions !== null && typeof interactions === 'object' ? interactions : {}
      var setZoom = typeof inter.setZoom === 'function' ? inter.setZoom : function () {}
      var wrapRef = inter.wrapRef !== null && typeof inter.wrapRef === 'object' ? inter.wrapRef : { current: null }
      var dragRef = inter.dragRef !== null && typeof inter.dragRef === 'object' ? inter.dragRef : { current: null }
      var focusPath = pathTextOf(inter.focusPath)
      var onFocus = typeof inter.onFocus === 'function' ? inter.onFocus : null
      var onDrill = typeof inter.onDrill === 'function' ? inter.onDrill : null
      var onNodeClick = typeof inter.onNodeClick === 'function' ? inter.onNodeClick : null
      // T-U14i（B）：节点拖动控制器 + 手动位置叠加（模板态 = flowDraft.layout.positions；
      // 运行态 = 按 runId 隔离的 localStorage 快照——journal 只读，不写后端）。
      var nodeDrag = inter.nodeDrag !== null && inter.nodeDrag !== undefined && typeof inter.nodeDrag === 'object'
        ? inter.nodeDrag
        : null
      var manualPositions =
        inter.manualPositions !== null && inter.manualPositions !== undefined &&
        typeof inter.manualPositions === 'object' && !Array.isArray(inter.manualPositions)
          ? inter.manualPositions
          : null
      var frameInter = { nodeDrag: nodeDrag, manualPositions: manualPositions }
      var nodes = Array.isArray(view.nodes) ? view.nodes : []
      var edges = Array.isArray(view.edges) ? view.edges : []
      if (nodes.length === 0) return null

      var focusPlan = focusPlanOf(view, focusPath)
      var scopedNodes = focusPlan !== null && Array.isArray(focusPlan.nodes) ? focusPlan.nodes : nodes
      var scopedEdges = focusPlan !== null && Array.isArray(focusPlan.edges) ? focusPlan.edges : edges
      var originPath = focusPlan !== null ? pathTextOf(focusPlan.path) : '/'
      // 2026-12-17：模板画布与运行面子计划层（下钻层）都按全部展开画嵌套框 + 从属箭头；
      // 模板/运行紧凑卡（108×56）的根布局必须与几何同口径，否则箭头与框会错位。
      var compactCanvas = view.templateMode === true || focusPlan !== null
      var canvasMetrics = compactCanvas
        ? {
            boxW: 140,
            boxH: 56,
            colGap: 48,
            rowGap: 28,
            padX: 26,
            padY: 20,
            maxColumns: 5,
            wrapColumns: 4,
            wrapColGap: 56,
            wrapRowGap: 34,
            bandGap: 70,
          }
        : null
      // T-U14i（B）：手动位置随 canvasMetrics 一并进 subplanFramesGeometry（root.manualPositions 通道；
      // 非 compact 层带位置时给最小对象——盒常量仍取默认，几何口径不变）。
      if (canvasMetrics === null && manualPositions !== null) canvasMetrics = {}
      if (manualPositions !== null && canvasMetrics !== null) canvasMetrics.manualPositions = manualPositions
      var geometry = subplanFramesGeometry(scopedNodes, scopedEdges, view.subplans, originPath, canvasMetrics)

      var mainOpts = { zoom: zoom, labelSubtitle: focusPlan !== null }
      if (view.templateMode === true) {
        mainOpts.subplanBadge = '▣ 含子计划'
        mainOpts.templateVisual = true
      } else if (focusPlan !== null) {
        // T-U14h r2：运行面子计划层用原型紧凑状态卡（根图仍走既有缩放/横滚语义）。
        mainOpts.runStatusVisual = true
      }
      if (onDrill !== null) {
        mainOpts.subplanParents = geometry.parents
        mainOpts.onDrill = onDrill
      }
      if (onNodeClick !== null) {
        mainOpts.onNodeClick = onNodeClick
        mainOpts.nodePath = originPath
      }
      // T-U14i（B）：根层手动位置叠加与卡片拖动（与 geometry 同一 manualPositions → 连线/框带不错位）。
      if (manualPositions !== null) mainOpts.manualPositions = manualPositions
      if (nodeDrag !== null) mainOpts.nodeDrag = nodeDrag
      var main = graphElements(scopedNodes, scopedEdges, mainOpts, h)
      var canvasW = Math.max(geometry.width, main.graphW)
      var canvasH = Math.max(geometry.height, main.graphH)

      function applyZoom(nextZoom, pointerX, pointerY) {
        var wrap = wrapRef.current
        var clamped = Math.max(view.templateMode === true ? 0.85 : 0.25, Math.min(2.5, nextZoom))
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
        var next = Math.max(view.templateMode === true ? 0.85 : 0.25, Math.min(2, (wrap.clientWidth - 8) / canvasW))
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
        dragRef.current = {
          x: event.clientX,
          y: event.clientY,
          left: wrap.scrollLeft,
          top: wrap.scrollTop,
          pointerId: event.pointerId,
          moved: false,
        }
        // 修复（2026-12-17）：与 flowGraphView 同源——pointerdown 不抢捕获，
        // 否则 SVG 节点卡片 click 会被重定向到视口 div 而无法选中/切换节点。
      }
      function onPointerMove(event) {
        var drag = dragRef.current
        var wrap = wrapRef.current
        if (!drag || !wrap) return
        if (drag.pointerId !== undefined && event.pointerId !== undefined && drag.pointerId !== event.pointerId) return
        var dx = event.clientX - drag.x
        var dy = event.clientY - drag.y
        if (!drag.moved) {
          if (Math.abs(dx) < 4 && Math.abs(dy) < 4) return
          drag.moved = true
          if (drag.pointerId !== undefined && typeof event.currentTarget.setPointerCapture === 'function') {
            try {
              event.currentTarget.setPointerCapture(drag.pointerId)
            } catch (error) {
              /* pointer no longer active */
            }
          }
        }
        wrap.scrollLeft = drag.left - dx
        wrap.scrollTop = drag.top - dy
      }
      function onPointerUp(event) {
        var drag = dragRef.current
        if (drag && drag.moved && drag.pointerId !== undefined && event && event.currentTarget && typeof event.currentTarget.releasePointerCapture === 'function') {
          try {
            event.currentTarget.releasePointerCapture(drag.pointerId)
          } catch (error) {
            /* already released */
          }
        }
        dragRef.current = null
      }

      var titleText =
        view.templateMode === true
          ? focusPlan !== null
            ? '模板流程图（子计划 ' + textOf(focusPlan.planId) + ' · ' + scopedNodes.length + ' 节点 / ' + scopedEdges.length + ' 边）'
            : '模板流程图（' + nodes.length + ' 节点 / ' + edges.length + ' 边）'
          : focusPlan !== null
          ? '子计划图（' + textOf(focusPlan.planId) + ' · ' + scopedNodes.length + ' 节点 / ' + scopedEdges.length + ' 边 · 缩放 ' + Math.round(zoom * 100) + '%）'
          : '流程图（只读 · ' + nodes.length + ' 节点 / ' + edges.length + ' 边 · 缩放 ' + Math.round(zoom * 100) + '%）'

      // 面包屑（焦点视图才有）：根图 › 父节点…，点任一级回到该层。
      var crumbRow = null
      if (focusPlan !== null) {
        var crumbs = breadcrumbItems(view, focusPath)
        var crumbChildren = []
        for (var c = 0; c < crumbs.length; c += 1) {
          var crumb = crumbs[c]
          if (c > 0) {
            crumbChildren.push(h('span', { key: 'crumb-sep-' + c, style: styles.dim }, ' › '))
          }
          if (c === crumbs.length - 1) {
            crumbChildren.push(h('span', { key: 'crumb-last-' + c, style: styles.dim }, crumb.label))
          } else {
            crumbChildren.push(
              h('button', {
                key: 'crumb-' + c,
                type: 'button',
                style: styles.graphBtn,
                onClick: (function (target) {
                  return function () {
                    if (onFocus !== null) onFocus(target)
                  }
                })(crumb.path),
              }, crumb.label),
            )
          }
        }
        // 原型 shot3：crumb 尾显示当前选中节点（根图 › 子计划 › 选中节点）。
        if (view.templateMode !== true) {
          for (var sn = 0; sn < scopedNodes.length; sn += 1) {
            if (scopedNodes[sn] && scopedNodes[sn].selected === true) {
              crumbChildren.push(h('span', { key: 'crumb-sep-selected', style: styles.dim }, ' › '))
              crumbChildren.push(h('span', { key: 'crumb-selected', style: { fontWeight: '700', color: tv(TOKENS.labelPrimary) } }, textOf(scopedNodes[sn].id)))
              break
            }
          }
        }
        crumbRow = view.templateMode === true ? null : h('div', { style: styles.graphToolbar }, crumbChildren)
      }
      var focusCrumbText =
        focusPath !== '' && focusPath !== '/'
          ? focusPath.split('/').filter(function (s) { return s !== '' }).join(' › ')
          : ''
      var templateCrumbNode = h(
        'span',
        { style: { color: tv(TOKENS.labelSecondary), fontWeight: '400', fontSize: '11px', display: 'inline-flex', alignItems: 'center', gap: '4px' } },
        focusPlan !== null && onFocus !== null
          ? h(
              'button',
              {
                type: 'button',
                style: {
                  border: 'none', background: 'transparent', padding: '0', cursor: 'pointer',
                  color: tv(TOKENS.brand), fontWeight: '600', fontSize: '11px', fontFamily: 'inherit',
                },
                onClick: function () { onFocus('') },
              },
              '根',
            )
          : '根',
        focusCrumbText !== '' ? h('span', null, '› ' + focusCrumbText) : null,
      )
      var toolbarNode = h(
        'div',
        { style: view.templateMode === true ? styles.graphToolInline : styles.graphToolbar },
        h('button', { type: 'button', style: styles.graphBtn, onClick: function () { applyZoom(zoom / 1.2) } }, '缩小 −'),
        h('button', { type: 'button', style: styles.graphBtn, onClick: function () { applyZoom(zoom * 1.2) } }, '放大 ＋'),
        h('button', { type: 'button', style: styles.graphBtn, onClick: fitWidth }, '适应宽度'),
        h('button', { type: 'button', style: styles.graphBtn, onClick: function () { setZoom(1) } }, '100%'),
        // T-U14g r2（P1-a）：模板画布工具栏常显当前缩放%（默认 100%，无挂载自动缩放）。
        view.templateMode === true
          ? h('span', { style: styles.dim }, '缩放 ' + Math.round(zoom * 100) + '%')
          : null,
        view.templateMode === true && focusPlan === null
          ? null
          : h(
              'span',
              { style: styles.dim },
              view.templateMode === true
                ? 'Ctrl/⌘+滚轮 缩放 · 拖拽平移 · 点卡片查看属性 · ▣ 卡片下钻子计划'
                : onNodeClick !== null
                ? 'Ctrl/⌘+滚轮 缩放 · 拖拽平移 · 点卡片查看/编辑节点属性'
                : 'Ctrl/⌘+滚轮 缩放 · 拖拽平移 · 虚线=未走的边 · 点卡片下钻子计划',
            ),
        // T-U14i（C/D）：画布工具栏附加节点（上下/左右布局切换 + 重置布局按钮，调用方经 inter 注入）。
        inter.toolbarExtra !== null && inter.toolbarExtra !== undefined ? inter.toolbarExtra : null,
      )
      if (view.templateMode === true) {
        // T-U14h r2（P0-06）：根层卡头单行「流程图 根 … [缩放工具组]」；仅下钻时允许标题行 + 工具行两行。
        var tplHeadChildren = [
          h('span', { key: 'tpl-title', style: { fontWeight: '700', fontSize: '12px' } }, '流程图'),
          h('span', { key: 'tpl-crumb', style: { display: 'inline-flex', alignItems: 'center', minWidth: '0' } }, templateCrumbNode),
        ]
        if (focusPlan === null) {
          tplHeadChildren.push(
            h(
              'span',
              {
                key: 'tpl-zoom',
                title: 'Ctrl/⌘+滚轮 缩放 · 拖拽平移 · 点卡片查看属性 · ▣ 卡片下钻子计划',
                style: { marginLeft: 'auto', display: 'inline-flex', alignItems: 'center', gap: '6px', flexWrap: 'wrap' },
              },
              toolbarNode,
            ),
          )
        }
        return h(
          'div',
          { style: styles.collapseCardProto },
          h(
            'div',
            {
              style: {
                display: 'flex', alignItems: 'center', flexWrap: 'wrap', gap: '8px',
                padding: focusPlan === null ? '8px 10px' : '8px 10px 4px', color: tv(TOKENS.labelPrimary),
              },
            },
            tplHeadChildren,
          ),
          focusPlan === null
            ? null
            : h(
                'div',
                { style: { display: 'flex', alignItems: 'center', flexWrap: 'wrap', gap: '6px', padding: '4px 10px 8px' } },
                toolbarNode,
              ),
          // template canvas below (shared)
          h(
            'div',
            {
              ref: wrapRef,
              style:
                inter.viewportStyle !== null && typeof inter.viewportStyle === 'object'
                  ? Object.assign({}, styles.graphViewport, inter.viewportStyle, { border: 'none', borderRadius: '0' })
                  : Object.assign({}, styles.graphViewport, { border: 'none', borderRadius: '0' }),
              onWheel: onWheel,
              onPointerDown: onPointerDown,
              onPointerMove: onPointerMove,
              onPointerUp: onPointerUp,
              onPointerCancel: onPointerUp,
              onPointerLeave: onPointerUp,
            },
            h(
              'div',
              { style: { position: 'relative', width: '100%', height: 'auto' } },
              h(
                'svg',
                {
                  width: '100%',
                  viewBox: '0 0 ' + canvasW + ' ' + canvasH,
                  role: 'img',
                  'aria-label': '子计划画布图',
                  style: {
                    // 100% = 自适应可用宽（下限 0.85 可读缩放，不足则在画布内横向滚动）；显式缩放时按 canvasW*zoom 实际布局。
                    display: 'block', width: zoom === 1 ? '100%' : canvasW * zoom + 'px', height: 'auto',
                    maxWidth: zoom === 1 ? canvasW + 'px' : canvasW * 2.5 + 'px',
                    minWidth: Math.round(canvasW * 0.85) + 'px',
                  },
                },
                h(
                  'defs',
                  null,
                  h('marker', { id: 'flow-panel-arrow', markerWidth: 8, markerHeight: 8, refX: 6, refY: 3, orient: 'auto' }, h('path', { d: 'M0,0 L6,3 L0,6 z', fill: tv(TOKENS.borderL2) })),
                  h('marker', { id: 'flow-panel-arrow-on', markerWidth: 8, markerHeight: 8, refX: 6, refY: 3, orient: 'auto' }, h('path', { d: 'M0,0 L6,3 L0,6 z', fill: tv(TOKENS.brand) })),
                  h('marker', { id: 'flow-panel-arrow-off', markerWidth: 9, markerHeight: 9, refX: 7, refY: 3.5, orient: 'auto' }, h('path', { d: 'M0.5,0.5 L6.5,3.5 L0.5,6.5 z', fill: tv(TOKENS.bgLayer1), stroke: tv(TOKENS.labelSecondary), strokeWidth: 1.2 })),
                  hasBackEdges(view) ? h('marker', { id: 'flow-panel-arrow-back', markerWidth: 8, markerHeight: 8, refX: 6, refY: 3, orient: 'auto' }, h('path', { d: 'M0,0 L6,3 L0,6 z', fill: tv(TOKENS.warn) })) : null,
                ),
                main.children,
                geometry.arrows.map(function (arrow) {
                  return subplanArrowView(arrow, zoom, h)
                }),
                geometry.frames.map(function (frame) {
                  return subplanFrameView(frame, zoom, h, onNodeClick, frameInter)
                }),
              ),
            ),
          ),
        )
      }

      // 运行面子计划焦点（原型 shot3）：标题 + 面包屑（含选中节点）+ 缩放工具同一卡头行（窄宽自动换行）。
      var runFocusHead =
        focusPlan !== null && view.templateMode !== true
          ? h(
              'div',
              {
                style: {
                  display: 'flex', alignItems: 'center', flexWrap: 'wrap', gap: '8px',
                  padding: '8px 10px', color: tv(TOKENS.labelPrimary),
                },
              },
              h('span', { style: { fontWeight: '700', fontSize: '12px', flex: 'none' } }, '流程图'),
              h(
                'span',
                { style: { display: 'inline-flex', alignItems: 'center', gap: '4px', flexWrap: 'wrap', minWidth: '0', fontSize: '11px', color: tv(TOKENS.labelSecondary) } },
                crumbChildren,
              ),
              h('span', { style: { marginLeft: 'auto', display: 'inline-flex', alignItems: 'center', gap: '6px', flexWrap: 'wrap' } }, toolbarNode),
            )
          : null
      return h(
        'div',
        { style: styles.section },
        runFocusHead !== null
          ? runFocusHead
          : [
              h('div', { key: 'run-head-title', style: styles.sectionTitle }, titleText),
              h('div', { key: 'run-head-tool' }, toolbarNode),
              crumbRow,
            ],
        // T-U14g 视觉复核：模板模式无运行态语义——隐藏成功/失败/跳过/已走边等运行图例。
        h(
              'div',
              { style: styles.graphLegend },
              h('span', null, '● 成功'),
              h('span', null, '● 失败'),
              h('span', null, '● 跳过'),
              h('span', null, '● 运行中/待执行'),
              h('span', { style: { opacity: 0.9 } }, '—— 已走边（品牌色实线+实心箭头）'),
              h('span', { style: { opacity: 0.9 } }, '┄┄ 未走边（灰色虚线+空心箭头）'),
              h('span', { style: { opacity: 0.9 } }, '┅┅ 从属箭头（父卡片 → 子计划框）'),
              hasBackEdges(view)
                ? h('span', { style: { opacity: 0.9 } }, '┈┈ 回边（琥珀色虚线弧 + ×次数/≤上限）')
                : null,
              h('span', null, '类型：会话 / 条件 / 汇聚 / 代码 / 判定 / 人工门禁 / 起终点'),
            ),
        h(
          'div',
          {
            ref: wrapRef,
            // 运行面画布（模板面已在上面单独返回）。
            style:
              inter.viewportStyle !== null && typeof inter.viewportStyle === 'object'
                ? Object.assign({}, styles.graphViewport, inter.viewportStyle)
                : styles.graphViewport,
            onWheel: onWheel,
            onPointerDown: onPointerDown,
            onPointerMove: onPointerMove,
            onPointerUp: onPointerUp,
            onPointerLeave: onPointerUp,
          },
          h(
            'div',
            { style: { position: 'relative', width: canvasW * zoom, height: canvasH * zoom } },
            h(
              'svg',
              {
                width: canvasW * zoom,
                height: canvasH * zoom,
                viewBox: '0 0 ' + canvasW + ' ' + canvasH,
                role: 'img',
                'aria-label': '子计划画布图',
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
                hasBackEdges(view)
                  ? h(
                      'marker',
                      { id: 'flow-panel-arrow-back', markerWidth: 8, markerHeight: 8, refX: 6, refY: 3, orient: 'auto' },
                      h('path', { d: 'M0,0 L6,3 L0,6 z', fill: tv(TOKENS.warn) }),
                    )
                  : null,
              ),
              main.children,
              geometry.arrows.map(function (arrow) {
                return subplanArrowView(arrow, zoom, h)
              }),
              geometry.frames.map(function (frame) {
                return subplanFrameView(frame, zoom, h, onNodeClick)
              }),
            ),
          ),
        ),
      )
    }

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

      // statusTone / typeColor 已上移至模块作用域「流程图纯函数」区（URE T-U14b2 原样搬移）。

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

      /** URE T-U14b（阶段 1）：dag run 节点树组件——只负责展开态（React.useState）并调用纯函数 nodeTreeView。 */
      function NodeTree(props) {
        var run = props.run
        // T-U14g：行点击联动选中（展开/收起不变）——根行 nodeId 形如 'lead'（path='/'），
        // 子计划行 nodeId 形如 '/lead/w'（末段=节点 id，其余=子计划 path）。
        // 展开态按 runId 持有：runId 变化（切换 run）即重置——上一条 run 的展开态不带到下一条。
        var pair = React.useState({ runId: null, expanded: [] })
        var state = pair[0]
        var setState = pair[1]
        var expanded = state.runId === run.runId ? state.expanded : []
        // URE T-U14b（阶段 2）：子计划组的展开态同样按 runId 持有（键 = 计划 path）。
        // URE T-U14b2（B2）：切换 run 后的默认展开 = initialPlanExpansion(run)（挂根节点名下最新 attempt 子计划）。
        var planPair = React.useState({ runId: null, expanded: [] })
        var planState = planPair[0]
        var setPlanState = planPair[1]
        var expandedPlans = planState.runId === run.runId ? planState.expanded : initialPlanExpansion(run)
        function onToggle(nodeId) {
          // 复核 F-02：函数式更新——在 prev 上取 base，避免同批多次点击读到过期闭包互相覆盖。
          if (typeof props.onSelect === 'function') {
            var scoped = String(nodeId)
            var separator = scoped.lastIndexOf('/')
            if (separator > 0) props.onSelect(scoped.slice(separator + 1), scoped.slice(0, separator))
            else props.onSelect(scoped, '/')
          }
          setState(function (prev) {
            var base = prev.runId === run.runId && Array.isArray(prev.expanded) ? prev.expanded : []
            var next = base.slice()
            var index = next.indexOf(nodeId)
            if (index >= 0) next.splice(index, 1)
            else next.push(nodeId)
            return { runId: run.runId, expanded: next }
          })
        }
        function onTogglePlan(path) {
          // 与 onToggle 同款函数式更新（阶段 2：子计划组展开态）。URE T-U14b2（B2）：base 回退默认展开集，首击即对默认态生效。
          setPlanState(function (prev) {
            var base = prev.runId === run.runId && Array.isArray(prev.expanded) ? prev.expanded : initialPlanExpansion(run)
            var next = base.slice()
            var index = next.indexOf(path)
            if (index >= 0) next.splice(index, 1)
            else next.push(path)
            return { runId: run.runId, expanded: next }
          })
        }
        return nodeTreeView(run, expanded, h, styles, Badge, onToggle, { expanded: expandedPlans, toggle: onTogglePlan })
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
        var runCount = Array.isArray(state.runs) ? state.runs.length : 0
        var runListHead = h(
          'div',
          { style: { padding: '4px 4px 2px', color: tv(TOKENS.labelSecondary), fontSize: '11px', fontWeight: '600' } },
          '运行记录（' + runCount + '）',
        )
        var runListWrapStyle = { display: 'flex', flexDirection: 'column', gap: '6px', minWidth: '0' }
        if (state.listLoading && runCount === 0) {
          return h('div', { style: runListWrapStyle }, runListHead, h('div', { style: styles.empty }, '加载 run 列表…'))
        }
        if (state.listError !== null) {
          return h('div', { style: runListWrapStyle }, runListHead, h('div', { style: styles.empty }, '列表不可用：' + state.listError))
        }
        if (state.runs.length === 0) {
          return h(
            'div',
            { style: runListWrapStyle },
            runListHead,
            h('div', { style: styles.empty }, '没有 run' + (state.storageRoot ? '（存储根：' + state.storageRoot + '）' : '') + '。'),
          )
        }
        var items = state.runs.map(function (run) {
          var active = run.runId === state.selectedRunId
          var integrity = run.integrity && run.integrity.state ? run.integrity.state : 'unknown'
          var metaText =
            textOf(run.flowName || run.flowId) +
            ' · integrity=' + integrity +
            (run.errorCode ? ' · ' + run.errorCode : '') +
            (run.trusted === false ? ' · 未校验' : '') +
            (run.engineFace === 'dag' ? ' · dag' : '')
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
              { style: styles.runItemMeta, title: metaText },
              metaText,
            ),
          )
        })
        return h('div', { style: runListWrapStyle }, runListHead, items)
      }

      /**
       * T-U14f：模板页共享状态钩子（SidebarBody 与 overlay Panel 共用同一份装配）——
       * 列表 / 详情 / 行级 CRUD（重命名 / 校验 / 复制 / 删除）统一回调 + 刷新。
       * 后端契约不变：沿用 jsonSend(PUT/DELETE)；列表数据不带 flow → 行级校验先 GET 详情再 PUT validate。
       */
      function useTemplatePanelState() {
        var templateListPair = React.useState({
          loading: false,
          loaded: false,
          error: null,
          items: [],
          invalid: [],
          updatedAt: null,
        })
        var templateList = templateListPair[0]
        var selectedTemplatePair = React.useState(null)
        var selectedTemplateId = selectedTemplatePair[0]
        var templateDetailPair = React.useState(null)
        var templateDetail = templateDetailPair[0]
        var templateLoadingPair = React.useState(false)
        var templateDetailLoading = templateLoadingPair[0]
        var templateErrorPair = React.useState(null)
        var templateDetailError = templateErrorPair[0]
        var renameEchoPair = React.useState(null)
        // 复核 P2-①/②：选中 id 与取详情代际走 ref（异步回调不读渲染期闭包旧值）；
        // 列表镜像 ref 供复制去重读取最新值（渲染期幂等回写，非状态）。
        var selectedIdRef = React.useRef(null)
        var selectSeqRef = React.useRef(0)
        var templateListRef = React.useRef(templateList)
        templateListRef.current = templateList

        function refreshTemplates() {
          // 复核 P1-A：必须返回 jsonGet 链——renameTemplate/duplicateTemplate/deleteTemplate
          // 对本函数 .then 串接（无返回 = undefined.then 运行时 TypeError）。
          templateListPair[1](function (prev) {
            return Object.assign({}, prev, { loading: true, error: null })
          })
          return jsonGet(TEMPLATES_PATH, null).then(
            function (body) {
              templateListPair[1]({
                loading: false,
                loaded: true,
                error: null,
                items: body && Array.isArray(body.templates) ? body.templates : [],
                invalid: body && Array.isArray(body.invalid) ? body.invalid : [],
                updatedAt: body && typeof body.updatedAt === 'string' ? body.updatedAt : null,
              })
            },
            function (error) {
              var message = error && error.message ? error.message : String(error)
              templateListPair[1](function (prev) {
                return Object.assign({}, prev, { loading: false, error: message })
              })
            },
          )
        }

        function selectTemplate(id) {
          if (typeof id !== 'string' || id === '') return
          // 复核 P2-①：代际守卫——快速切换时旧响应不得覆盖新选中（seq 比对）。
          selectedIdRef.current = id
          selectSeqRef.current += 1
          var seq = selectSeqRef.current
          selectedTemplatePair[1](id)
          templateDetailPair[1](null)
          templateErrorPair[1](null)
          templateLoadingPair[1](true)
          jsonGet(TEMPLATES_PATH + '/' + encodeURIComponent(id), null).then(
            function (body) {
              if (seq !== selectSeqRef.current) return
              templateDetailPair[1](body && body.template && typeof body.template === 'object' ? body.template : null)
              templateLoadingPair[1](false)
            },
            function (error) {
              if (seq !== selectSeqRef.current) return
              var message = error && error.message ? error.message : String(error)
              templateErrorPair[1](message)
              templateLoadingPair[1](false)
            },
          )
        }

        /**
         * 复核 P1-C：重取「当前选中」的模板详情（不清空、不换选中）。
         * 刷新按钮接线用：远端有更新 → TemplateDetail 的 templateDraftConflict 判定接管
         * （dirty →「模板已在别处更新」banner；非 dirty → 良性 resync）；选中漂移则丢弃旧响应。
         */
        function reloadSelectedTemplate() {
          var id = selectedIdRef.current
          if (typeof id !== 'string' || id === '') return Promise.resolve(null)
          var seq = selectSeqRef.current
          templateLoadingPair[1](true)
          return jsonGet(TEMPLATES_PATH + '/' + encodeURIComponent(id), null).then(
            function (body) {
              if (seq !== selectSeqRef.current) return null
              var next = body && body.template && typeof body.template === 'object' ? body.template : null
              templateDetailPair[1](next)
              templateLoadingPair[1](false)
              return next
            },
            function (error) {
              if (seq !== selectSeqRef.current) return null
              var message = error && error.message ? error.message : String(error)
              templateErrorPair[1](message)
              templateLoadingPair[1](false)
              return null
            },
          )
        }

        function createTemplate(name) {
          var stamp = Date.now().toString(36)
          var suffix = Math.floor(Math.random() * 46656).toString(36)
          var id = 'tpl-' + stamp + '-' + suffix
          var flowId = 'flow-' + id
          var flow = {
            id: flowId,
            title: typeof name === 'string' && name !== '' ? name : '新模板',
            nodes: [
              { id: 'start', type: 'start' },
              { id: 'end', type: 'end' },
            ],
            edges: [{ from: 'start', to: 'end' }],
          }
          templateErrorPair[1](null)
          jsonSend(TEMPLATES_PATH + '/' + encodeURIComponent(id), 'PUT', {
            name: typeof name === 'string' && name !== '' ? name : '新模板',
            flow: flow,
            notes: '',
          }).then(
            function () {
              return refreshTemplates().then(function () {
                selectTemplate(id)
              })
            },
            function (error) {
              templateListPair[1](function (prev) {
                return Object.assign({}, prev, {
                  error: '新建模板失败：' + textOf(error && error.message ? error.message : error),
                })
              })
            },
          )
        }

        function renameTemplate(id, nextName) {
          var name = typeof nextName === 'string' ? nextName.trim() : ''
          if (name === '') return Promise.reject(new Error('模板名称不能为空'))
          return jsonSend(TEMPLATES_PATH + '/' + encodeURIComponent(String(id)), 'PUT', { name: name }).then(
            function (body) {
              var savedName =
                body && body.template && typeof body.template.name === 'string' ? body.template.name : name
              renameEchoPair[1](function (prev) {
                return {
                  seq: (prev !== null && typeof prev.seq === 'number' ? prev.seq : 0) + 1,
                  id: String(id),
                  name: savedName,
                }
              })
              return refreshTemplates().then(function () {
                // 同步选中行名称：只改 detail 的 name（不动 updatedAt → 不触发草稿复位/误报「别处更新」）。
                // 复核 P2-②：功能性更新按 detail.id 自判（不读渲染期闭包旧值）。
                templateDetailPair[1](function (detail) {
                  if (
                    selectedIdRef.current === String(id) &&
                    detail !== null &&
                    typeof detail === 'object' &&
                    String(detail.id) === String(id)
                  ) {
                    return Object.assign({}, detail, { name: savedName })
                  }
                  return detail
                })
                return body
              })
            },
          )
        }

        function validateTemplate(id) {
          // 行级校验：列表数据不带 flow —— 先 GET 详情再 PUT validate（不新增后端端点）。
          return jsonGet(TEMPLATES_PATH + '/' + encodeURIComponent(String(id)), null).then(function (body) {
            var record = body && body.template !== null && typeof body.template === 'object' ? body.template : null
            if (record === null || record.flow === null || typeof record.flow !== 'object') {
              throw new Error('模板详情缺少 flow，无法校验')
            }
            return jsonSend(TEMPLATES_PATH + '/validate', 'PUT', {
              id: String(id),
              name: record.name,
              flow: record.flow,
            })
          })
        }

        function duplicateTemplate(id) {
          return jsonGet(TEMPLATES_PATH + '/' + encodeURIComponent(String(id)), null).then(function (body) {
            var record = body && body.template !== null && typeof body.template === 'object' ? body.template : null
            if (record === null || record.flow === null || typeof record.flow !== 'object') {
              throw new Error('模板详情不可用，无法复制')
            }
            // 复核 P2-④：深拷贝 flow 并换新 flow.id——两个 playbook 不得共用同一 flowId
            // （后端 flowId 取 flow 校验结果）。
            var flowCopy
            try {
              flowCopy = JSON.parse(JSON.stringify(record.flow))
            } catch (error) {
              flowCopy = null
            }
            if (flowCopy === null || typeof flowCopy !== 'object') {
              throw new Error('模板 flow 不可复制')
            }
            // 复核 P2-②：取详情是异步的——用列表镜像 ref 读最新项（不读渲染期闭包旧值）。
            var taken = {}
            var current = templateListRef.current
            var existing = current !== null && Array.isArray(current.items) ? current.items : []
            for (var i = 0; i < existing.length; i += 1) {
              if (existing[i] !== null && existing[i] !== undefined) taken[String(existing[i].id)] = true
            }
            var newId = 'tpl-' + Date.now().toString(36) + '-' + Math.floor(Math.random() * 46656).toString(36)
            while (taken[newId] === true) {
              newId = 'tpl-' + Date.now().toString(36) + '-' + Math.floor(Math.random() * 46656).toString(36)
            }
            flowCopy.id = 'flow-' + newId
            var name = (typeof record.name === 'string' && record.name !== '' ? record.name : '模板') + ' 副本'
            return jsonSend(TEMPLATES_PATH + '/' + encodeURIComponent(newId), 'PUT', {
              name: name,
              flow: flowCopy,
              notes: typeof record.notes === 'string' ? record.notes : '',
            }).then(function () {
              return refreshTemplates().then(function () {
                selectTemplate(newId)
                return { id: newId }
              })
            })
          })
        }

        function deleteTemplate(id) {
          return jsonSend(TEMPLATES_PATH + '/' + encodeURIComponent(String(id)), 'DELETE', {}).then(function () {
            if (selectedIdRef.current === String(id)) {
              selectedIdRef.current = null
              selectedTemplatePair[1](null)
              templateDetailPair[1](null)
              templateErrorPair[1](null)
            }
            return refreshTemplates()
          })
        }

        function templateChanged(id, saved) {
          refreshTemplates()
          if (saved !== null && typeof saved === 'object') {
            templateDetailPair[1](saved)
          }
        }

        function templateDeleted(id) {
          if (selectedIdRef.current === String(id)) {
            selectedIdRef.current = null
            selectedTemplatePair[1](null)
            templateDetailPair[1](null)
            templateErrorPair[1](null)
          }
          refreshTemplates()
        }

        React.useEffect(function () {
          if (templateList.loaded !== true && templateList.loading !== true) refreshTemplates()
        }, [])

        return {
          templateList: templateList,
          selectedTemplateId: selectedTemplateId,
          templateDetail: templateDetail,
          templateDetailLoading: templateDetailLoading,
          templateDetailError: templateDetailError,
          renameEcho: renameEchoPair[0],
          refreshTemplates: refreshTemplates,
          reloadSelectedTemplate: reloadSelectedTemplate,
          selectTemplate: selectTemplate,
          createTemplate: createTemplate,
          renameTemplate: renameTemplate,
          validateTemplate: validateTemplate,
          duplicateTemplate: duplicateTemplate,
          deleteTemplate: deleteTemplate,
          templateChanged: templateChanged,
          templateDeleted: templateDeleted,
        }
      }

      /** 已保存模板（playbook）列表（左栏「模板」分页）。T-U14f：行级增删改查——主行选中 + 常显动作按钮（重命名 / 校验 / 复制 / 两段式删除）。 */
      function TemplateList(props) {
        var newNamePair = React.useState('')
        var newName = newNamePair[0]
        var renamePair = React.useState(null)
        var rename = renamePair[0]
        var confirmDeletePair = React.useState(null)
        var confirmDelete = confirmDeletePair[0]
        var rowBusyPair = React.useState({})
        var rowBusy = rowBusyPair[0]
        var rowStatusPair = React.useState({})
        var rowStatus = rowStatusPair[0]
        // 复核 P1-B：纯客户端搜索（名称 / id 子串，大小写不敏感）——不改数据协议、不发请求。
        var searchPair = React.useState('')
        var search = searchPair[0]
        var data = props.data || {}
        var items = Array.isArray(data.items) ? data.items : []
        var invalid = Array.isArray(data.invalid) ? data.invalid : []
        var needle = typeof search === 'string' ? search.trim().toLowerCase() : ''
        var visibleItems =
          needle === ''
            ? items
            : items.filter(function (item) {
                var name = item !== null && typeof item.name === 'string' ? item.name.toLowerCase() : ''
                var id = item !== null && item.id !== undefined && item.id !== null ? String(item.id).toLowerCase() : ''
                return name.indexOf(needle) !== -1 || id.indexOf(needle) !== -1
              })
        var searchRow = h(
          'div',
          { style: styles.sideRow },
          h('input', {
            style: styles.input,
            value: search,
            placeholder: '搜索模板（名称 / id）',
            onChange: function (event) {
              searchPair[1](event && event.target ? event.target.value : '')
            },
          }),
          search !== ''
            ? h(
                'button',
                {
                  type: 'button',
                  style: styles.button,
                  onClick: function () {
                    searchPair[1]('')
                  },
                },
                '清空搜索',
              )
            : null,
        )
        var createBar = h(
          'div',
          { style: styles.sideRow },
          h('input', {
            style: styles.input,
            value: newName,
            placeholder: '新模板名称',
            onChange: function (event) {
              newNamePair[1](event && event.target ? event.target.value : '')
            },
          }),
          h(
            'button',
            {
              type: 'button',
              style: styles.button,
              onClick: function () {
                props.onCreate(newName || '新模板')
                newNamePair[1]('')
              },
            },
            '新建模板',
          ),
        )

        function setRowStatus(id, entry) {
          rowStatusPair[1](function (prev) {
            var next = Object.assign({}, prev)
            next[id] = entry
            return next
          })
        }

        function clearRowBusy(id) {
          rowBusyPair[1](function (prev) {
            var next = Object.assign({}, prev)
            delete next[id]
            return next
          })
        }

        function runRowAction(id, busyKind, busyText, action) {
          // 并发防重：行内 busy 标记 + 状态文本；动作成功由调用方写行状态，失败统一红字。
          rowBusyPair[1](function (prev) {
            var next = Object.assign({}, prev)
            next[id] = busyKind
            return next
          })
          setRowStatus(id, { kind: 'dim', text: busyText })
          Promise.resolve()
            .then(action)
            .then(
              function () {
                clearRowBusy(id)
              },
              function (error) {
                clearRowBusy(id)
                setRowStatus(id, {
                  kind: 'error',
                  text: textOf(error && error.message ? error.message : error),
                })
              },
            )
        }

        if (data.loading && items.length === 0) return h('div', { style: styles.empty }, '加载模板列表…')
        if (data.error !== null && data.error !== undefined) {
          return h('div', { style: styles.empty }, '模板列表不可用：' + textOf(data.error))
        }
        if (items.length === 0) {
          return h(
            'div',
            { style: styles.empty },
            createBar,
            invalid.length > 0 ? '没有可用模板（有 ' + invalid.length + ' 个模板文件无法读取）' : '还没有保存的模板（可在此新建，或用 keeper_learn save 保存）。',
          )
        }
        var rows = visibleItems.map(function (item) {
          var id = item && item.id !== undefined && item.id !== null ? String(item.id) : ''
          var active = id !== '' && id === props.selectedId
          var title = item && typeof item.name === 'string' && item.name !== '' ? item.name : id
          var busyKind = rowBusy !== null && rowBusy[id] !== undefined ? rowBusy[id] : ''
          var statusEntry = rowStatus !== null && rowStatus[id] !== undefined ? rowStatus[id] : null
          var renaming = rename !== null && rename.id === id
          var confirming = confirmDelete === id
          var rowBusyDisabled = busyKind !== ''

          function commitRename() {
            if (rename === null || typeof rename.id !== 'string') return
            var rowId = rename.id
            var nextName = typeof rename.name === 'string' ? rename.name.trim() : ''
            if (nextName === '') {
              setRowStatus(rowId, { kind: 'error', text: '模板名称不能为空' })
              return
            }
            if (typeof props.onRename !== 'function') return
            renamePair[1](null)
            runRowAction(rowId, 'renaming', '重命名中…', function () {
              return props.onRename(rowId, nextName).then(function () {
                setRowStatus(rowId, { kind: 'ok', text: '已重命名为 ' + nextName })
              })
            })
          }

          function validateRow() {
            if (typeof props.onValidate !== 'function' || rowBusyDisabled) return
            runRowAction(id, 'validating', '校验中…', function () {
              return props.onValidate(id).then(function (body) {
                var valid = body !== null && body.valid === true
                var violations = body !== null && Array.isArray(body.violations) ? body.violations : []
                setRowStatus(id, {
                  kind: valid ? 'ok' : 'error',
                  text: valid
                    ? '校验通过（' + textOf(body.engineFace) + ' · ' + textOf(body.nodeCount) + ' 节点）'
                    : '校验未通过：' +
                      (violations.length > 0
                        ? violations
                            .slice(0, 3)
                            .map(function (v) {
                              return textOf(v !== null && v !== undefined && v.message !== undefined ? v.message : v)
                            })
                            .join('；') + (violations.length > 3 ? ' …' : '')
                        : '未知原因'),
                })
              })
            })
          }

          function duplicateRow() {
            if (typeof props.onDuplicate !== 'function' || rowBusyDisabled) return
            runRowAction(id, 'duplicating', '复制中…', function () {
              return props.onDuplicate(id).then(function (result) {
                setRowStatus(id, {
                  kind: 'ok',
                  text: '已复制为 ' + textOf(result !== null && result !== undefined && result.id !== undefined ? result.id : '新模板'),
                })
              })
            })
          }

          function deleteRow() {
            if (typeof props.onDelete !== 'function') return
            confirmDeletePair[1](null)
            setRowStatus(id, null)
            runRowAction(id, 'deleting', '删除中…', function () {
              return props.onDelete(id).then(function () {
                setRowStatus(id, { kind: 'ok', text: '已删除' })
              })
            })
          }

          // T-U14h（对齐 template-ui-prototype）：meta = id · face/pattern · source；节点数移入名称行右侧。
          var sourceText = ''
          if (item && typeof item.source === 'string' && item.source !== '') sourceText = item.source
          else if (item && item.source !== null && typeof item.source === 'object') {
            sourceText = item.source.runId !== undefined ? String(item.source.runId) : (item.source.status !== undefined ? String(item.source.status) : '')
          }
          var faceText = textOf(item && item.pattern !== undefined ? item.pattern : '—')
          var meta = textOf(id) + ' · ' + faceText + (sourceText !== '' ? ' · ' + sourceText : '')
          var countText = textOf(item && item.nodeCount !== undefined ? item.nodeCount : '?') + ' 节点'
          // 行结构：主行 button（选中） + 常显行级动作（重命名/校验/复制/两段式删除） + 行状态文本。
          var actionRow = renaming
            ? h(
                'div',
                { style: styles.rowActions },
                h('input', {
                  style: styles.input,
                  value: rename !== null && typeof rename.name === 'string' ? rename.name : '',
                  placeholder: '新模板名称',
                  onChange: function (event) {
                    var value = event && event.target ? event.target.value : ''
                    renamePair[1](function (prev) {
                      return prev === null ? prev : { id: prev.id, name: value }
                    })
                  },
                  onKeyDown: function (event) {
                    if (event && event.key === 'Enter') commitRename()
                    if (event && event.key === 'Escape') renamePair[1](null)
                  },
                }),
                h('button', { type: 'button', style: styles.button, disabled: rowBusyDisabled, onClick: commitRename }, '保存'),
                h(
                  'button',
                  {
                    type: 'button',
                    style: styles.button,
                    onClick: function () {
                      renamePair[1](null)
                      setRowStatus(id, null)
                    },
                  },
                  '取消',
                ),
              )
            : h(
                'div',
                { style: styles.rowActions },
                // T-U14g 视觉修正（lead 复核）：行级动作补显性「打开」（与主行点击同语义 props.onSelect）。
                h(
                  'button',
                  {
                    type: 'button',
                    style: rowBusyDisabled ? styles.buttonDisabled : styles.listBtnOpen,
                    disabled: rowBusyDisabled,
                    onClick: function () {
                      if (typeof props.onSelect === 'function') props.onSelect(id)
                    },
                  },
                  '打开',
                ),
                h(
                  'button',
                  {
                    type: 'button',
                    style: rowBusyDisabled ? styles.buttonDisabled : styles.miniBtn,
                    disabled: rowBusyDisabled,
                    onClick: duplicateRow,
                  },
                  '复制',
                ),
                h(
                  'button',
                  {
                    type: 'button',
                    style: rowBusyDisabled ? styles.buttonDisabled : styles.miniBtn,
                    disabled: rowBusyDisabled,
                    onClick: function () {
                      confirmDeletePair[1](null)
                      renamePair[1]({ id: id, name: title })
                      setRowStatus(id, null)
                    },
                  },
                  '重命名',
                ),
                h(
                  'button',
                  {
                    type: 'button',
                    style: rowBusyDisabled ? styles.buttonDisabled : styles.miniBtn,
                    disabled: rowBusyDisabled,
                    onClick: validateRow,
                  },
                  '校验',
                ),
                confirming
                  ? h('button', { type: 'button', style: styles.miniBtnDanger, onClick: deleteRow }, '确认删除')
                  : h(
                      'button',
                      {
                        type: 'button',
                        style: rowBusyDisabled ? styles.buttonDisabled : styles.miniBtnDanger,
                        disabled: rowBusyDisabled,
                        onClick: function () {
                          confirmDeletePair[1](id)
                          setRowStatus(id, { kind: 'warn', text: '再次点击「确认删除」才会删除该模板' })
                        },
                      },
                      '删除',
                    ),
                confirming
                  ? h(
                      'button',
                      {
                        type: 'button',
                        style: styles.button,
                        onClick: function () {
                          confirmDeletePair[1](null)
                          setRowStatus(id, null)
                        },
                      },
                      '取消',
                    )
                  : null,
              )
          return h(
            'div',
            { key: 'template-row-' + id, style: active ? styles.tplRowProtoActive : styles.tplRowProto },
            h(
              'button',
              {
                type: 'button',
                style: styles.tplMain,
                onClick: function () {
                  if (typeof props.onSelect === 'function') props.onSelect(id)
                },
              },
              h(
                'div',
                { style: styles.tplNameRow },
                h('span', { style: styles.tplNameText }, textOf(title)),
                h('span', { style: styles.tplCount }, countText),
              ),
              h('div', { style: styles.tplMeta, title: meta }, textOf(meta)),
              item && typeof item.flowId === 'string' && item.flowId !== ''
                ? h('div', { style: styles.dim }, 'flowId ' + item.flowId)
                : null,
            ),
            actionRow,
            statusEntry !== null && statusEntry !== undefined && statusEntry.text
              ? h(
                  'div',
                  {
                    style:
                      statusEntry.kind === 'error'
                        ? styles.formError
                        : statusEntry.kind === 'ok'
                          ? styles.statusOk
                          : statusEntry.kind === 'warn'
                            ? styles.warnLine
                            : styles.rowStatus,
                  },
                  (statusEntry.kind === 'error'
                    ? '✕ '
                    : statusEntry.kind === 'ok'
                      ? '✓ '
                      : statusEntry.kind === 'warn'
                        ? '⚠ '
                        : '') + statusEntry.text,
                )
              : null,
          )
        })
        // T-U14h（对齐原型）：搜索行在上、新建模板行在下；列表独立滚动；底部固定计数说明。
        var invalidRows = invalid.map(function (entry, invIndex) {
          var inv = entry !== null && typeof entry === 'object' ? entry : { id: String(entry) }
          var invId = inv.id !== undefined && inv.id !== null ? String(inv.id) : textOf(inv.file !== undefined ? inv.file : inv.name)
          var invStatus = rowStatus[invId] || null
          function invalidAction(label) {
            return function () {
              setRowStatus(invId, { kind: 'error', text: '坏条目「' + invId + '」' + label + '失败：模板无法读取（数据损坏或文件缺失）' })
            }
          }
          return h(
            'div',
            { key: 'template-invalid-' + invIndex, style: styles.tplRowProto },
            h(
              'button',
              { type: 'button', style: styles.tplMain, onClick: invalidAction('打开') },
              h(
                'div',
                { style: styles.tplNameRow },
                h('span', { style: styles.tplNameText }, textOf(invId)),
                h('span', { style: styles.tplCount }, '0 节点'),
                h('span', { style: styles.badgeInvalid }, '⚠ 无法读取'),
              ),
              h('div', { style: styles.tplMeta, title: invId + ' · invalid · （读取失败）' }, textOf(invId) + ' · invalid · （读取失败）'),
            ),
            // T-U14h r2（P1-03）：坏条目仍展示原型五动作；任何动作都安全失败并给出可读原因（不假装可打开/删除）。
            h(
              'div',
              { style: styles.rowActions },
              h('button', { type: 'button', style: styles.listBtnOpen, onClick: invalidAction('打开') }, '打开'),
              h('button', { type: 'button', style: styles.miniBtn, onClick: invalidAction('复制') }, '复制'),
              h('button', { type: 'button', style: styles.miniBtn, onClick: invalidAction('重命名') }, '重命名'),
              h('button', { type: 'button', style: styles.miniBtn, onClick: invalidAction('校验') }, '校验'),
              h('button', { type: 'button', style: styles.miniBtnDanger, onClick: invalidAction('删除') }, '删除'),
            ),
            invStatus !== null && invStatus.text
              ? h('div', { style: invStatus.kind === 'error' ? styles.formError : styles.rowStatus }, '✕ ' + invStatus.text)
              : null,
          )
        })
        return h(
          'div',
          { style: { display: 'flex', flexDirection: 'column', minHeight: '0', flex: '1 1 auto' } },
          h('div', { style: styles.sideHeadProto }, searchRow, createBar),
          h(
            'div',
            { style: styles.sideList },
            visibleItems.length === 0
              ? h('div', { style: styles.emptyProto }, needle !== '' ? '没有匹配「' + needle + '」的模板（可清空搜索词后再试）。' : '尚无模板。')
              : rows,
            invalidRows,
          ),
          h(
            'div',
            { style: styles.tplNote },
            // 注意：只列真实写动词 GET/PUT/DELETE（本文件写动词字面量只允许既有 1 处，禁止为文案新增）。
            '共 ' + (items.length + invalid.length) + ' 个模板' + (needle !== '' ? ' · 匹配 ' + visibleItems.length : '') + ' · 后端 /flow-panel/templates（GET/PUT/DELETE）',
          ),
        )
      }

      /**
       * 模板流程图（只读；无运行态，FlowGraph 通用布局 + labelSubtitle）。
       * T-U14g 视觉复核轮：① 首挂 fit-width（宽图自动缩小到容器宽，避免 100% 缩放下
       * 1080px 宽画布横向溢出/检查器被推出首屏）；② 画布限高 320px（原型 y≈300-340）；
       * ③ 子计划下钻焦点（props.focusPath/onFocus）——subplanCanvasView 透传渲染。
       */
      function TemplateGraph(props) {
        var zoomPair = React.useState(1)
        var wrapRef = React.useRef(null)
        var dragRef = React.useRef(null)
        // T-U14i（B）：节点拖动控制器——bindings 字段每渲染刷新（读取即最新值：缩放/回调取当次渲染闭包）。
        var nodeDragRef = React.useRef(null)
        var nodeDragBindingsRef = React.useRef(null)
        if (nodeDragBindingsRef.current === null) {
          nodeDragBindingsRef.current = {
            getScale: function () { return 1 },
            onMove: function () {},
            onEnd: function () {},
          }
        }
        if (nodeDragRef.current === null) {
          nodeDragRef.current = createNodeDragController(nodeDragBindingsRef.current)
        }
        nodeDragBindingsRef.current.getScale = function () { return zoomPair[0] }
        nodeDragBindingsRef.current.onMove = function (positionKey, nodePath, x, y) {
          if (typeof props.onNodeDragMove === 'function') props.onNodeDragMove(positionKey, nodePath, x, y)
        }
        nodeDragBindingsRef.current.onEnd = function (positionKey, nodePath, moved) {
          if (typeof props.onNodeDragEnd === 'function') props.onNodeDragEnd(positionKey, nodePath, moved)
        }
        // T-U14g r2（P1-a）：取消首挂自动 fit——默认 100% 展示（自动缩到 25-30% 不可读）；
        // 「适应宽度」仅在用户点按钮时触发（fitWidth 语义不变）；工具栏常显当前缩放%。
        // T-U14i（B/C/D）：缺省限高原字面量（320px）；调用方（TemplateDetail 画布分隔/左右模式）可透传覆盖。
        var graphInter = {
          setZoom: zoomPair[1],
          wrapRef: wrapRef,
          dragRef: dragRef,
          labelSubtitle: true,
          onNodeClick: props.onNodeClick,
          viewportStyle: { maxHeight: '320px' },
          focusPath: typeof props.focusPath === 'string' ? props.focusPath : '',
          onFocus: typeof props.onFocus === 'function' ? props.onFocus : null,
          onDrill:
            typeof props.onFocus === 'function'
              ? function (nextPath) {
                  props.onFocus(nextPath)
                }
              : null,
          // T-U14i（B/C/D）：手动位置叠加（flowDraft.layout.positions）/ 拖动控制器 / 工具栏附加节点。
          manualPositions:
            props.manualPositions !== null && props.manualPositions !== undefined &&
            typeof props.manualPositions === 'object' && !Array.isArray(props.manualPositions)
              ? props.manualPositions
              : null,
          nodeDrag: nodeDragRef.current,
          toolbarExtra: props.toolbarExtra !== null && props.toolbarExtra !== undefined ? props.toolbarExtra : null,
        }
        if (props.viewportStyle !== null && props.viewportStyle !== undefined && typeof props.viewportStyle === 'object') {
          graphInter.viewportStyle = props.viewportStyle
        }
        return flowGraphView(props.view, zoomPair[0], h, styles, graphInter)
      }

      /**
       * 已保存模板详情（T-U14f 三段式）：粘性工具栏（模板名 / 状态徽标 / 校验·保存·两段式删除）
       * + 画布（选中节点卡片高亮「● 已选中」） + 常驻「节点属性」编辑区（字段/JSON 双轨 + 节点速选行）。
       * 状态机：dirty（● 未保存）/ validating（校验中…）/ valid / invalid（violations 逐条文本）/
       * saving（保存中…）/ saved（已保存 + 时间）/ error（保留草稿）；
       * 远端刷新撞未保存草稿 → banner「模板已在别处更新」+「放弃本地修改并重新加载」，不静默清空草稿。
       */
      function TemplateDetail(props) {
        var template = props.template
        var templateKey = template && template.id !== undefined ? String(template.id) + '|' + String(template.updatedAt || '') : ''
        var flowDraftPair = React.useState(null)
        var flowDraft = flowDraftPair[0]
        var namePair = React.useState('')
        var nameDraft = namePair[0]
        var notesPair = React.useState('')
        var notesDraft = notesPair[0]
        var selectedNodePair = React.useState(null)
        var selectedNode = selectedNodePair[0]
        var nodeDraftPair = React.useState(null)
        var nodeDraft = nodeDraftPair[0]
        var nodeJsonPair = React.useState('')
        var nodeJson = nodeJsonPair[0]
        var nodeModePair = React.useState('fields')
        var nodeMode = nodeModePair[0]
        // T-U14g：检查器 JSON 行草稿文本（{ 行路径: 文本 }）；字段/JSON 双轨不再用三个独立子框。
        var inspectorJsonPair = React.useState(null)
        var inspectorJson = inspectorJsonPair[0]
        var inspectorRef = React.useRef(null)
        // T-U14g：折叠区开关（流程级配置 / 边 / 模板信息 / 完整 JSON），缺省全收起。
        var openSectionsPair = React.useState({})
        var openSections = openSectionsPair[0]
        // T-U14g 视觉复核轮：检查器组内「显示全部已知键」开关（group.id → true）/
        // 通用执行键小节开关 / 节点速选折叠（缺省收起，空态展开作键盘后备）/ 子计划下钻焦点。
        var showAllKeysPair = React.useState({})
        var showAllKeys = showAllKeysPair[0]
        var commonExecOpenPair = React.useState(false)
        var commonExecOpen = commonExecOpenPair[0]
        var quickSelectOpenPair = React.useState(false)
        var quickSelectOpen = quickSelectOpenPair[0]
        // T-U14h r2（P1-01）：高级组默认折叠；「▸ 展开」后才渲染节点 JSON 原文 / 未知键行。
        var advancedOpenPair = React.useState(false)
        var advancedOpen = advancedOpenPair[0] === true
        var subplanFocusPair = React.useState('')
        var subplanFocus = subplanFocusPair[0]
        // T-U14i（C/D）：画布 ↔ 属性区布局方向（上下=默认 / 左右）与分隔尺寸（localStorage 全局偏好，读写 try/catch 容错）。
        var canvasDirPair = React.useState(readCanvasLayoutPref(safePanelStorage()))
        var canvasDir = canvasDirPair[0] === 'horizontal' ? 'horizontal' : 'vertical'
        var canvasSplitInit = readCanvasSplitPref(safePanelStorage(), canvasDir)
        var canvasSplitPair = React.useState(typeof canvasSplitInit === 'number' ? canvasSplitInit : 320)
        var canvasSplit = canvasSplitPair[0]
        var canvasRowRef = React.useRef(null)
        // T-U14i（C）：分隔条控制器——bindings 字段每渲染刷新（方向/当前值/容器宽读取即最新）。
        var canvasSplitBarRef = React.useRef(null)
        var canvasSplitBindingsRef = React.useRef(null)
        if (canvasSplitBindingsRef.current === null) {
          canvasSplitBindingsRef.current = {
            direction: function () { return 'vertical' },
            getSize: function () { return 320 },
            setSize: function () {},
            containerWidth: function () { return 0 },
          }
        }
        if (canvasSplitBarRef.current === null) {
          canvasSplitBarRef.current = createSplitResizer(canvasSplitBindingsRef.current)
        }
        canvasSplitBindingsRef.current.direction = function () { return canvasDir }
        canvasSplitBindingsRef.current.getSize = function () { return canvasSplit }
        canvasSplitBindingsRef.current.containerWidth = function () {
          try {
            if (canvasRowRef.current !== null && typeof canvasRowRef.current.clientWidth === 'number') {
              return canvasRowRef.current.clientWidth
            }
          } catch (error) {
            /* row detached: fall back to unconstrained clamp */
          }
          return 0
        }
        canvasSplitBindingsRef.current.setSize = function (px, phase) {
          var clamped = clampCanvasSplit(canvasDir, px, canvasSplitBindingsRef.current.containerWidth())
          canvasSplitPair[1](clamped)
          if (phase === 'commit') writeCanvasSplitPref(safePanelStorage(), canvasDir, clamped)
        }
        // T-U14i（B）：拖动结束 600ms 防抖自动保存（PUT 走既有模板保存通道；定时器经 trackTimer 登记，
        // 面板卸载时随 resetGlobalTimers 统一清理）。
        var latestDraftBundleRef = React.useRef(null)
        var layoutSavingRef = React.useRef(false)
        var layoutSaveRef = React.useRef(null)
        if (layoutSaveRef.current === null) {
          layoutSaveRef.current = createLayoutAutosave({
            delay: 600,
            save: function () { saveLayoutNow() },
            setTimeout: function (fn, ms) { return trackTimer(setTimeout(fn, ms)) },
            clearTimeout: function (id) { return clearTimeout(id) },
          })
        }
        React.useEffect(function () {
          // T-U14i（B）：latestDraftBundle 每渲染镜像（自动保存回调读取最新草稿/模板/props/busy，不吃首帧闭包）。
          latestDraftBundleRef.current = { flow: flowDraft, name: nameDraft, notes: notesDraft, props: props, template: template, busy: busy }
        })
        var nodeErrorPair = React.useState(null)
        var nodeError = nodeErrorPair[0]
        var busyPair = React.useState('')
        var busy = busyPair[0]
        var statusPair = React.useState(null)
        var status = statusPair[0]
        var savedAtPair = React.useState(null)
        var savedAt = savedAtPair[0]
        var deleteConfirmPair = React.useState(false)
        var deleteConfirm = deleteConfirmPair[0]
        var staleRemotePair = React.useState(false)
        var staleRemote = staleRemotePair[0]
        var lastKeyRef = React.useRef(null)
        var renameEcho = props.renameEcho !== null && typeof props.renameEcho === 'object' ? props.renameEcho : null

        function draftsDirty() {
          if (template === null || typeof template !== 'object') return false
          if (flowDraft !== null && typeof flowDraft === 'object') {
            if (templateJsonText(flowDraft) !== templateJsonText(template.flow)) return true
          }
          if (nameDraft !== (typeof template.name === 'string' ? template.name : '')) return true
          if (notesDraft !== (typeof template.notes === 'string' ? template.notes : '')) return true
          return false
        }

        function resetNodeEditor() {
          selectedNodePair[1](null)
          nodeDraftPair[1](null)
          nodeJsonPair[1]('')
          nodeModePair[1]('fields')
          inspectorJsonPair[1](null)
          nodeErrorPair[1](null)
          advancedOpenPair[1](false)
        }

        function resetDrafts() {
          // 模板切换 / 用户放弃本地修改：全量复位（含状态与已保存标记）。
          if (template === null || typeof template !== 'object') {
            flowDraftPair[1](null)
            namePair[1]('')
            notesPair[1]('')
            resetNodeEditor()
            statusPair[1](null)
            savedAtPair[1](null)
            deleteConfirmPair[1](false)
            staleRemotePair[1](false)
            return
          }
          flowDraftPair[1](
            template.flow !== null && typeof template.flow === 'object'
              ? JSON.parse(JSON.stringify(template.flow))
              : { nodes: [], edges: [] },
          )
          namePair[1](typeof template.name === 'string' ? template.name : '')
          notesPair[1](typeof template.notes === 'string' ? template.notes : '')
          resetNodeEditor()
          statusPair[1](null)
          savedAtPair[1](null)
          deleteConfirmPair[1](false)
          staleRemotePair[1](false)
        }

        function resyncDrafts() {
          // 同一模板的良性刷新（保存回写）：只重置草稿基线，保留状态 / 已保存标记 / 节点编辑现场。
          if (template === null || typeof template !== 'object') return
          flowDraftPair[1](
            template.flow !== null && typeof template.flow === 'object'
              ? JSON.parse(JSON.stringify(template.flow))
              : { nodes: [], edges: [] },
          )
          namePair[1](typeof template.name === 'string' ? template.name : '')
          notesPair[1](typeof template.notes === 'string' ? template.notes : '')
          staleRemotePair[1](false)
        }

        React.useEffect(
          function () {
            var prevKey = lastKeyRef.current === null ? '' : String(lastKeyRef.current.key || '')
            if (templateDraftConflict(prevKey, templateKey, draftsDirty())) {
              // 远端刷新撞上未保存草稿：保留草稿并提示（不静默清空）。
              staleRemotePair[1](true)
            } else {
              var sameTemplate = prevKey !== '' && templateKey !== '' && prevKey.split('|')[0] === templateKey.split('|')[0]
              if (sameTemplate) resyncDrafts()
              else resetDrafts()
            }
            lastKeyRef.current = { key: templateKey }
            // 模板切换时复位子计划下钻焦点（P1-2：不跨模板残留）。
            if (prevKey !== templateKey) subplanFocusPair[1]('')
            // T-U14i P1-1（t14i-review2）：模板切换取消未到点的防抖自动保存——
            // pending 计时到点会读 latestDraftBundleRef（已指向新模板）误 PUT 新模板并误报「自动保存」。
            // 只 cancel 不 flush：避免跨模板并发覆盖；cancel 丢弃的旧模板位置随下一次拖动重写。
            if (prevKey !== templateKey && layoutSaveRef.current !== null) layoutSaveRef.current.cancel()
          },
          [templateKey],
        )

        React.useEffect(
          function () {
            // 列表行重命名回显：同步名称草稿（不动 updatedAt → 不触发复位，不打断其它草稿）。
            if (renameEcho === null || typeof renameEcho.seq !== 'number') return
            if (template === null || typeof template !== 'object') return
            if (String(renameEcho.id) !== String(template.id)) return
            namePair[1](typeof renameEcho.name === 'string' ? renameEcho.name : '')
          },
          [renameEcho === null ? 0 : renameEcho.seq],
        )
        // T-U15a-b（PR-03b）：节点技能模板目录（只读 GET /flow-panel/skill-catalog）+ 分区折叠/下拉选中态。
        var skillCatalogPair = React.useState({ status: 'idle', body: null, error: '' })
        var skillCatalog = skillCatalogPair[0]
        var skillCatalogLoadingRef = React.useRef(false)
        var skillsOpenPair = React.useState(true)
        var skillsOpen = skillsOpenPair[0]
        var skillPickPair = React.useState('')
        var skillPick = skillPickPair[0]
        function loadSkillCatalog() {
          if (skillCatalogLoadingRef.current === true) return
          skillCatalogLoadingRef.current = true
          skillCatalogPair[1]({ status: 'loading', body: null, error: '' })
          var controller = null
          if (typeof AbortController === 'function') {
            try {
              controller = new AbortController()
            } catch (abortInitError) {
              controller = null
            }
          }
          // 失败/超时只落技能分区局部错误提示：不阻塞其它编辑、不自动无限重试（分区里可手动「重试」）。
          var timerId = null
          var timedOut = false
          if (controller !== null) {
            timerId = trackTimer(
              setTimeout(function () {
                timedOut = true
                try {
                  controller.abort()
                } catch (abortError) {
                  /* abort is best-effort */
                }
              }, 8000),
            )
          }
          jsonGet(SKILL_CATALOG_PATH, controller !== null ? controller.signal : null).then(
            function (body) {
              if (timerId !== null) clearTimeout(timerId)
              skillCatalogLoadingRef.current = false
              skillCatalogPair[1]({ status: 'ready', body: body, error: '' })
            },
            function (error) {
              if (timerId !== null) clearTimeout(timerId)
              skillCatalogLoadingRef.current = false
              skillCatalogPair[1]({
                status: 'error',
                body: null,
                error: timedOut
                  ? '技能目录加载超时'
                  : '技能目录加载失败：' + textOf(error && error.message ? error.message : error),
              })
            },
          )
        }
        React.useEffect(
          function () {
            // 模板详情就绪后拉一次技能目录（挂载/模板切换触发；失败不自动重试）。
            if (template === null || typeof template !== 'object') return
            loadSkillCatalog()
          },
          [templateKey],
        )
        if (props.selectedId === null || props.selectedId === undefined || props.selectedId === '') {
          return h('div', { style: styles.empty }, '选择左侧模板查看完整配置与流程图。')
        }
        if (props.loading && props.template === null) return h('div', { style: styles.empty }, '加载模板详情…')
        if (props.error !== null && props.error !== undefined) {
          return h('div', { style: styles.empty }, '模板详情不可用：' + textOf(props.error))
        }
        if (template === null || typeof template !== 'object') return h('div', { style: styles.empty }, '模板详情不可用。')
        var flow = flowDraft !== null && typeof flowDraft === 'object'
          ? flowDraft
          : template.flow !== null && typeof template.flow === 'object'
            ? template.flow
            : {}
        var nodes = Array.isArray(flow.nodes) ? flow.nodes : []
        var edges = Array.isArray(flow.edges) ? flow.edges : []
        var source = template.source !== null && typeof template.source === 'object' ? template.source : {}
        // T-U14i（B/C/D）：是否有手动位置（控制「重置布局」按钮显隐）+ 画布工具栏附加节点
        // （上下/左右布局分段按钮 + 重置布局小按钮；方向切换写 localStorage 全局偏好）。
        var hasManualPositions =
          flow.layout !== null && typeof flow.layout === 'object' &&
          flow.layout.positions !== null && typeof flow.layout.positions === 'object' &&
          Object.keys(flow.layout.positions).length > 0
        var canvasToolbarExtra = [
          canvasLayoutToggleNodes(h, styles, canvasDir, function (nextDir) {
            canvasDirPair[1](nextDir)
            writeCanvasLayoutPref(safePanelStorage(), nextDir)
          }),
          hasManualPositions
            ? h('button', {
                type: 'button',
                style: styles.graphBtn,
                title: '清除手动拖动的节点位置，恢复自动布局（并自动保存）',
                onClick: resetCanvasLayout,
              }, '重置布局')
            : null,
          canvasRevChipNodes(h, styles),
        ]

        function selectNode(nodeId, path) {
          var node = templateNodeAt(flow, nodeId, path)
          if (node === null) return
          selectedNodePair[1]({ id: String(nodeId), path: typeof path === 'string' && path !== '' ? path : '/' })
          var copy
          try {
            copy = JSON.parse(JSON.stringify(node))
          } catch (error) {
            copy = null
          }
          nodeDraftPair[1](copy)
          nodeJsonPair[1](templateJsonText(node))
          nodeModePair[1]('fields')
          inspectorJsonPair[1](buildInspectorJson(node))
          nodeErrorPair[1](null)
          // 换节点即复位组内「显示全部已知键」/ 通用执行键小节开关（P0-2 默认口径）。
          showAllKeysPair[1]({})
          commonExecOpenPair[1](false)
          inspectorScrollIntoView(inspectorRef)
        }

        function buildInspectorJson(node) {
          var groups = nodeInspectorGroups(node)
          var texts = {}
          for (var groupIndex = 0; groupIndex < groups.groups.length; groupIndex += 1) {
            var rows = groups.groups[groupIndex].rows
            for (var rowIndex = 0; rowIndex < rows.length; rowIndex += 1) {
              var row = rows[rowIndex]
              if (row.kind !== 'json') continue
              texts[row.path] = row.value === undefined || row.value === null ? '' : templateJsonText(row.value)
            }
          }
          return texts
        }

        function setInspectorJsonText(path, text) {
          var next = Object.assign({}, inspectorJson !== null && typeof inspectorJson === 'object' ? inspectorJson : {})
          next[path] = text
          inspectorJsonPair[1](next)
        }

        function setInspectorDraftPath(path, value) {
          // 字段轨实时编辑：顶层标量沿用 mergeTemplateNodeFields（id 保护 / 空串删键）；
          // 其余键写进 nodeDraft 草稿副本（agentOptions 落点保持顶层/config 双兼容）。
          if (nodeDraft === null || typeof nodeDraft !== 'object') return
          if (path === 'type' || path === 'title' || path === 'name' || path === 'prompt') {
            var fields = {}
            fields[path] = value
            var merged = mergeTemplateNodeFields(nodeDraft, fields)
            if (merged !== null) nodeDraftPair[1](merged)
            return
          }
          var next
          try {
            next = JSON.parse(JSON.stringify(nodeDraft))
          } catch (error) {
            return
          }
          applyInspectorSet(next, path, value)
          nodeDraftPair[1](next)
        }

        function tryParseNodeJson(text, label) {
          var parsed
          try {
            parsed = JSON.parse(text)
          } catch (error) {
            return { ok: false, error: label + ' 解析失败：' + (error && error.message ? error.message : String(error)) }
          }
          if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
            return { ok: false, error: label + ' 必须是 JSON 对象' }
          }
          return { ok: true, value: parsed }
        }

        function buildNodeFromFields() {
          // 字段轨 → 节点对象：标量行已实时并入 nodeDraft；此处并入检查器全部 JSON 行
          // （空文本 = 删除该键；非对象 JSON 行仅要求可解析，原样落键）。
          if (nodeDraft === null || typeof nodeDraft !== 'object') {
            return { ok: false, error: '节点草稿不可用' }
          }
          var next
          try {
            next = JSON.parse(JSON.stringify(nodeDraft))
          } catch (error) {
            return { ok: false, error: '节点草稿无法复制' }
          }
          var groups = nodeInspectorGroups(next)
          var texts = inspectorJson !== null && typeof inspectorJson === 'object' ? inspectorJson : {}
          for (var groupIndex = 0; groupIndex < groups.groups.length; groupIndex += 1) {
            var rows = groups.groups[groupIndex].rows
            for (var rowIndex = 0; rowIndex < rows.length; rowIndex += 1) {
              var row = rows[rowIndex]
              if (row.kind !== 'json') continue
              var rowText = String(
                texts[row.path] !== undefined
                  ? texts[row.path]
                  : row.value === undefined || row.value === null
                    ? ''
                    : templateJsonText(row.value),
              ).trim()
              if (rowText === '') {
                applyInspectorSet(next, row.path, '')
                continue
              }
              var rowParsed
              try {
                rowParsed = JSON.parse(rowText)
              } catch (error) {
                return { ok: false, error: row.label + ' 解析失败：' + (error && error.message ? error.message : String(error)) }
              }
              applyInspectorSet(next, row.path, rowParsed)
            }
          }
          return { ok: true, node: next }
        }

        function applyNodeDraft() {
          if (selectedNode === null) return flow
          var parsed
          if (nodeMode === 'json') {
            try {
              parsed = JSON.parse(nodeJson)
            } catch (error) {
              nodeErrorPair[1]('节点 JSON 解析失败：' + (error && error.message ? error.message : String(error)))
              return null
            }
            if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
              nodeErrorPair[1]('节点 JSON 必须是对象')
              return null
            }
          } else {
            var built = buildNodeFromFields()
            if (!built.ok) {
              nodeErrorPair[1](built.error)
              return null
            }
            parsed = built.node
          }
          if (String(parsed.id) !== String(selectedNode.id)) {
            nodeErrorPair[1]('节点 id 不可修改（应保持为 ' + textOf(selectedNode.id) + '）')
            return null
          }
          var nextFlow = replaceTemplateNode(flow, selectedNode.id, selectedNode.path, parsed)
          if (nextFlow === null) {
            nodeErrorPair[1]('找不到被编辑的节点')
            return null
          }
          flowDraftPair[1](nextFlow)
          nodeErrorPair[1](null)
          statusPair[1]({ kind: 'dim', text: '节点修改已应用到草稿（● 未保存）' })
          return nextFlow
        }

        function switchNodeMode(mode) {
          if (mode === nodeMode || selectedNode === null) return
          if (mode === 'json') {
            // 字段 → JSON：以当前草稿对象为准（先把 JSON 子框并入草稿，再序列化）。
            var built = buildNodeFromFields()
            if (!built.ok) {
              nodeErrorPair[1](built.error)
              return
            }
            nodeDraftPair[1](built.node)
            nodeJsonPair[1](templateJsonText(built.node))
            nodeErrorPair[1](null)
            nodeModePair[1]('json')
            return
          }
          // JSON → 字段：解析当前 JSON 文本；失败留在 JSON 轨并提示（红字保留）。
          var parsed = null
          try {
            parsed = JSON.parse(nodeJson)
          } catch (error) {
            parsed = null
          }
          if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
            nodeErrorPair[1]('JSON 解析失败：先修正后再切换到字段轨')
            return
          }
          if (String(parsed.id) !== String(selectedNode.id)) {
            nodeErrorPair[1]('节点 id 不可修改：先修正后再切换到字段轨')
            return
          }
          nodeDraftPair[1](parsed)
          inspectorJsonPair[1](buildInspectorJson(parsed))
          nodeErrorPair[1](null)
          nodeModePair[1]('fields')
        }

        function validateTemplate() {
          var nextFlow = applyNodeDraft()
          if (nextFlow === null) return
          busyPair[1]('validating')
          statusPair[1](null)
          jsonSend(TEMPLATES_PATH + '/validate', 'PUT', {
            id: template.id,
            name: nameDraft,
            flow: nextFlow,
          })
            .then(
              function (body) {
                busyPair[1]('')
                var violations = body && Array.isArray(body.violations) ? body.violations : []
                // T-U14g：violations 结构化落账（含 nodeId 的条目渲染成「定位」按钮，点击选中并高亮节点）。
                var violationItems = violations.map(function (v) {
                  if (v !== null && typeof v === 'object') {
                    return {
                      message: textOf(v.message !== undefined ? v.message : v),
                      nodeId: v.nodeId !== undefined && v.nodeId !== null ? String(v.nodeId) : null,
                    }
                  }
                  return { message: textOf(v), nodeId: null }
                })
                statusPair[1]({
                  kind: body && body.valid === true ? 'ok' : 'error',
                  // r4：失败态对齐 shot2——摘要行只报数量（✗ 校验未通过（N 项）），逐条消息
                  // 由下方 violationBox 红框卡承载，不再与卡片重复。
                  text:
                    body && body.valid === true
                      ? '校验通过（engineFace=' + textOf(body.engineFace) + '，' + textOf(body.nodeCount) + ' 节点）'
                      : '✗ 校验未通过（' + violations.length + ' 项）',
                  violations: violationItems,
                })
              },
              function (error) {
                busyPair[1]('')
                statusPair[1]({ kind: 'error', text: '校验失败：' + textOf(error && error.message ? error.message : error) })
              },
            )
        }

        function saveTemplate() {
          var nextFlow = applyNodeDraft()
          if (nextFlow === null) return
          busyPair[1]('saving')
          statusPair[1](null)
          jsonSend(TEMPLATES_PATH + '/' + encodeURIComponent(String(template.id)), 'PUT', {
            name: nameDraft,
            notes: notesDraft,
            flow: nextFlow,
          }).then(
            function (body) {
              busyPair[1]('')
              var saved = body && body.template && typeof body.template === 'object' ? body.template : null
              if (saved !== null) {
                flowDraftPair[1](JSON.parse(JSON.stringify(saved.flow || nextFlow)))
                namePair[1](typeof saved.name === 'string' ? saved.name : nameDraft)
                notesPair[1](typeof saved.notes === 'string' ? saved.notes : notesDraft)
              }
              savedAtPair[1](formatClock(new Date().toISOString()))
              statusPair[1]({ kind: 'ok', text: '模板已保存（名称/流程/备注已更新）' })
              deleteConfirmPair[1](false)
              if (typeof props.onChanged === 'function') props.onChanged(template.id, saved)
            },
            function (error) {
              busyPair[1]('')
              statusPair[1]({ kind: 'error', text: '保存失败：' + textOf(error && error.message ? error.message : error) })
            },
          )
        }

        /**
         * T-U14i（B）：拖动结束后的自动保存——与 saveTemplate 同一 PUT 通道（jsonSend + TEMPLATES_PATH/<id>），
         * 读 latestDraftBundleRef（最新草稿镜像）不吃首帧闭包；失败只标 warn 状态（位置保留在草稿，不丢）。
         */
        function saveLayoutNow() {
          var bundle = latestDraftBundleRef.current
          if (bundle === null || bundle.template === null || typeof bundle.template !== 'object') return
          if (layoutSavingRef.current === true) return
          if (bundle.busy === 'validating' || bundle.busy === 'deleting' || bundle.busy === 'saving') return
          var nextFlow = null
          try {
            nextFlow = bundle.flow !== null && typeof bundle.flow === 'object' ? JSON.parse(JSON.stringify(bundle.flow)) : null
          } catch (error) {
            nextFlow = null
          }
          if (nextFlow === null) return
          layoutSavingRef.current = true
          busyPair[1]('saving')
          statusPair[1](null)
          jsonSend(TEMPLATES_PATH + '/' + encodeURIComponent(String(bundle.template.id)), 'PUT', {
            name: bundle.name,
            notes: bundle.notes,
            flow: nextFlow,
          }).then(
            function (body) {
              layoutSavingRef.current = false
              busyPair[1]('')
              var saved = body && body.template && typeof body.template === 'object' ? body.template : null
              if (saved !== null) {
                flowDraftPair[1](JSON.parse(JSON.stringify(saved.flow || nextFlow)))
                namePair[1](typeof saved.name === 'string' ? saved.name : bundle.name)
                notesPair[1](typeof saved.notes === 'string' ? saved.notes : bundle.notes)
              }
              savedAtPair[1](formatClock(new Date().toISOString()))
              statusPair[1]({ kind: 'ok', text: '画布布局已自动保存（节点位置已写入模板）' })
              deleteConfirmPair[1](false)
              if (bundle.props !== null && typeof bundle.props === 'object' && typeof bundle.props.onChanged === 'function') {
                bundle.props.onChanged(bundle.template.id, saved)
              }
            },
            function (error) {
              layoutSavingRef.current = false
              busyPair[1]('')
              statusPair[1]({
                kind: 'warn',
                text: '布局自动保存失败：' + textOf(error && error.message ? error.message : error) + '（节点位置保留在草稿，可手动「保存模板」）',
              })
            },
          )
        }

        /** T-U14i（B）：拖动中——写 flowDraft.layout.positions（`path|nodeId` 稳定键，浅克隆三层不改原引用）。 */
        function setNodeCanvasPosition(positionKey, x, y) {
          var base = flowDraft !== null && typeof flowDraft === 'object'
            ? flowDraft
            : template.flow !== null && typeof template.flow === 'object'
              ? template.flow
              : { nodes: [], edges: [] }
          var layout = base.layout !== null && typeof base.layout === 'object' ? base.layout : {}
          var positions = layout.positions !== null && typeof layout.positions === 'object' ? layout.positions : {}
          var next = Object.assign({}, base)
          next.layout = Object.assign({}, layout)
          next.layout.positions = Object.assign({}, positions)
          next.layout.positions[positionKey] = { x: Math.round(x), y: Math.round(y) }
          flowDraftPair[1](next)
        }

        /** T-U14i（B）：拖动结束——600ms 防抖自动保存（连拖只重置计时）。 */
        function handleTemplateNodeDragEnd() {
          if (layoutSaveRef.current !== null) layoutSaveRef.current.schedule()
        }

        /** T-U14i（B）：「重置布局」——清除全部手动位置（恢复自动布局）并安排自动保存。 */
        function resetCanvasLayout() {
          var base = flowDraft !== null && typeof flowDraft === 'object'
            ? flowDraft
            : template.flow !== null && typeof template.flow === 'object'
              ? template.flow
              : { nodes: [], edges: [] }
          var layout = base.layout !== null && typeof base.layout === 'object' ? base.layout : {}
          var next = Object.assign({}, base)
          next.layout = Object.assign({}, layout)
          next.layout.positions = {}
          flowDraftPair[1](next)
          if (layoutSaveRef.current !== null) layoutSaveRef.current.schedule()
        }

        function deleteTemplate() {
          busyPair[1]('deleting')
          statusPair[1](null)
          jsonSend(TEMPLATES_PATH + '/' + encodeURIComponent(String(template.id)), 'DELETE', {})
            .then(
              function () {
                busyPair[1]('')
                if (typeof props.onDeleted === 'function') props.onDeleted(template.id)
              },
              function (error) {
                busyPair[1]('')
                statusPair[1]({ kind: 'error', text: '删除失败：' + textOf(error && error.message ? error.message : error) })
              },
            )
        }

        var selectedNodeValue = selectedNode === null ? null : templateNodeAt(flow, selectedNode.id, selectedNode.path)
        var quickEntries = templateNodeEntries(flow)
        var draftDirty = draftsDirty()
        var statusBadge = null
        if (busy === 'saving') statusBadge = h('span', { style: styles.dim }, '保存中…')
        else if (busy === 'validating') statusBadge = h('span', { style: styles.dim }, '校验中…')
        else if (staleRemote) statusBadge = h('span', { style: styles.warnLine }, '● 远端已更新（本地有未保存草稿）')
        else if (draftDirty) statusBadge = h('span', { style: styles.warnLine }, '● 未保存')
        else if (savedAt !== null) statusBadge = h('span', { style: styles.statusOk }, '✓ 已保存 ' + textOf(savedAt))
        else statusBadge = h('span', { style: styles.dim }, '无未保存修改')
        var busyOn = busy !== ''

        function inspectorRowView(row) {
          var control = null
          if (row.kind === 'readonly') {
            control = h('span', { style: styles.mono }, textOf(row.value))
          } else if (row.kind === 'readonlyJson') {
            control = h('pre', { style: styles.pre }, templateJsonText(row.value))
          } else if (row.kind === 'subplanSummary') {
            // T-U14h r2（P1-01）：声明子计划改紧凑 chips（mode=declared / share=… / N 节点）；全量编辑走 JSON 轨。
            var summaryParts = textOf(row.value).split(' · ')
            control = h(
              'div',
              { style: { display: 'flex', flexWrap: 'wrap', gap: '4px', paddingTop: '3px' } },
              summaryParts.map(function (part, partIndex) {
                return h(
                  'span',
                  { key: 'subplan-chip-' + partIndex, style: Object.assign({}, styles.chipProto, { padding: '1px 7px', display: 'inline-block' }) },
                  part,
                )
              }),
            )
          } else if (row.kind === 'text' || row.kind === 'number') {
            var rowHasValue = inspectorRowHasValue(row.value)
            control = h('input', {
              style: styles.inspectorInput,
              value: row.value === undefined || row.value === null ? '' : String(row.value),
              disabled: busyOn,
              // P0-2：占位语义不写行名（值缺省行本就不常显；「留空 = 不设置」提示语义）。
              placeholder: rowHasValue ? '' : '（留空 = 不设置）',
              onChange: function (event) {
                var text = event && event.target ? event.target.value : ''
                if (row.kind === 'number') {
                  var trimmed = text.trim()
                  setInspectorDraftPath(row.path, /^-?\d+(\.\d+)?$/.test(trimmed) ? Number(trimmed) : text)
                } else {
                  setInspectorDraftPath(row.path, text)
                }
              },
            })
          } else if (row.kind === 'textarea') {
            // T-U14j（B）：textarea 行按内容自适应行数（提示词类最小 4 行、其余 3 行，上限 20 行，
            // 超限内部滚动）——旧行为固定 rows=5/3，长提示词只露一截（用户 2026-12-17 反馈「显示不全」）。
            var promptRows = autoHeightRows(
              row.value,
              row.path === 'prompt' || row.path.indexOf('prompt') !== -1 ? 4 : 3,
              20,
            )
            control = h('textarea', {
              style: Object.assign({}, styles.textarea, { maxHeight: '420px', overflowY: 'auto' }),
              rows: promptRows,
              value: row.value === undefined || row.value === null ? '' : String(row.value),
              disabled: busyOn,
              placeholder: inspectorRowHasValue(row.value) ? '' : '（未设置）',
              onChange: function (event) {
                setInspectorDraftPath(row.path, event && event.target ? event.target.value : '')
              },
            })
          } else if (row.kind === 'json') {
            var rowText =
              inspectorJson !== null && typeof inspectorJson === 'object' && inspectorJson[row.path] !== undefined
                ? inspectorJson[row.path]
                : row.value === undefined || row.value === null
                  ? ''
                  : templateJsonText(row.value)
            control = h('textarea', {
              // T-U14j（B）：JSON 轨同样自适应行数（旧行为无 rows 属性 → 浏览器缺省 2 行，大 JSON 只露两行）。
              style: Object.assign({}, styles.textarea, { maxHeight: '480px', overflowY: 'auto' }),
              rows: autoHeightRows(rowText, 3, 24),
              value: rowText,
              disabled: busyOn,
              spellCheck: false,
              placeholder: '（JSON，空 = 删除）',
              onChange: function (event) {
                setInspectorJsonText(row.path, event && event.target ? event.target.value : '')
              },
            })
          } else if (row.kind === 'select') {
            var optionList = Array.isArray(row.options) ? row.options : ['']
            var currentOption = row.value === undefined || row.value === null || row.value === '' ? '' : String(row.value)
            control = h(
              'div',
              { style: styles.quickRow },
              optionList.map(function (option) {
                return h(
                  'button',
                  {
                    type: 'button',
                    key: 'insp-sel-' + row.path + '-' + (option === '' ? 'empty' : option),
                    style: (option === '' ? currentOption === '' : currentOption === String(option)) ? styles.quickBtnActive : styles.quickBtn,
                    onClick: function () {
                      setInspectorDraftPath(row.path, option)
                    },
                  },
                  option === '' ? '（空）' : option,
                )
              }),
            )
          }
          return h(
            'div',
            { key: 'insp-row-' + row.path, style: styles.inspectorRow },
            // P0-1：label 单行省略；title 携带原始写入路径（agentOptions.* 等 hover 可读全文）。
            h('span', { style: styles.inspectorLabel, title: row.path }, row.label),
            h('div', { style: styles.fieldValue }, control),
          )
        }

        var nodeInspection =
          selectedNode === null
            ? null
            : nodeInspectorGroups(
                nodeDraft !== null && typeof nodeDraft === 'object' ? nodeDraft : selectedNodeValue,
                typeof selectedNode.path === 'string' ? selectedNode.path : '/',
              )
        function toggleGroupAllKeys(groupId) {
          var next = Object.assign({}, showAllKeys)
          next[groupId] = next[groupId] !== true
          showAllKeysPair[1](next)
        }
        var fieldEditor =
          nodeInspection === null
            ? null
            : h(
                'div',
                { style: styles.insGridProto },
                nodeInspection.groups.map(function (group) {
                  // T-U14h：对齐原型——只渲染矩阵/有值行；不显示「显示全部已知键」「通用执行键」附加折叠。
                  var groupRows = group.rows
                  // P2：提示词与输入组附 prompt 占位符 chips（去重，静态分析草稿值）。
                  var promptChips = null
                  if (group.id === 'input') {
                    for (var inputIndex = 0; inputIndex < groupRows.length; inputIndex += 1) {
                      if (
                        groupRows[inputIndex].kind === 'textarea' &&
                        groupRows[inputIndex].path.indexOf('prompt') !== -1
                      ) {
                        var placeholderNames = inspectorPlaceholderNames(groupRows[inputIndex].value)
                        if (placeholderNames.length > 0) {
                          promptChips = h(
                            'div',
                            { style: Object.assign({}, styles.inspectorRow, { marginTop: '7px' }) },
                            h('span', { style: Object.assign({}, styles.inspectorLabel, { textAlign: 'right', fontWeight: '400' }) }, '模板占位符'),
                            h('div', { style: { minWidth: '0' } },
                            placeholderNames.map(function (name) {
                              return h(
                                'span',
                                { key: 'insp-ph-' + name, style: Object.assign({}, styles.chipProto, { marginRight: '4px', marginBottom: '2px', display: 'inline-block' }) },
                                '{{' + name + '}}',
                              )
                            }),
                            ),
                          )
                        }
                        break
                      }
                    }
                  }
                  var bodyRows = groupRows.map(function (row) {
                    return inspectorRowView(row)
                  })
                  var bodyEmpty = bodyRows.length === 0
                  if (group.id === 'advanced') {
                    // T-U14j（B）：整节点 JSON 只读预览同样按内容自适应（上限 24 行，超出内部滚动）。
                    var advancedJsonText = templateJsonText(
                      nodeDraft !== null && typeof nodeDraft === 'object' ? nodeDraft : selectedNodeValue,
                    )
                    return h(
                      'div',
                      { key: 'insp-advanced', style: styles.gcardProto, role: 'button', tabIndex: 0,
                        onClick: function (event) {
                          if (event && event.target && event.target.tagName === 'TEXTAREA') return
                          advancedOpenPair[1](!advancedOpen)
                        },
                        onKeyDown: function (event) {
                          if (event && event.target !== event.currentTarget) return
                          if (event && (event.key === 'Enter' || event.key === ' ')) {
                            if (typeof event.preventDefault === 'function') event.preventDefault()
                            advancedOpenPair[1](!advancedOpen)
                          }
                        },
                      },
                      h(
                        'div',
                        { style: Object.assign({}, styles.gcardTitleProto, { marginBottom: '0' }) },
                        h('span', { style: styles.gcardBarProto }),
                        group.title,
                        h('span', { style: { marginLeft: 'auto', fontWeight: '400', fontSize: '11px', color: tv(TOKENS.labelSecondary) } }, advancedOpen ? '▾ 收起' : '▸ 展开'),
                      ),
                      advancedOpen
                        ? h(
                            'div',
                            { style: { marginTop: '8px', display: 'flex', flexDirection: 'column', gap: '6px' } },
                            bodyRows.length > 0 ? bodyRows : h('div', { style: Object.assign({}, styles.dim, { fontSize: '11px' }) }, group.emptyText),
                            h('textarea', {
                              style: Object.assign({}, styles.textarea, { minHeight: '140px', maxHeight: '440px', overflowY: 'auto' }),
                              value: advancedJsonText,
                              readOnly: true,
                              spellCheck: false,
                              rows: autoHeightRows(advancedJsonText, 8, 24),
                            }),
                            h('span', { style: Object.assign({}, styles.dim, { fontSize: '11px' }) }, '整节点 JSON 原文（只读预览）；编辑请切「JSON」轨。'),
                          )
                        : null,
                    )
                  }
                  return h(
                    'div',
                    { key: 'insp-' + group.id, style: styles.gcardProto },
                    h('div', { style: styles.gcardTitleProto }, h('span', { style: styles.gcardBarProto }), group.title),
                    bodyEmpty ? h('div', { style: Object.assign({}, styles.dim, { fontSize: '11px' }) }, group.emptyText) : null,
                    bodyRows,
                    promptChips,
                  )
                }),
              )
        var jsonEditor = h('textarea', {
          // T-U14j（B）：JSON 轨编辑器自适应行数（最小 10 行、上限 30 行，超出内部滚动，不再恒 220px）。
          style: Object.assign({}, styles.textarea, { minHeight: '220px', maxHeight: '560px', overflowY: 'auto', margin: '10px 12px', width: 'calc(100% - 24px)' }),
          rows: autoHeightRows(nodeJson, 10, 30),
          value: nodeJson,
          disabled: busyOn,
          spellCheck: false,
          onChange: function (event) {
            nodeJsonPair[1](event && event.target ? event.target.value : '')
          },
        })
        function drillIntoSubplan() {
          // P1-2（§4）：带子计划节点选中后，检查器标题行「⤓ 下钻子计划」→ 画布切到该子计划层。
          if (selectedNode === null) return
    var basePath =
      typeof selectedNode.path === 'string' && selectedNode.path !== '' && selectedNode.path !== '/'
        ? selectedNode.path
        : ''
    var targetPath = basePath + '/' + String(selectedNode.id)
    subplanFocusPair[1](targetPath)
    // T-U14h P0-07：一次下钻同时切中选中与检查器到子层首节点（画布/选中/检查器同层，不靠再点一次卡片）。
    var firstNodeId = firstTemplateNodeIdAtPath(flow, targetPath)
    if (firstNodeId !== '') selectNode(firstNodeId, targetPath)
        }
        var selectedNodeHasSubplan =
          selectedNodeValue !== null &&
          typeof selectedNodeValue === 'object' &&
          selectedNodeValue.config !== null &&
          typeof selectedNodeValue.config === 'object' &&
          selectedNodeValue.config.subplan !== undefined
        // T-U15a-b（PR-03b）：技能分区（仅 session 节点 + 字段轨）。改动全部落节点草稿
        // （nodeDraft），经既有「应用节点修改」并入 flowDraft、再走既有「保存模板」通道。
        function applySkillMutation(result) {
          if (result === null || result.ok !== true || result.node === null || typeof result.node !== 'object') {
            nodeErrorPair[1](
              result !== null && typeof result.error === 'string' && result.error !== '' ? result.error : '技能修改失败',
            )
            return null
          }
          nodeErrorPair[1](null)
          nodeDraftPair[1](result.node)
          return result.node
        }
        function skillsBaseDraft() {
          if (nodeDraft !== null && typeof nodeDraft === 'object') return nodeDraft
          if (selectedNodeValue !== null && typeof selectedNodeValue === 'object') {
            try {
              return JSON.parse(JSON.stringify(selectedNodeValue))
            } catch (cloneError) {
              return null
            }
          }
          return null
        }
        function handleSkillAdd() {
          if (skillCatalog.status !== 'ready') return
          var catalogIndex = skillCatalogIndex(skillCatalog.body)
          var record = catalogIndex.byId[skillPick]
          if (record === undefined) {
            nodeErrorPair[1]('请先在下拉中选择技能模板')
            return
          }
          var base = skillsBaseDraft()
          if (base === null) {
            nodeErrorPair[1]('节点草稿未就绪，请重新选中节点')
            return
          }
          if (skillEntriesOf(base).length >= 4) {
            nodeErrorPair[1]('最多 4 个技能（引擎上限），请先移除一个')
            return
          }
          var nextNode = applySkillMutation(skillEntryAdd(base, record))
          if (nextNode !== null) skillPickPair[1]('')
        }
        function skillEventValue(event) {
          return event !== null && event !== undefined && event.target !== null && event.target !== undefined && typeof event.target.value === 'string'
            ? event.target.value
            : ''
        }
        function buildSkillsSection() {
          if (nodeInspection === null || nodeInspection.type !== 'session') return null
          var base = nodeDraft !== null && typeof nodeDraft === 'object' ? nodeDraft : selectedNodeValue
          var entries = base !== null && typeof base === 'object' ? skillEntriesOf(base) : []
          var catalogIndex = skillCatalog.status === 'ready' ? skillCatalogIndex(skillCatalog.body) : { templates: [], byId: {} }
          var entryRows = entries.map(function (entry, entryIndex) {
            var record = catalogIndex.byId[entry.id] !== undefined ? catalogIndex.byId[entry.id] : null
            var paramKeys =
              record !== null && record.placeholders.length > 0
                ? record.placeholders
                : Object.keys(entry.params !== undefined && entry.params !== null ? entry.params : {})
            var paramRows = paramKeys.map(function (paramKey) {
              var rawValue =
                entry.params !== undefined && entry.params !== null && entry.params[paramKey] !== undefined
                  ? entry.params[paramKey]
                  : ''
              var paramValue = typeof rawValue === 'string' ? rawValue : String(rawValue)
              return h(
                'div',
                { key: 'tpl-skill-param-' + entryIndex + '-' + paramKey, style: styles.skillParamRowProto },
                h(
                  'span',
                  {
                    style: styles.skillKeyLabelProto,
                    title: '写入 config.skills[' + entryIndex + '].params.' + paramKey + '；留空 = 不写入该参数',
                  },
                  paramKey,
                ),
                h('input', {
                  style: styles.inspectorInput,
                  value: paramValue,
                  placeholder: paramKey === 'NODE_ID' ? '（留空自动取节点 ID）' : '（留空 = 不写入）',
                  onChange: function (event) {
                    applySkillMutation(
                      skillEntrySetParam(skillsBaseDraft(), entryIndex, paramKey, skillEventValue(event)),
                    )
                  },
                }),
              )
            })
            return h(
              'div',
              { key: 'tpl-skill-' + entryIndex + '-' + entry.id, style: styles.skillEntryProto },
              h(
                'div',
                { style: styles.skillEntryHeadProto },
                h(
                  'span',
                  { style: { fontWeight: '700', fontSize: '12px', color: tv(TOKENS.labelPrimary) } },
                  record !== null ? record.name : entry.id,
                ),
                h('span', { style: styles.mono }, entry.id),
                record === null ? h('span', { style: styles.skillMissingChipProto }, '目录中不存在') : null,
                entry.mode === 'replace'
                  ? h('span', { style: styles.inspectorChip }, '替换模板正文')
                  : h('span', { style: styles.inspectorChip }, '追加到提示词'),
                h(
                  'div',
                  { style: { marginLeft: 'auto', display: 'flex', alignItems: 'center', gap: '6px' } },
                  h(
                    'div',
                    { style: styles.seg },
                    h(
                      'button',
                      {
                        type: 'button',
                        style: entry.mode !== 'replace' ? styles.segBtnOn : styles.segBtn,
                        title: '追加：原提示词后附加技能正文',
                        onClick: function () {
                          applySkillMutation(skillEntrySetMode(skillsBaseDraft(), entryIndex, 'append'))
                        },
                      },
                      '追加',
                    ),
                    h(
                      'button',
                      {
                        type: 'button',
                        style: entry.mode === 'replace' ? styles.segBtnOn : styles.segBtn,
                        title: '替换：仅用技能正文作为节点提示词',
                        onClick: function () {
                          applySkillMutation(skillEntrySetMode(skillsBaseDraft(), entryIndex, 'replace'))
                        },
                      },
                      '替换',
                    ),
                  ),
                  h(
                    'button',
                    {
                      type: 'button',
                      style: styles.miniBtnDanger,
                      onClick: function () {
                        applySkillMutation(skillEntryRemove(skillsBaseDraft(), entryIndex))
                      },
                    },
                    '移除',
                  ),
                ),
              ),
              record !== null && record.description !== ''
                ? h('div', { style: Object.assign({}, styles.dim, { fontSize: '11px' }) }, record.description)
                : null,
              paramRows.length > 0
                ? h('div', { style: styles.skillParamGridProto }, paramRows)
                : h('div', { style: Object.assign({}, styles.dim, { fontSize: '11px' }) }, '该模板无需参数。'),
            )
          })
          var catalogStateNode = null
          if (skillCatalog.status === 'loading') {
            catalogStateNode = h('div', { style: styles.hintLine }, '技能目录加载中…')
          } else if (skillCatalog.status === 'error') {
            catalogStateNode = h(
              'div',
              { style: styles.skillEntryHeadProto },
              h('span', { style: Object.assign({}, styles.formError, { margin: '0' }) }, skillCatalog.error),
              h(
                'button',
                {
                  type: 'button',
                  style: styles.linkButton,
                  onClick: function () {
                    loadSkillCatalog()
                  },
                },
                '重试',
              ),
            )
          } else if (skillCatalog.status === 'ready' && catalogIndex.templates.length === 0) {
            catalogStateNode = h('div', { style: Object.assign({}, styles.dim, { fontSize: '11px' }) }, '目录为空（无可用技能模板）。')
          }
          var addDisabled = skillCatalog.status !== 'ready' || catalogIndex.templates.length === 0
          return h(
            'div',
            { key: 'tpl-skills', style: Object.assign({}, styles.gcardProto, { marginTop: '8px' }), 'data-skills-section': 'true' },
            h(
              'div',
              {
                style: Object.assign({}, styles.gcardTitleProto, { marginBottom: '0', cursor: 'pointer' }),
                role: 'button',
                tabIndex: 0,
                onClick: function () {
                  skillsOpenPair[1](!skillsOpen)
                },
                onKeyDown: function (event) {
                  if (event && event.target !== event.currentTarget) return
                  if (event && (event.key === 'Enter' || event.key === ' ')) {
                    if (typeof event.preventDefault === 'function') event.preventDefault()
                    skillsOpenPair[1](!skillsOpen)
                  }
                },
              },
              h('span', { style: styles.gcardBarProto }),
              '技能模板（Skills）',
              h('span', { style: styles.chipProto }, String(entries.length) + ' / 4'),
              h(
                'span',
                { style: { marginLeft: 'auto', fontWeight: '400', fontSize: '11px', color: tv(TOKENS.labelSecondary) } },
                skillsOpen ? '▾ 收起' : '▸ 展开',
              ),
            ),
            skillsOpen
              ? h(
                  'div',
                  { style: { marginTop: '8px', display: 'flex', flexDirection: 'column', gap: '6px' } },
                  h(
                    'div',
                    { style: Object.assign({}, styles.dim, { fontSize: '11px' }) },
                    '追加 = 原提示词后附加技能正文；替换 = 仅用技能正文。模式对本节点全部技能统一生效（切换任一条即整节点切换）；参数写入节点 config.skills，经「应用节点修改」→「保存模板」生效；未配置技能的节点按原提示词运行。',
                  ),
                  catalogStateNode,
                  entryRows.length > 0
                    ? entryRows
                    : h('div', { style: Object.assign({}, styles.dim, { fontSize: '11px' }) }, '未选择技能模板；节点按原提示词运行。'),
                  h(
                    'div',
                    { style: styles.skillEntryHeadProto },
                    h(
                      'select',
                      {
                        style: styles.skillSelectProto,
                        value: skillPick,
                        onChange: function (event) {
                          skillPickPair[1](skillEventValue(event))
                        },
                      },
                      h('option', { value: '' }, skillCatalog.status === 'ready' ? '选择技能模板…' : '（目录未加载）'),
                      catalogIndex.templates.map(function (record) {
                        var optionText = record.name !== record.id ? record.name + '（' + record.id + '）' : record.id
                        return h('option', { key: 'tpl-skill-opt-' + record.id, value: record.id, title: record.description }, optionText)
                      }),
                    ),
                    h(
                      'button',
                      {
                        type: 'button',
                        style: addDisabled ? styles.buttonDisabled : styles.miniBtnPrimary,
                        disabled: addDisabled,
                        onClick: handleSkillAdd,
                      },
                      '添加技能',
                    ),
                  ),
                )
              : null,
          )
        }
        var nodeSection = h(
          'div',
          { style: styles.inspectorStack, ref: inspectorRef },
          // T-U14h（对齐 template-ui-prototype.html）：节点属性 | id | type | path | ⤓ 下钻 | spacer | 字段/JSON 分段 | 取消选中。
          h(
            'div',
            {
              style: styles.insHeadProto,
              'data-selected-id': selectedNode === null ? '' : textOf(selectedNode.id),
              'data-selected-path': selectedNode === null ? '' : textOf(typeof selectedNode.path === 'string' && selectedNode.path !== '' ? selectedNode.path : '/'),
            },
            h('span', { style: { fontWeight: '700', fontSize: '12.5px', color: tv(TOKENS.labelPrimary) } }, '节点属性'),
            selectedNode === null ? null : h('span', { style: styles.mono }, textOf(selectedNode.id)),
            selectedNode !== null && nodeInspection !== null
              ? h('span', { style: styles.inspectorChip }, textOf(nodeInspection.type !== '' ? nodeInspection.type : '—'))
              : null,
            selectedNode !== null
              ? h('span', { style: styles.pathChip }, textOf(typeof selectedNode.path === 'string' && selectedNode.path !== '' ? selectedNode.path : '/'))
              : null,
            selectedNode !== null && selectedNodeHasSubplan
              ? h(
                  'button',
                  { type: 'button', style: styles.linkButton, onClick: drillIntoSubplan },
                  '⤓ 下钻子计划',
                )
              : null,
            selectedNode !== null
              ? h(
                  'div',
                  { style: { marginLeft: 'auto', display: 'flex', alignItems: 'center', gap: '8px' } },
                  h(
                    'div',
                    { style: styles.seg },
                    h('button', { type: 'button', style: nodeMode === 'fields' ? styles.segBtnOn : styles.segBtn, onClick: function () { switchNodeMode('fields') } }, '字段'),
                    h('button', { type: 'button', style: nodeMode === 'json' ? styles.segBtnOn : styles.segBtn, onClick: function () { switchNodeMode('json') } }, 'JSON'),
                  ),
                  h(
                    'button',
                    { type: 'button', style: styles.miniBtn, onClick: function () { resetNodeEditor() } },
                    '取消选中',
                  ),
                )
              : null,
          ),
          selectedNode === null
            ? h(
                'div',
                { style: styles.hintLine },
                '点击上方流程图卡片（或下方速选按钮）选中节点，属性将在此分组显示并编辑：',
              )
            : selectedNodeValue === null
              ? h('div', { style: styles.formError }, '该节点已不在当前模板中')
              : h(
                  'div',
                  null,
                  nodeMode === 'fields' ? fieldEditor : jsonEditor,
                  nodeMode === 'fields' && nodeInspection !== null && nodeInspection.type === 'session'
                    ? buildSkillsSection()
                    : null,
                  nodeError !== null ? h('div', { style: styles.formError }, nodeError) : null,
                  h(
                    'div',
                    { style: styles.insFootProto },
                    h(
                      'button',
                      { type: 'button', style: busyOn ? styles.buttonDisabled : styles.miniBtnPrimary, disabled: busyOn, onClick: function () { applyNodeDraft() } },
                      '应用节点修改',
                    ),
                    h(
                      'span',
                      { style: Object.assign({}, styles.dim, { fontSize: '11.5px' }) },
                      nodeMode === 'fields'
                        ? '字段轨：标题行/标量实时并入草稿；带「（JSON）」的行点「应用节点修改」并入（空文本 = 删除该键）。未知键保留在「高级」组。id 只读。'
                        : 'JSON 轨：应用节点修改 → 校验模板 → 保存模板。',
                    ),
                  ),
                ),
          // T-U14h（对齐原型空态）：未选中时显示说明 + 根节点速选胶囊；选中后不再常驻速选行。
          selectedNode === null
            ? h(
                'div',
                { style: Object.assign({}, styles.emptyProto, { paddingTop: '0' }) },
                h('div', { style: styles.dim }, '基础信息 · 提示词与输入 · 模型与执行 · 输出与抽取 · 高级'),
                quickEntries.length > 0
                  ? h(
                      'div',
                      { style: Object.assign({}, styles.quickRow, { marginTop: '8px' }) },
                      quickEntries.map(function (entry, index) {
                        var quickId =
                          entry && entry.node !== null && entry.node !== undefined && entry.node.id !== undefined && entry.node.id !== null
                            ? String(entry.node.id)
                            : ''
                        var quickTitle =
                          entry && entry.node !== null && entry.node !== undefined
                            ? typeof entry.node.label === 'string' && entry.node.label !== ''
                              ? entry.node.label
                              : typeof entry.node.title === 'string' && entry.node.title !== ''
                                ? entry.node.title
                                : typeof entry.node.name === 'string' && entry.node.name !== ''
                                  ? entry.node.name
                                  : ''
                            : ''
                        var quickText =
                          textOf(quickId) +
                          (quickTitle !== '' && quickTitle !== quickId ? ' · ' + quickTitle : '') +
                          (entry && entry.path && entry.path !== '/' ? ' · ' + String(entry.path).slice(1) : '')
                        return h(
                          'button',
                          {
                            type: 'button',
                            key: 'tpl-quick-empty-' + index + '-' + quickId,
                            style: styles.quickPill,
                            onClick: function () {
                              selectNode(quickId, entry && entry.path ? entry.path : '/')
                            },
                          },
                          quickText,
                        )
                      }),
                    )
                  : null,
              )
            : null,
        )
        var edgeMiniRows = edges.map(function (edge, index) {
          var edgeValue = edge !== null && typeof edge === 'object' ? edge : {}
          var edgeWhen =
            edgeValue.when !== undefined ? 'when ' + templateJsonText(edgeValue.when) : textOf(edgeValue.label)
          return h(
            'div',
            { key: 'tpl-edge-mini-' + index, style: styles.edgeMiniRow },
            h('span', { style: styles.mono }, textOf(edgeValue.from)),
            h('span', { style: styles.dim }, '→'),
            h('span', { style: styles.mono }, textOf(edgeValue.to)),
            h('span', { style: styles.dim }, edgeWhen),
          )
        })
        // P2：折叠头副标题数据——variables/limits 键数、条件出边计数（纯派生，无副作用）。
        var varKeyCount = flow.variables !== null && typeof flow.variables === 'object' ? Object.keys(flow.variables).length : 0
        var limitKeyCount = flow.limits !== null && typeof flow.limits === 'object' ? Object.keys(flow.limits).length : 0
        var conditionalEdgeCount = 0
        for (var conditionalIndex = 0; conditionalIndex < edges.length; conditionalIndex += 1) {
          var conditionalEdge = edges[conditionalIndex]
          if (conditionalEdge !== null && typeof conditionalEdge === 'object' && conditionalEdge.when !== undefined) {
            conditionalEdgeCount += 1
          }
        }
        function toggleSection(sectionKey) {
          var next = Object.assign({}, openSections)
          next[sectionKey] = next[sectionKey] !== true
          openSectionsPair[1](next)
        }
        function collapseSection(sectionKey, titleText, subText, bodyNodes) {
          var open = openSections[sectionKey] === true
          return h(
            'div',
            { key: 'tpl-collapse-' + sectionKey, style: styles.collapseCardProto },
            h(
              'button',
              {
                type: 'button',
                style: {
                  display: 'flex', alignItems: 'center', gap: '7px', padding: '8px 12px', cursor: 'pointer',
                  color: tv(TOKENS.labelPrimary), background: 'transparent', border: 'none', font: '600 12px system-ui, -apple-system, "Segoe UI", sans-serif',
                  width: '100%', textAlign: 'left',
                },
                onClick: function () { toggleSection(sectionKey) },
              },
              h('span', { style: { color: tv(TOKENS.labelSecondary), fontSize: '10px', width: '10px', display: 'inline-block' } }, open ? '▾' : '▸'),
              h('span', null, titleText),
              // P2：折叠头副标题（原型口径：标题 + 右置 dim 副标题两段式）。
              typeof subText === 'string' && subText !== '' ? h('span', { style: { marginLeft: 'auto', fontWeight: '400', color: tv(TOKENS.labelSecondary), fontSize: '11px' } }, subText) : null,
            ),
            open ? h('div', { style: styles.collapseCardBodyProto }, bodyNodes) : null,
          )
        }
        return h(
          'div',
          { style: { display: 'flex', flexDirection: 'column', gap: '10px' } },
          // ① 粘性工具栏：模板名输入 + 状态徽标 + 动作条（校验 / 保存 / 两段式删除）。
          h(
            'div',
            { style: Object.assign({}, styles.stickyBar, { flexWrap: 'nowrap', gap: '10px', padding: '10px 14px', position: 'sticky', top: '0', zIndex: 20 }) },
            h('input', {
              style: Object.assign({}, styles.input, styles.stickyName),
              value: nameDraft,
              disabled: busyOn,
              placeholder: '模板名称（重命名后点保存）',
              onChange: function (event) {
                namePair[1](event && event.target ? event.target.value : '')
              },
            }),
            statusBadge,
            h(
              'div',
              { style: Object.assign({}, styles.tabRow, { marginLeft: 'auto', marginBottom: '0', flexWrap: 'nowrap' }) },
              h('button', { type: 'button', style: busyOn ? styles.buttonDisabled : styles.protoBtn, disabled: busyOn, onClick: validateTemplate }, '校验模板'),
              h(
                'button',
                // T-U14g r2（P2b）：dirty 时保存转主动作（品牌实底，视觉引导保存）。
                { type: 'button', style: busyOn ? styles.buttonDisabled : draftDirty ? styles.miniBtnPrimary : styles.protoBtn, disabled: busyOn, onClick: saveTemplate },
                busy === 'saving' ? '保存中…' : '保存模板 / 重命名',
              ),
              deleteConfirm
                ? h(
                    'button',
                    {
                      type: 'button',
                      style: styles.protoBtn,
                      onClick: function () {
                        deleteConfirmPair[1](false)
                        statusPair[1](null)
                      },
                    },
                    '取消删除',
                  )
                : null,
              deleteConfirm
                // T-U14g 视觉复核：工具栏删除走 error 色系（红实/红描边），与列表行两段式口径一致。
                ? h('button', { type: 'button', style: Object.assign({}, styles.miniBtnDanger, { background: tv(TOKENS.error), color: '#0b0c10', fontWeight: '600', height: '24px' }), onClick: deleteTemplate }, '确认删除模板')
                : h(
                    'button',
                    {
                      type: 'button',
                      style: busyOn ? styles.buttonDisabled : styles.miniBtnDanger,
                      disabled: busyOn,
                      onClick: function () {
                        deleteConfirmPair[1](true)
                        statusPair[1]({ kind: 'warn', text: '再次点击「确认删除模板」才会删除该模板' })
                      },
                    },
                    '删除模板',
                  ),
            ),
          ),
          // ② 远端更新撞未保存草稿：不静默清空，显式 banner + 「放弃本地修改并重新加载」。
          staleRemote
            ? h(
                'div',
                { style: styles.banner },
                h('div', { style: styles.warnLine }, '模板已在别处更新（本地有未保存修改，未自动覆盖）。'),
                h(
                  'div',
                  { style: styles.tabRow },
                  h(
                    'button',
                    {
                      type: 'button',
                      style: styles.button,
                      onClick: function () {
                        resetDrafts()
                      },
                    },
                    '放弃本地修改并重新加载',
                  ),
                ),
              )
            : null,
          // ③ 状态行：valid（通过：engineFace/节点数）/ invalid（violations 逐条）/ error / warn。
          status !== null
            ? Array.isArray(status.violations) && status.violations.length > 0
              ? h(
                  'div',
                  { style: styles.violationProto },
                  h('div', { style: styles.violationHead }, textOf(status.text)),
                  status.violations.map(function (violation, violationIndex) {
                    if (violation === null || typeof violation !== 'object') return null
                    var hasNode = violation.nodeId !== null && violation.nodeId !== undefined
                    return h(
                      'div',
                      { key: 'tpl-violation-' + violationIndex, style: styles.violationItem },
                      '· ',
                      hasNode
                        ? h(
                            'button',
                            {
                              type: 'button',
                              key: 'tpl-violation-btn-' + violationIndex,
                              style: styles.violationJump,
                              onClick: function () {
                                selectNode(violation.nodeId, '/')
                                inspectorScrollIntoView(inspectorRef)
                              },
                            },
                            textOf(violation.nodeId),
                          )
                        : null,
                      textOf(violation.message),
                    )
                  }),
                  h('div', { style: Object.assign({}, styles.hintLine, { fontSize: '10.5px', marginTop: '3px' }) }, '点击节点名可在画布与检查器中定位'),
                )
              : h(
                'div',
                {
                  style:
                    status.kind === 'error'
                      ? Object.assign({}, styles.formError, styles.statusLineText)
                      : status.kind === 'ok'
                        ? styles.okline
                        : status.kind === 'warn'
                          ? Object.assign({}, styles.warnLine, styles.statusLineText)
                          : Object.assign({}, styles.dim, styles.statusLineText),
                },
                status.text,
              )
            : null,
          // ④ 画布：选中节点卡片高亮（● 已选中）+ 点卡片选中节点（id+path 双匹配，避免同名双高亮）。
          // T-U14i（B/C/D）：画布/属性区经 canvasDetailRow 排布（上下=现状平铺顺序；左右=左画布右检查器）；
          // 节点拖动写 flowDraft.layout.positions，600ms 防抖自动保存；分隔条改画布高/宽并落 localStorage。
          canvasDetailRow(
            h,
            styles,
            canvasDir,
            canvasSplit,
            h(TemplateGraph, {
              key: 'tpl-graph-' + String(template.id),
              view: templateFlowView(
                Object.assign({}, template, { flow: flow }),
                selectedNode !== null ? selectedNode.id : null,
                selectedNode !== null && typeof selectedNode.path === 'string' ? selectedNode.path : null,
              ),
              onNodeClick: function (nodeId, path) {
                selectNode(nodeId, path)
              },
              // T-U14i（B）：手动位置叠加（flow.layout.positions）+ 拖动回调 + 画布尺寸/工具栏附加节点。
              manualPositions: hasManualPositions ? flow.layout.positions : null,
              onNodeDragMove: function (positionKey, nodePath, x, y) {
                // P0-1（t14i-review2）：控制器出参是裸 nodeId，写入前组合 `path|nodeId` 稳定键
                //（applyManualPositions 读侧只认带层前缀的键——裸键拖动无位移且跨层同名节点互踩）。
                setNodeCanvasPosition(manualPositionKey(nodePath, positionKey), x, y)
              },
              onNodeDragEnd: function (positionKey, nodePath, moved) {
                if (moved) handleTemplateNodeDragEnd()
              },
              viewportStyle:
                canvasDir === 'horizontal'
                  ? { maxHeight: '70vh' }
                  : { maxHeight: String(clampCanvasSplit('vertical', canvasSplit, 0)) + 'px' },
              toolbarExtra: canvasToolbarExtra,
        // P1-2：子计划下钻焦点（检查器「⤓ 下钻子计划」/画布卡片下钻共用）。
        focusPath: subplanFocus,
        onFocus: function (nextPath) {
          // T-U14h：画布下钻卡片 onDrill 交回的是 nodeId（无前导 '/'），而 view.subplans[].path 是 '/<nodeId>'；
    // 统一归一为路径，否则 focusPlanOf 精确匹配落空 → 面包屑变了、画布却仍停在根层（真机点卡片无下钻）。
    var text = typeof nextPath === 'string' ? nextPath : ''
    var normalizedPath = text !== '' && text.charAt(0) !== '/' ? '/' + text : text
    subplanFocusPair[1](normalizedPath)
    // T-U14h P0-07：卡片下钻/面包屑的焦点切换同步选中归属层首节点（检查器不再残留上一层的节点）。
    if (normalizedPath !== '' && normalizedPath !== '/') {
      var focusFirstNodeId = firstTemplateNodeIdAtPath(flow, normalizedPath)
      if (focusFirstNodeId !== '') selectNode(focusFirstNodeId, normalizedPath)
    }
        },
            }),
            // ⑤ 常驻节点属性编辑区（字段 / JSON 双轨 + 节点速选行）。
            nodeSection,
            canvasSplitBarView(h, styles, canvasDir, canvasSplitBarRef.current),
            canvasRowRef,
          ),
          // ⑥ 折叠区（T-U14g）：模板信息（含备注编辑）/ 流程级配置 / 边（紧凑单行）/ 完整模板 JSON 兜底。
          // 常驻平铺（节点配置全量 nodeRows / 边配置全量 edgeRows）已移除——逐节点属性走检查器。
          collapseSection(
            'flow',
            '流程级配置',
            'variables · limits · 8 键',
            [
            h(
              'div',
              { style: styles.protoFgrid },
                h(Field, { label: 'flow.id', value: flow.id, mono: true }),
                h(Field, { label: 'flow.title', value: flow.title !== undefined ? flow.title : flow.name }),
                h(Field, { label: 'flow.version', value: flow.version }),
                h(Field, { label: 'permissions.tier', value: flow.permissions && flow.permissions.tier }),
                h(Field, { label: 'limits.maxNodes', value: flow.limits && flow.limits.maxNodes }),
                h(Field, { label: 'limits.maxConcurrency', value: flow.limits && flow.limits.maxConcurrency }),
                h(Field, { label: 'limits.maxRunMs', value: flow.limits && flow.limits.maxRunMs }),
                h(Field, { label: 'limits.nodeTimeoutMs', value: flow.limits && flow.limits.nodeTimeoutMs }),
                h(Field, { label: 'variables.product', value: flow.variables && flow.variables.product }),
            ),
            ],
          ),
          collapseSection(
            'edges',
            '边（' + edges.length + '）',
            '含条件出边 ' + conditionalEdgeCount,
            [
              edgeMiniRows.length === 0
                ? h('div', { style: styles.dim }, '（无边）')
                : edgeMiniRows,
            ],
          ),
          collapseSection('info', '模板信息', 'meta · 备注', [
              h(
                'div',
                { style: styles.protoFgrid },
                h(Field, { label: 'id', value: template.id, mono: true }),
                h(Field, { label: 'name', value: template.name }),
                h(Field, { label: 'pattern', value: template.pattern }),
                h(Field, { label: 'flowId', value: template.flowId, mono: true }),
                h(Field, { label: 'nodeCount', value: template.nodeCount }),
                h(Field, { label: 'createdAt', value: formatClock(template.createdAt) }),
                h(Field, { label: 'schema', value: template.schema }),
                h(Field, { label: 'kind', value: template.kind }),
                h(Field, { label: 'source.runId', value: source.runId, mono: true }),
                h(Field, { label: 'source.status', value: source.status }),
              ),
              h('div', { style: Object.assign({}, styles.hintLine, { fontSize: '10.5px', marginTop: '8px' }) }, '模板备注（保存时生效）'),
              h('textarea', {
                style: Object.assign({}, styles.textarea, { marginTop: '4px' }),
                value: notesDraft,
                disabled: busyOn,
                placeholder: '模板备注 / 适用场景',
                rows: 2,
                onChange: function (event) {
                  notesPair[1](event && event.target ? event.target.value : '')
                },
              }),
          ]),
          collapseSection('json', '完整模板 JSON', '仅调试 / 复制 · 默认折叠', [
            h('pre', { style: styles.pre }, templateJsonText(template)),
          ]),
        )
      }

      // 只读流程图（M1 增量）：NODE_TYPE_LABELS / NODE_STATUS_LABELS / nodeTypeLabel / nodeStatusLabel /
      // flowLayout / bezierMidpoint 已上移至模块作用域「流程图纯函数」区（URE T-U14b2 原样搬移）。

      /** 只读流程图（卡片式 + 语义缩放 + 交互平移缩放）。URE T-U14b2：只持 React 状态，绘制转调模块作用域 flowGraphView（主/子图共调 graphElements）。URE T-U14c：增焦点 path 状态（下钻 / 面包屑回到该层）。T-U14c P2-①：渲染 / 面包屑 / 下钻三处同用 effectiveFocusOf 求出的有效焦点——焦点计划从数据消失时回落根域，不出现「可点无效」态。 */
      function FlowGraph(props) {
        var zoomState = React.useState(1)
        var zoom = zoomState[0]
        var setZoom = zoomState[1]
        var wrapRef = React.useRef(null)
        var dragRef = React.useRef(null)
        var focusState = React.useState(typeof props.focusPath === 'string' ? props.focusPath : '')
        var focusPath = focusState[0]
        var setFocusPath = focusState[1]
        React.useEffect(
          function () {
            if (typeof props.focusPath === 'string') setFocusPath(props.focusPath)
          },
          [typeof props.focusPath === 'string' ? props.focusPath : ''],
        )
        var effectiveFocus = effectiveFocusOf(props.run, focusPath)
        // T-U14i（B）：节点拖动控制器——bindings 字段每渲染刷新（读取即最新值：缩放/回调取当次渲染闭包）。
        var nodeDragRef = React.useRef(null)
        var nodeDragBindingsRef = React.useRef(null)
        if (nodeDragBindingsRef.current === null) {
          nodeDragBindingsRef.current = {
            getScale: function () { return 1 },
            onMove: function () {},
            onEnd: function () {},
          }
        }
        if (nodeDragRef.current === null) {
          nodeDragRef.current = createNodeDragController(nodeDragBindingsRef.current)
        }
        nodeDragBindingsRef.current.getScale = function () { return zoomState[0] }
        nodeDragBindingsRef.current.onMove = function (positionKey, nodePath, x, y) {
          if (typeof props.onNodeDragMove === 'function') props.onNodeDragMove(positionKey, nodePath, x, y)
        }
        nodeDragBindingsRef.current.onEnd = function (positionKey, nodePath, moved) {
          if (typeof props.onNodeDragEnd === 'function') props.onNodeDragEnd(positionKey, nodePath, moved)
        }
        function applyFocus(nextPath) {
          setFocusPath(nextPath)
          if (typeof props.onFocusPathChange === 'function') props.onFocusPathChange(nextPath)
        }
        function syncRunSelection(nextPath) {
          if (typeof props.onNodeSelect !== 'function') return
          var firstId = firstRunNodeIdAtPath(props.run, nextPath)
          if (firstId !== '') props.onNodeSelect(firstId, nextPath)
        }
        return flowGraphView(props.run, zoom, h, styles, {
          setZoom: setZoom,
          wrapRef: wrapRef,
          dragRef: dragRef,
          focusPath: effectiveFocus,
          onFocus: function (path) {
            var nextPath = path === '/' || path === '' ? '' : path
            applyFocus(nextPath)
            if (nextPath !== '') syncRunSelection(nextPath)
          },
          onDrill: function (nodeId) {
            var target = drillTargetOf(props.run, nodeId, effectiveFocus)
            if (target !== null) {
              applyFocus(target)
              syncRunSelection(target)
            }
          },
          // T-U14g：图上点节点 → Detail 检查器（flowGraphView / subplanCanvasView 均透传，nodePath 由绘制层标注）。
          onNodeClick: typeof props.onNodeSelect === 'function' ? props.onNodeSelect : undefined,
          // T-U14i（B/C/D）：手动位置叠加（localStorage 按 runId 隔离）/ 拖动控制器 / 画布尺寸 / 工具栏附加节点。
          manualPositions:
            props.manualPositions !== null && props.manualPositions !== undefined &&
            typeof props.manualPositions === 'object' && !Array.isArray(props.manualPositions)
              ? props.manualPositions
              : null,
          nodeDrag: nodeDragRef.current,
          viewportStyle:
            props.viewportStyle !== null && props.viewportStyle !== undefined && typeof props.viewportStyle === 'object'
              ? props.viewportStyle
              : null,
          toolbarExtra: props.toolbarExtra !== null && props.toolbarExtra !== undefined ? props.toolbarExtra : null,
        })
      }

      /** T-U14h r2：运行详情只读节点检查器——原型四卡（运行状态 / 诊断 / 会话 / 输出预览通栏）+ 自动选中有值字段。 */
      function RunNodeInspector(props) {
        var node = props.node
        var run = props.run
        if (node === null || node === undefined) {
          return h('div', { style: styles.emptyProto }, '点击上方流程图节点（或下方节点表），在此查看该节点的运行属性。')
        }
        var gates = run !== null && typeof run === 'object' && Array.isArray(run.gates) ? run.gates : []
        var nodeGates = []
        for (var gateIndex = 0; gateIndex < gates.length; gateIndex += 1) {
          var gate = gates[gateIndex]
          if (gate !== null && typeof gate === 'object' && String(gate.nodeId) === String(node.id)) nodeGates.push(gate)
        }
        function note(text) {
          if (typeof props.onNote === 'function') props.onNote(text)
        }
        function copySession() {
          copyText(node.sessionId === null || node.sessionId === undefined ? '' : String(node.sessionId)).then(function (ok) {
            note(ok ? '已复制 sessionId' : '复制失败')
          })
        }
        function kvRow(label, valueNode, mono) {
          return h(
            'div',
            { style: styles.runKvRow },
            h('span', { style: styles.runKvKey }, label),
            h('span', { style: mono === true ? styles.mono : styles.runKvVal }, valueNode),
          )
        }
        var previewText = typeof node.outputPreview === 'string' ? node.outputPreview : ''
        return h(
          'div',
          { style: styles.insGridProto },
          // ① 运行状态（status / attempts / duration / queuedMs / path / note；有值才渲染）
          h(
            'div',
            { style: styles.gcardProto },
            h('div', { style: styles.gcardTitleProto }, h('span', { style: styles.gcardBarProto }), '运行状态'),
            kvRow('status', h(Badge, { status: node.status })),
            typeof node.attempts === 'number' && node.attempts > 0 ? kvRow('attempts', String(node.attempts)) : null,
            typeof node.durationMs === 'number' ? kvRow('duration', formatMs(node.durationMs)) : null,
            typeof node.queuedMs === 'number'
              ? kvRow('queuedMs', formatMs(node.queuedMs))
              : typeof node.queuedAt === 'number' && typeof node.startedAt === 'number'
              ? kvRow('queuedMs', formatMs(Math.max(0, node.startedAt - node.queuedAt)))
              : null,
            kvRow('path', textOf(props.path), true),
            textOf(node.note) !== '' ? kvRow('note', textOf(node.note)) : null,
          ),
          // ② 诊断（errorCode / 红边多行 pre errorMessage / 关联 gate；空态）
          h(
            'div',
            { style: styles.gcardProto },
            h('div', { style: styles.gcardTitleProto }, h('span', { style: styles.gcardBarProto }), '诊断'),
            textOf(node.errorCode) !== '' ? kvRow('errorCode', textOf(node.errorCode), true) : null,
            textOf(node.errorMessage) !== ''
              ? h('pre', { style: styles.runPreErr }, textOf(node.errorMessage))
              : null,
            nodeGates.length === 0
              ? null
              : nodeGates.map(function (gate, index) {
                  return h(
                    'div',
                    { key: 'run-insp-gate-' + index, style: styles.runKvRow },
                    h('span', { style: styles.runKvKey }, index === 0 ? 'gate' : ''),
                    h(
                      'span',
                      { style: styles.runKvVal },
                      textOf(gate.gateId) +
                        ' · decision=' +
                        textOf(gate.decision) +
                        ' · source=' +
                        textOf(gate.decisionSource) +
                        (gate.expired ? ' · expired' : ''),
                    ),
                  )
                }),
            nodeGates.length === 0 && textOf(node.errorCode) === '' && textOf(node.errorMessage) === ''
              ? h('div', { style: styles.dim }, '（无诊断信息）')
              : null,
          ),
          // ③ 会话（sessionId + 复制；宿主无打开会话接口 → 明确禁用态，不用品牌色伪链接）
          h(
            'div',
            { style: styles.gcardProto },
            h('div', { style: styles.gcardTitleProto }, h('span', { style: styles.gcardBarProto }), '会话'),
            node.sessionId === null || node.sessionId === undefined || node.sessionId === ''
              ? h('div', { style: styles.dim }, '（该节点未派发会话）')
              : h(
                  'div',
                  null,
              kvRow('sessionId', h('code', { style: styles.codeText }, textOf(node.sessionId))),
                  h(
                    'div',
                    { style: styles.tabRow },
                    h(
                      'button',
                      {
                        type: 'button',
                        style: styles.runSessionDisabled,
                        disabled: true,
                        title: '宿主未向插件开放按 sessionId 打开会话的接口（请在宿主会话树中打开）',
                      },
                      '打开会话 ↗（宿主未开放接口）',
                    ),
                    h(
                      'button',
                      { type: 'button', style: styles.quickBtn, onClick: copySession },
                      '复制 sessionId',
                    ),
                  ),
                ),
          ),
          // ④ 输出预览（原型通栏；不挤成同宽小卡）
          h(
            'div',
            { style: Object.assign({}, styles.gcardProto, { gridColumn: '1 / -1' }) },
            h('div', { style: styles.gcardTitleProto }, h('span', { style: styles.gcardBarProto }), '输出预览'),
            previewText !== ''
              ? h('pre', { style: styles.runPre }, previewText)
              : h('div', { style: styles.dim }, '无输出预览（未完成或完整性未通过时不渲染输出）。'),
            previewText !== ''
              ? h('div', { style: styles.runHint }, previewText.length + ' 字符 · 预览上限 2 KiB')
              : null,
          ),
        )
      }

      function Detail(props) {
        var state = props.state
        var run = state.detail
        // T-U14g：选中节点（图 / 节点表行联动）+ 检查器定位 + 折叠区状态。hooks 先于早退分支。
        var selectionPair = React.useState(null)
        var selectedRunNode = selectionPair[0]
        var runFocusPair = React.useState('')
        var runFocusPath = runFocusPair[0]
        var inspectorRef = React.useRef(null)
        // T-U14h r2：原型默认展开节点表与门禁表；run / outputs / events 仍默认收起。
        var openSectionsPair = React.useState({ nodes: true, gates: true })
        var openSections = openSectionsPair[0]
        var copyNotePair = React.useState('')
        var copyNote = copyNotePair[0]
        // T-U14i（B）：运行画布手动位置——journal 只读，位置叠加在客户端 localStorage（按 runId 隔离；
        // storage 不可用时 read 得 null、write 得 false，React state 即内存态，静默降级不抛错）。
        var runIdText = run === null ? '' : String(run.runId)
        var runLayoutStore = createRunLayoutStore(runIdText, safePanelStorage())
        var runPositionsPair = React.useState(null)
        var runPositions = runPositionsPair[0]
        // T-U14j（A）：运行态手动位置的 ref 镜像——onNodeDragEnd 写 localStorage 时读最新值，
        // 不吃渲染闭包里的旧 state（同一次事件里 setState 未 flush 的场景下旧代码会丢最后一次位移）。
        var runPositionsRef = React.useRef(null)
        React.useEffect(
          function () {
            // T-U14i（B）：切换 run 重读该 run 的手动位置（runId 隔离；不写 journal、不新增请求）。
            var restored = createRunLayoutStore(run === null ? '' : String(run.runId), safePanelStorage()).read()
            runPositionsRef.current = restored
            runPositionsPair[1](restored)
          },
          [runIdText],
        )
        // T-U14i（C/D）：画布 ↔ 检查器布局方向与分隔尺寸（与模板详情共享 localStorage 全局偏好键）。
        var canvasDirPair = React.useState(readCanvasLayoutPref(safePanelStorage()))
        var canvasDir = canvasDirPair[0] === 'horizontal' ? 'horizontal' : 'vertical'
        var canvasSplitInit = readCanvasSplitPref(safePanelStorage(), canvasDir)
        var canvasSplitPair = React.useState(typeof canvasSplitInit === 'number' ? canvasSplitInit : 520)
        var canvasSplit = canvasSplitPair[0]
        var canvasRowRef = React.useRef(null)
        var canvasSplitBarRef = React.useRef(null)
        var canvasSplitBindingsRef = React.useRef(null)
        if (canvasSplitBindingsRef.current === null) {
          canvasSplitBindingsRef.current = {
            direction: function () { return 'vertical' },
            getSize: function () { return 520 },
            setSize: function () {},
            containerWidth: function () { return 0 },
          }
        }
        if (canvasSplitBarRef.current === null) {
          canvasSplitBarRef.current = createSplitResizer(canvasSplitBindingsRef.current)
        }
        canvasSplitBindingsRef.current.direction = function () { return canvasDir }
        canvasSplitBindingsRef.current.getSize = function () { return canvasSplit }
        canvasSplitBindingsRef.current.containerWidth = function () {
          try {
            if (canvasRowRef.current !== null && typeof canvasRowRef.current.clientWidth === 'number') {
              return canvasRowRef.current.clientWidth
            }
          } catch (error) {
            /* row detached: fall back to unconstrained clamp */
          }
          return 0
        }
        canvasSplitBindingsRef.current.setSize = function (px, phase) {
          var clamped = clampCanvasSplit(canvasDir, px, canvasSplitBindingsRef.current.containerWidth())
          canvasSplitPair[1](clamped)
          if (phase === 'commit') writeCanvasSplitPref(safePanelStorage(), canvasDir, clamped)
        }
        React.useEffect(
          function () {
            // 切换 run 复位选中节点 / 画布钻取焦点（避免残留到另一 run）。
            selectionPair[1](null)
            runFocusPair[1]('')
            copyNotePair[1]('')
          },
          [run === null ? '' : String(run.runId)],
        )
        if (!state.selectedRunId) return h('div', { style: styles.empty }, '选择左侧 run 查看只读详情（节点状态 / 错误码 / 事件 / 会话入口）。')
        if (state.detailLoading && run === null) return h('div', { style: styles.empty }, '加载 run 详情…')
        if (state.detailError !== null && run === null) return h('div', { style: styles.empty }, '详情不可用：' + state.detailError)
        if (run === null) return h('div', { style: styles.empty }, '详情不可用。')
        var integrity = run.integrity || { state: 'unknown', reasons: [] }
        var reasons = Array.isArray(integrity.reasons) ? integrity.reasons : []
        var nodes = Array.isArray(run.nodes) ? run.nodes : []
        var gates = Array.isArray(run.gates) ? run.gates : []
        var subplans = Array.isArray(run.subplans) ? run.subplans : []
        var stats = run.stats || null
        var nodeInspectionSource =
          selectedRunNode === null ? null : runNodeAt(run, selectedRunNode.id, selectedRunNode.path)

        function pathNorm(raw) {
          var text = pathTextOf(raw)
          return text === '' ? '/' : text
        }

        function selectRunNode(nodeId, path) {
          selectionPair[1]({ id: String(nodeId), path: typeof path === 'string' && path !== '' ? path : '/' })
          inspectorScrollIntoView(inspectorRef)
        }

        function toggleSection(sectionKey) {
          var next = Object.assign({}, openSections)
          next[sectionKey] = next[sectionKey] !== true
          openSectionsPair[1](next)
        }

        function collapseSection(sectionKey, titleText, bodyNodes) {
          var open = openSections[sectionKey] === true
          return h(
            'div',
            { key: 'run-collapse-' + sectionKey, style: styles.section },
            h(
              'button',
              { type: 'button', style: styles.collapseHead, onClick: function () { toggleSection(sectionKey) } },
              h('span', { style: styles.mono }, open ? '▾' : '▸'),
              h('span', null, titleText),
            ),
            open ? bodyNodes : null,
          )
        }

        // T-U14h r2（P0-05）：flow / dag 共用的六槽紧凑节点表（根计划分组 + 子计划最新 attempt 分组 + 缩进子行）。
        var latestPlanByParent = {}
        var latestPlans = []
        for (var spIndex = 0; spIndex < subplans.length; spIndex += 1) {
          var sp = subplans[spIndex]
          if (sp === null || typeof sp !== 'object') continue
          var spKey = pathNorm(sp.parentPath) + '|' + textOf(sp.parentNodeId)
          var spAttempt = typeof sp.attempt === 'number' ? sp.attempt : 0
          if (latestPlanByParent[spKey] === undefined || spAttempt >= (typeof latestPlanByParent[spKey].attempt === 'number' ? latestPlanByParent[spKey].attempt : 0)) {
            latestPlanByParent[spKey] = sp
          }
        }
        for (var spIndex2 = 0; spIndex2 < subplans.length; spIndex2 += 1) {
          var sp2 = subplans[spIndex2]
          if (sp2 === null || typeof sp2 !== 'object') continue
          var spKey2 = pathNorm(sp2.parentPath) + '|' + textOf(sp2.parentNodeId)
          if (latestPlanByParent[spKey2] === sp2) latestPlans.push(sp2)
        }
        function childPlansAt(parentPath, parentNodeId) {
          var out = []
          for (var i = 0; i < latestPlans.length; i += 1) {
            var plan = latestPlans[i]
            if (pathNorm(plan.parentPath) !== parentPath) continue
            if (parentNodeId === null || textOf(plan.parentNodeId) === parentNodeId) out.push(plan)
          }
          return out
        }
        function hasChildPlan(nodeId, parentPath) {
          return childPlansAt(pathNorm(parentPath), String(nodeId)).length > 0
        }
        function statusWord(status) {
          var s = textOf(status)
          if (s === 'succeeded') return '成功'
          if (s === 'failed') return '失败'
          if (s === 'running') return '运行中'
          if (s === 'pending' || s === 'queued') return '待执行'
          if (s === 'skipped') return '跳过'
          if (s === 'cancelled') return '已取消'
          if (s === 'suspended') return '挂起'
          return s === '' ? '未知' : s
        }
        var nodeTableRows = []
        var visitedPlans = {}
        function emitPlanRows(planNodes, planPath, depth, parentPlanKey) {
          if (depth > 3) return
          for (var i = 0; i < planNodes.length; i += 1) {
            var node = planNodes[i]
            if (node === null || typeof node !== 'object') continue
            var nodeId = textOf(node.id)
            var active =
              selectedRunNode !== null &&
              String(selectedRunNode.id) === nodeId &&
              pathNorm(selectedRunNode.path) === pathNorm(planPath)
            var tone = statusTone(node.status)
            var errCode = textOf(node.errorCode)
            var nodeTitle =
              typeof node.title === 'string' && node.title !== ''
                ? node.title
                : typeof node.label === 'string' && node.label !== ''
                  ? node.label
                  : ''
            var noteText = textOf(node.note) !== '' ? textOf(node.note) : ''
            var subDecor = hasChildPlan(nodeId, planPath)
            var rowChildren = [
              h(
                'span',
                { key: 'st', style: styles.nodeStatusCell },
                h('span', { style: { display: 'inline-block', width: '7px', height: '7px', borderRadius: '50%', background: tone, flex: 'none' } }),
                h('span', { style: { color: tone, fontWeight: '600' } }, statusWord(node.status)),
              ),
              h(
                'span',
                { key: 'id', style: Object.assign({}, styles.mono, { wordBreak: 'break-all' }) },
                nodeId + (subDecor ? ' ⤳' : '') + (nodeTitle !== '' && nodeTitle !== nodeId ? ' · ' + nodeTitle : ''),
              ),
              h('span', { key: 'type', style: styles.dim }, textOf(node.type)),
              h('span', { key: 'att', style: styles.dim }, typeof node.attempts === 'number' ? '×' + node.attempts : '—'),
              h('span', { key: 'dur', style: styles.dim }, typeof node.durationMs === 'number' ? formatMs(node.durationMs) : '—'),
              errCode !== ''
                ? h('span', { key: 'err', style: Object.assign({}, styles.nodeTableCell, { color: tv(TOKENS.error), fontWeight: '600' }), title: textOf(node.errorMessage) }, errCode)
                : h('span', { key: 'note', style: styles.dim, title: noteText }, noteText === '' ? '—' : noteText),
            ]
            nodeTableRows.push(
              h(
                'button',
                {
                  type: 'button',
                  key: 'run-node-row-' + planPath + '|' + nodeId,
                  role: 'button',
                  style: active ? styles.nodeTableRowActive : styles.nodeTableRow,
                  title:
                    errCode !== ''
                      ? errCode + (textOf(node.errorMessage) !== '' ? ' · ' + textOf(node.errorMessage) : '')
                      : nodeId + (nodeTitle !== '' && nodeTitle !== nodeId ? ' · ' + nodeTitle : ''),
                  onClick: (function (id, path) {
                    return function () { selectRunNode(id, path) }
                  })(nodeId, planPath),
                },
                rowChildren,
              ),
            )
          }
        }
        nodeTableRows.push(
          h(
            'div',
            { key: 'run-node-group-root', style: styles.nodeTablePlan },
            h('span', null, '▾'),
            h('span', { style: { gridColumn: '2 / -1' } }, '根计划 /'),
          ),
        )
        emitPlanRows(nodes, '/', 0, '')
        function emitSubplanGroups(parentPath, depth) {
          if (depth > 3) return
          var plansHere = childPlansAt(parentPath, null)
          for (var i = 0; i < plansHere.length; i += 1) {
            var plan = plansHere[i]
            var planPath = pathNorm(plan.path)
            if (visitedPlans[planPath + '|' + textOf(plan.planId)] === true) continue
            visitedPlans[planPath + '|' + textOf(plan.planId)] = true
            var attemptNo = typeof plan.attempt === 'number' ? plan.attempt : 0
            nodeTableRows.push(
              h(
                'div',
                {
                  key: 'run-node-group-' + planPath + '|' + textOf(plan.planId),
                  style: Object.assign({}, styles.nodeTablePlan, { paddingLeft: 6 + depth * 14 + 'px' }),
                },
                h('span', null, '▾'),
                h(
                  'span',
                  { style: { gridColumn: '2 / -1' } },
                  '子计划 ' + planPath + '（最新 attempt' + (attemptNo > 1 ? ' #' + attemptNo : '') + '）',
                ),
              ),
            )
            emitPlanRows(Array.isArray(plan.nodes) ? plan.nodes : [], planPath, depth + 1, plan.planId)
            emitSubplanGroups(planPath, depth + 1)
          }
        }
        emitSubplanGroups('/', 0)

        var selPathNorm = selectedRunNode === null ? '/' : pathNorm(selectedRunNode.path)
        var selCanDrill = selectedRunNode !== null && nodeInspectionSource !== null && hasChildPlan(selectedRunNode.id, selPathNorm)
        function drillFromHeader() {
          if (!selCanDrill || selectedRunNode === null) return
          var base = selPathNorm === '/' ? '' : selPathNorm
          var nextPath = base + '/' + String(selectedRunNode.id)
          runFocusPair[1](nextPath)
          var firstId = firstRunNodeIdAtPath(run, nextPath)
          if (firstId !== '') selectRunNode(firstId, nextPath)
        }
        function copySelectedNodeJson() {
          if (nodeInspectionSource === null) return
          copyText(templateJsonText(nodeInspectionSource)).then(function (ok) {
            copyNotePair[1](ok ? '已复制节点 JSON' : '复制失败')
          })
        }
        var statParts = []
        if (stats !== null && typeof stats === 'object') {
          if (typeof stats.nodeExecutions === 'number') statParts.push('执行 ' + stats.nodeExecutions)
          if (typeof stats.retries === 'number') statParts.push('重试 ' + stats.retries)
          if (typeof stats.maxObservedConcurrency === 'number') statParts.push('并发峰值 ' + stats.maxObservedConcurrency)
        }
        // PR-04b（T-C5）：回环事实派生（事件尾 → 回边 traversals / 域 active|exited 状态）
        // + run 视图富化（浅拷贝叠加 back 标志与 cycles 摘要；state.detail 本体不被改动，
        // 无回环事件时富化输出与旧 run 视图逐字节一致）。
        var cycleFacts = deriveCycleFacts(state.events)
        // 富化视图回填局部 run（attachBackEdgeFacts 返回浅拷贝超集，state.detail 本体不被改动；
        // 无回环时 edges/subplans 原引用、无 cycles 键 → 与旧 run 视图逐字节等价）
        run = attachBackEdgeFacts(run, cycleFacts)
        var cycleRows =
          Array.isArray(run.cycles) && run.cycles.length > 0
            ? run.cycles.map(function (region, regionIndex) {
                return h(
                  'div',
                  {
                    key: 'run-cycle-' + regionIndex,
                    style: {
                      display: 'flex', alignItems: 'center', gap: '6px', flexWrap: 'wrap',
                      fontSize: '11px', color: tv(TOKENS.labelPrimary),
                    },
                  },
                  h(
                    'span',
                    {
                      style: {
                        color: region.status === 'exited' ? tv(TOKENS.success) : tv(TOKENS.warn),
                        borderColor: region.status === 'exited' ? tv(TOKENS.success) : tv(TOKENS.warn),
                        border: '1px solid', borderRadius: '4px', padding: '1px 5px', fontSize: '10px',
                      },
                    },
                    region.status === 'exited' ? '已出口' : '回环中',
                  ),
                  h('span', { style: styles.mono }, textOf(region.regionId)),
                  h('span', { style: { color: tv(TOKENS.labelSecondary) } }, cycleRegionLine(region).split(' · ').slice(2).join(' · ')),
                )
              })
            : []
        var gateCards = gates.map(function (gate, gateIndex) {
          if (gate === null || typeof gate !== 'object') return null
          return h(
            'div',
            { key: 'run-gate-card-' + gateIndex, style: styles.gateCardProto },
            h(
              'div',
              { style: { display: 'flex', alignItems: 'center', gap: '6px', flexWrap: 'wrap' } },
              h('span', { style: styles.mono }, textOf(gate.gateId)),
              h('span', { style: Object.assign({}, styles.gateBadgeProto, { color: tv(TOKENS.labelPrimary), fontWeight: '600' }) }, 'decision ' + textOf(gate.decision)),
              h('span', { style: styles.gateBadgeProto }, 'source ' + textOf(gate.decisionSource)),
              gate.expired === true ? h('span', { style: Object.assign({}, styles.gateBadgeProto, { color: tv(TOKENS.warn), borderColor: tv(TOKENS.warn) }) }, 'expired') : null,
            ),
            h(
              'div',
              { style: { marginTop: '4px', fontSize: '11px', color: tv(TOKENS.labelSecondary) } },
              'node=' + textOf(gate.nodeId) + ' · gateId=' + textOf(gate.gateId),
            ),
          )
        })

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
          // ① 概要条（原型主区第一块）：runId / 状态 / flow / 面 / integrity / 执行·重试·并发峰值 / 刷新 / 复制 journal 路径。
          // T-U14h r2：宿主无面板级恢复接口 → 不渲染伪恢复按钮，也不渲染恒显 host_tool 假操作标签。
          h(
            'div',
            {
              style: {
                display: 'flex', alignItems: 'center', gap: '8px', flexWrap: 'wrap', padding: '8px 10px',
                border: '1px solid ' + tv(TOKENS.borderL1), borderRadius: '10px', background: tv(TOKENS.bgLayer1),
              },
            },
            h('span', { style: { fontWeight: '700', fontSize: '12.5px' } }, textOf(run.runId)),
            h('span', { style: badgeStyle(run.status) }, textOf(run.status)),
            h('span', { style: styles.inspectorChip }, 'flow ' + textOf(run.flowName || run.flowId)),
            h('span', { style: styles.inspectorChip }, run.engineFace === 'dag' ? 'dag 面' : 'flow 面'),
            h(
              'span',
              {
                style: Object.assign({}, styles.inspectorChip, {
                  color: integrity.state === 'verified' ? tv(TOKENS.success) : tv(TOKENS.warn),
                  borderColor: integrity.state === 'verified' ? tv(TOKENS.success) : tv(TOKENS.warn),
                }),
              },
              'integrity ' + textOf(integrity.state),
            ),
            statParts.length > 0
              ? h('span', { style: { color: tv(TOKENS.labelSecondary), fontSize: '11px' } }, statParts.join(' · '))
              : null,
            copyNote !== '' ? h('span', { style: { color: tv(TOKENS.labelSecondary), fontSize: '11px' } }, copyNote) : null,
            h(
              'span',
              { style: { marginLeft: 'auto', display: 'inline-flex', alignItems: 'center', gap: '6px', flexWrap: 'wrap' } },
              h(
                'button',
                {
                  type: 'button', style: styles.miniBtn, title: '刷新 run 列表与详情',
                  onClick: function () { controller.refreshAll(true) },
                },
                '刷新',
              ),
              h(
                'button',
                {
                  type: 'button', style: styles.miniBtn, title: '复制 journal 路径',
                  onClick: function () {
                    copyText(run.journalPath || '').then(function (ok) {
                      copyNotePair[1](ok ? '已复制 journal 路径' : '复制失败')
                    })
                  },
                },
                '复制 journal 路径',
              ),
            ),
          ),
          props.pending === undefined || props.pending === null ? null : props.pending,
          // PR-04b（T-C5）：回环摘要（仅事件派生出 cycle 域时出现；无 cycles 的旧 run 零变化）。
          cycleRows.length > 0
            ? h(
                'div',
                { key: 'run-cycles', style: styles.section },
                h('div', { style: styles.sectionTitle }, '回环（' + cycleRows.length + '）'),
                cycleRows,
                h('div', { style: styles.runHint }, '回边按次数上限（maxTraversals）约束重入；上限值在退出「达到次数上限」时可从事件推知。'),
              )
            : null,
          // ② 运行流程图（只读；点节点选中联动 / 下钻同步选中子层）。
          // T-U14i（B/C/D）：canvasDetailRow 排布（上下=现状顺序；左右=左画布右检查器）；
          // 节点拖动叠加 localStorage 手动位置（journal 只读）；分隔条 + 方向切换（全局偏好）。
          canvasDetailRow(
            h,
            styles,
            canvasDir,
            canvasSplit,
            h(FlowGraph, {
              key: run.runId,
              run: runFlowSelectionView(run, selectedRunNode !== null ? selectedRunNode.id : null, selectedRunNode !== null ? selectedRunNode.path : null),
              focusPath: runFocusPath,
              onFocusPathChange: function (nextPath) { runFocusPair[1](typeof nextPath === 'string' ? nextPath : '') },
              onNodeSelect: function (nodeId, path) {
                selectRunNode(nodeId, path)
              },
              // T-U14i（B）：手动位置叠加 + 拖动回调（拖动结束写 runId 隔离的 localStorage）+ 画布尺寸/工具栏。
              manualPositions: runPositions,
              onNodeDragMove: function (positionKey, nodePath, x, y) {
                var next = Object.assign({}, runPositions !== null && typeof runPositions === 'object' ? runPositions : {})
                // P0-1（t14i-review2）：运行态写侧同样组合 `path|nodeId` 稳定键，与 applyManualPositions 读侧对称。
                next[manualPositionKey(nodePath, positionKey)] = { x: Math.round(x), y: Math.round(y) }
                runPositionsRef.current = next
                runPositionsPair[1](next)
              },
              onNodeDragEnd: function (positionKey, nodePath, moved) {
                if (moved) runLayoutStore.write(runPositionsRef.current)
              },
              viewportStyle:
                canvasDir === 'horizontal'
                  ? { maxHeight: '70vh' }
                  : { maxHeight: String(clampCanvasSplit('vertical', canvasSplit, 0)) + 'px' },
              toolbarExtra: [
                canvasLayoutToggleNodes(h, styles, canvasDir, function (nextDir) {
                  canvasDirPair[1](nextDir)
                  writeCanvasLayoutPref(safePanelStorage(), nextDir)
                }),
                canvasRevChipNodes(h, styles),
              ],
            }),
          // ③ 只读节点检查器：头行（id / type / 状态 / path / 下钻 / 复制 JSON / 取消选中）+ 原型四卡。
          h(
            'div',
            {
              style: {
                border: '1px solid ' + tv(TOKENS.borderL1), borderRadius: '10px', background: tv(TOKENS.bgLayer1),
                overflow: 'hidden',
              },
              ref: inspectorRef,
            },
            h(
              'div',
              {
                style: styles.insHeadProto,
                'data-run-selected-id': selectedRunNode === null ? '' : textOf(selectedRunNode.id),
                'data-run-selected-path': selectedRunNode === null ? '' : selPathNorm,
              },
              h('span', { style: { fontWeight: '700', fontSize: '12.5px' } }, '节点详情（只读）'),
              selectedRunNode !== null
                ? h('span', { style: styles.mono }, textOf(selectedRunNode.id))
                : h('span', { style: { color: tv(TOKENS.labelSecondary), fontSize: '11px' } }, '未选中节点'),
              selectedRunNode !== null && nodeInspectionSource !== null
                ? h('span', { style: styles.inspectorChip }, textOf(nodeInspectionSource.type))
                : null,
              selectedRunNode !== null && nodeInspectionSource !== null
                ? h('span', { style: badgeStyle(nodeInspectionSource.status) }, textOf(nodeInspectionSource.status))
                : null,
              selectedRunNode !== null ? h('span', { style: styles.inspectorChip }, textOf(selPathNorm)) : null,
              selectedRunNode !== null
                ? h(
                    'span',
                    { style: { marginLeft: 'auto', display: 'inline-flex', alignItems: 'center', gap: '6px', flexWrap: 'wrap' } },
                    selCanDrill
                      ? h('button', { type: 'button', style: styles.quickBtn, onClick: drillFromHeader }, '⤓ 下钻子计划')
                      : null,
                    h('button', { type: 'button', style: styles.quickBtn, onClick: copySelectedNodeJson }, '复制节点 JSON'),
                    h('button', { type: 'button', style: styles.quickBtn, onClick: function () { selectionPair[1](null) } }, '取消选中'),
                  )
                : null,
            ),
            h(RunNodeInspector, {
              node: nodeInspectionSource,
              run: run,
              path: selectedRunNode !== null ? selPathNorm : '/',
              onNote: function (text) { copyNotePair[1](text) },
            }),
            ),
            canvasSplitBarView(h, styles, canvasDir, canvasSplitBarRef.current),
            canvasRowRef,
          ),
          // ④ 节点表（flow/dag 共用；默认展开；六槽紧凑行 + 根计划/子计划分组）。
          collapseSection('nodes', '节点（' + nodes.length + '）' + (latestPlans.length > 0 ? ' · 含子计划 ' + latestPlans.length + ' 组' : ''), [
            nodes.length === 0
              ? h('div', { style: { padding: '10px 12px', color: tv(TOKENS.labelSecondary), fontSize: '11px' } }, '无节点（完整性失败时不渲染节点）')
              : h(
                  'div',
                  { style: Object.assign({}, styles.collapseBody, { gap: '2px' }) },
                  nodeTableRows,
                ),
          ]),
          // ⑤ 门禁（默认展开；卡片化：gateId + decision/source/expired 徽章 + node）。
          gates.length > 0
            ? collapseSection('gates', '门禁（' + gates.length + '）', [
                h(
                  'div',
                  { style: Object.assign({}, styles.collapseBody, { gap: '6px' }) },
                  gateCards,
                ),
              ])
            : null,
          // ⑥ 事件（尾部只读）。
          collapseSection('events', '事件（尾部，' + state.events.length + (state.eventsRedacted ? ' · 已隐藏' : '') + '）', [
            h(
              'div',
              { style: styles.collapseBody },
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
                      h('div', { style: styles.runHint }, '仅显示账本尾部 ' + state.events.length + ' 条；客户端无更早事件游标接口，不提供「加载更早事件」。'),
                    ),
            ),
          ]),
          typeof run.outputsPreview === 'string'
            ? collapseSection('outputs', 'outputs 摘要（2 KiB 上限）', [
                h('div', { style: styles.collapseBody }, h('pre', { style: styles.pre }, run.outputsPreview)),
              ])
            : null,
          // ⑦ Run 元信息（默认折叠，置于最后）。
          collapseSection('run', 'Run 元信息', [
            h(
              'div',
              { style: styles.collapseBody },
              h(
                'div',
                { style: styles.fieldGrid },
                h(Field, { label: 'runId', value: run.runId, mono: true }),
                h(Field, { label: 'status', value: run.status }),
                h(Field, { label: 'flow', value: run.flowName || run.flowId }),
                h(Field, { label: 'engine', value: run.engine }),
                h(Field, { label: '面', value: run.engineFace === 'dag' ? 'dag' : 'flow' }),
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
          ]),
        )
      }

      function Panel() {
        var state = useStore()
        var templates = useTemplatePanelState()
        var panelTabPair = React.useState('runs')
        var panelTab = panelTabPair[0]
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
            h('div', { style: styles.headerTitle }, 'Flow Runs · 运行 + 模板面板'),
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
                    // 复核 P1-C：模板页刷新 = 列表 + 选中详情一并重取（详情更新走
                    // templateDraftConflict：dirty →「已在别处更新」banner；非 dirty → 良性 resync）。
                    if (panelTab === 'templates') {
                      templates.refreshTemplates()
                      templates.reloadSelectedTemplate()
                    }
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
            h(
              'div',
              { style: { display: 'flex', flexDirection: 'column', gap: '8px', flex: '1', minHeight: '0' } },
              h(
                'div',
                { style: styles.tabRow },
                h(
                  'button',
                  {
                    type: 'button',
                    style: panelTab === 'runs' ? styles.quickBtnActive : styles.quickBtn,
                    onClick: function () {
                      panelTabPair[1]('runs')
                    },
                  },
                  '运行记录',
                ),
                h(
                  'button',
                  {
                    type: 'button',
                    style: panelTab === 'templates' ? styles.quickBtnActive : styles.quickBtn,
                    onClick: function () {
                      panelTabPair[1]('templates')
                    },
                  },
                  '模板',
                ),
              ),
              panelTab === 'runs'
                ? h(
                    'div',
                    { style: styles.pageBody },
                    h('div', { style: styles.listPane }, h(RunList, { state: state })),
                    h('div', { style: styles.detailPane }, h(Detail, { state: state })),
                  )
                : h(
                    'div',
                    { style: styles.pageBody },
                    h(
                      'div',
                      { style: styles.listPane },
                      h(TemplateList, {
                        data: templates.templateList,
                        selectedId: templates.selectedTemplateId,
                        onSelect: templates.selectTemplate,
                        onCreate: templates.createTemplate,
                        onRename: templates.renameTemplate,
                        onValidate: templates.validateTemplate,
                        onDuplicate: templates.duplicateTemplate,
                        onDelete: templates.deleteTemplate,
                      }),
                    ),
                    h(
                      'div',
                      { style: styles.detailPane },
                      h(TemplateDetail, {
                        template: templates.templateDetail,
                        selectedId: templates.selectedTemplateId,
                        loading: templates.templateDetailLoading,
                        error: templates.templateDetailError,
                        onChanged: templates.templateChanged,
                        onDeleted: templates.templateDeleted,
                        renameEcho: templates.renameEcho,
                      }),
                    ),
                  ),
            ),
          ),
          h(
            'div',
            { style: styles.footer },
            '运行记录只读（M1）：数据来自 Host 只读路由 ' +
              ROUTE_BASE +
              '/*（经 hash 链 + 外部锚点校验后投影）；不提供运行/编辑/取消操作。模板页可新建/编辑/校验/保存/删除模板（PUT/DELETE 走 Host 模板路由）。',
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
        var tabPair = React.useState('runs')
        var panelTab = tabPair[0]
        var templates = useTemplatePanelState()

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
        // T-U14h：通知改页签按需加载（首屏不请求、不报红；失败只在通知页签内显示 + 重试）。
        React.useEffect(
          function () {
            if (panelTab === 'notices') controller.refreshNotices(false)
          },
          [panelTab],
        )
        var onBrand = '#0b0c10'
        var tabActiveStyle = {
          padding: '0 12px', height: '26px', borderRadius: '999px', border: '1px solid ' + tv(TOKENS.brand),
          background: tv(TOKENS.brand), color: onBrand, fontWeight: '600', fontSize: '12px', cursor: 'pointer',
          fontFamily: 'system-ui, -apple-system, "Segoe UI", sans-serif',
        }
        var tabIdleStyle = {
          padding: '0 12px', height: '26px', borderRadius: '999px', border: '1px solid ' + tv(TOKENS.borderL1),
          background: tv(TOKENS.bgLayer1), color: tv(TOKENS.labelPrimary), fontWeight: '600', fontSize: '12px', cursor: 'pointer',
          fontFamily: 'system-ui, -apple-system, "Segoe UI", sans-serif',
        }
        var shellTabs = [['runs', '运行记录'], ['templates', '模板'], ['notices', '通知']]
        return h(
          'div',
          {
            style: {
              display: 'flex', flexDirection: 'column', height: '100%', width: '100%', minHeight: 0,
              background: tv(TOKENS.bgBase), color: tv(TOKENS.labelPrimary), fontSize: '12px', lineHeight: '1.5',
              fontFamily: 'system-ui, -apple-system, "Segoe UI", sans-serif',
            },
          },
          // T-U14h：插件 pane 内自绘等价顶栏（宿主外层 Flow Runs × 标签由 DSH 壳保留不动）。
          h(
            'div',
            {
              style: {
                display: 'flex', alignItems: 'center', gap: '12px', height: '42px', flex: 'none', padding: '0 14px',
                background: tv(TOKENS.bgLayer1), borderBottom: '1px solid ' + tv(TOKENS.borderL1),
              },
            },
            h('span', {
              style: { width: '8px', height: '8px', borderRadius: '999px', background: tv(TOKENS.brand), display: 'inline-block', flex: 'none' },
            }),
            h('span', { style: { fontWeight: '700', fontSize: '13px', whiteSpace: 'nowrap' } }, 'Flow Engine'),
            h(
              'div',
              { style: { display: 'flex', alignItems: 'center', gap: '6px', marginLeft: '8px' } },
              shellTabs.map(function (entry) {
                return h(
                  'button',
                  {
                    key: 'shell-tab-' + entry[0],
                    type: 'button',
                    'aria-pressed': panelTab === entry[0] ? 'true' : 'false',
                    style: panelTab === entry[0] ? tabActiveStyle : tabIdleStyle,
                    onClick: function () {
                      tabPair[1](entry[0])
                    },
                  },
                  entry[1],
                )
              }),
            ),
            h(
              'span',
              { style: { marginLeft: 'auto', color: tv(TOKENS.labelSecondary), fontSize: '11px', whiteSpace: 'nowrap', overflow: 'hidden', textOverflow: 'ellipsis' } },
              '更新 ' + formatClock(state.updatedAt) + ' · engine.status · B2 链',
            ),
            h(
              'button',
              {
                type: 'button',
                style: {
                  height: '22px', padding: '0 8px', borderRadius: '6px', border: '1px solid ' + tv(TOKENS.borderL1),
                  background: tv(TOKENS.bgBase), color: tv(TOKENS.labelPrimary), fontSize: '11px', fontWeight: '500', cursor: 'pointer', flex: 'none',
                },
                title: '刷新当前页签数据（模板页：列表 + 选中详情一并重取）',
                onClick: function () {
                  controller.refreshAll(true)
                  // 复核 P1-C：模板页刷新 = 列表 + 选中详情一并重取（同 Panel 刷新按钮）。
                  if (panelTab === 'templates') {
                    templates.refreshTemplates()
                    templates.reloadSelectedTemplate()
                  }
                },
              },
              '刷新',
            ),
          ),
          // 两栏正文：左 300px 列表（bg sidebarFill / border-right）+ 主区。
          h(
            'div',
            { style: { display: 'flex', flex: '1 1 auto', minHeight: 0, minWidth: 0 } },
            h(
              'div',
              {
                style: {
                  width: '300px', flex: 'none', background: tv(TOKENS.sidebarFill), borderRight: '1px solid ' + tv(TOKENS.borderL1),
                  overflowY: 'auto', overflowX: 'hidden', padding: '8px', display: 'flex', flexDirection: 'column', gap: '6px',
                },
              },
              panelTab === 'runs'
                ? h(RunList, { state: state })
                : panelTab === 'templates'
                  ? h(TemplateList, {
                      data: templates.templateList,
                      selectedId: templates.selectedTemplateId,
                      onSelect: templates.selectTemplate,
                      onCreate: templates.createTemplate,
                      onRename: templates.renameTemplate,
                      onValidate: templates.validateTemplate,
                      onDuplicate: templates.duplicateTemplate,
                      onDelete: templates.deleteTemplate,
                    })
                  : h(
                      'div',
                      { style: { padding: '4px 6px' } },
                      h('div', { style: { fontWeight: '700', fontSize: '12.5px', marginBottom: '4px' } }, '通知'),
                      h(
                        'div',
                        { style: { color: tv(TOKENS.labelSecondary), fontSize: '11px' } },
                        '只读通知列表（' + (typeof state.noticesCount === 'number' ? state.noticesCount : (Array.isArray(state.notices) ? state.notices.length : 0)) + '）',
                      ),
                    ),
            ),
            h(
              'div',
              {
                style: {
                  flex: '1 1 auto', minWidth: 0, minHeight: 0, overflowY: 'auto', display: 'flex', flexDirection: 'column',
                  gap: '10px', padding: '12px 14px 26px',
                },
              },
              panelTab === 'runs'
                ? h(
                    React.Fragment,
                    { key: 'runs-main' },
                    h(Detail, {
                      state: state,
                      pending:
                        state.gatesChannel !== 'disabled' &&
                        pendingGateCount(Array.isArray(state.gates) ? state.gates : []) > 0
                          ? h(PendingGates, {
                              state: state,
                              onOpen: function (gateId) {
                                modalPair[1](gateId)
                              },
                            })
                          : undefined,
                    }),
                  )
                : panelTab === 'templates'
                  ? h(TemplateDetail, {
                      key: 'templates-main',
                      template: templates.templateDetail,
                      selectedId: templates.selectedTemplateId,
                      loading: templates.templateDetailLoading,
                      error: templates.templateDetailError,
                      onChanged: templates.templateChanged,
                      onDeleted: templates.templateDeleted,
                      renameEcho: templates.renameEcho,
                    })
                  : h(NoticeArea, { key: 'notices-main', state: state }),
            ),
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
            title: 'Flow Runs（运行记录只读 + 模板编辑 + 待办人工决策；在右侧栏打开）',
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
        // 复核 P1-A/P1-C 回归：暴露 hook 与 TemplateList 供离线用真实实现驱动（测试缝，非渲染路径）。
        useTemplatePanelState: useTemplatePanelState,
        TemplateList: TemplateList,
        // T-U14g：Lead 视觉一致性复核缝——真实组件（注入 React 桩即可离线渲染）。
        TemplateDetail: TemplateDetail,
        TemplateGraph: TemplateGraph,
        Detail: Detail,
        FlowGraph: FlowGraph,
        RunNodeInspector: RunNodeInspector,
        NodeTree: NodeTree,
        SidebarBody: SidebarBody,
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
    exports.__templatePanel = {
      templateFlowView: templateFlowView,
      templateJsonText: templateJsonText,
      templateNodeAt: templateNodeAt,
      replaceTemplateNode: replaceTemplateNode,
      mergeTemplateNodeFields: mergeTemplateNodeFields,
      templateNodeEntries: templateNodeEntries,
      templateDraftConflict: templateDraftConflict,
      /** T-U14g：结构化节点检查器分组纯函数（模板页与测试共用）。 */
      nodeInspectorGroups: nodeInspectorGroups,
      /** T-U14g 视觉复核轮：prompt 占位符静态分析（去重提取 {{name}}）。 */
      inspectorPlaceholderNames: inspectorPlaceholderNames,
      /** T-U14g r2（P1-b）：模板画布单层渲染——当前层带子计划节点集（subplanParentsAt）。 */
      subplanParentsAt: subplanParentsAt,
      /** T-U14g r2（P2a）：声明子计划只读摘要文本（紧凑一行）。 */
      subplanSummaryText: subplanSummaryText,
      /** T-U14g r4：检查器行值写入纯函数（select/json 轨编辑落点；G19 编辑正确性用例直测）。 */
      applyInspectorSet: applyInspectorSet,
      /** T-U15a-b（PR-03b）：节点技能模板选择器纯函数面（归一 / 目录索引 / 增删改参数）。 */
      normalizeSkillEntries: normalizeSkillEntries,
      skillCatalogIndex: skillCatalogIndex,
      skillEntryAdd: skillEntryAdd,
      skillEntryRemove: skillEntryRemove,
      skillEntrySetMode: skillEntrySetMode,
      skillEntrySetParam: skillEntrySetParam,
      /** 复核 P1-A/P1-C 回归缝：注入 React 桩即可离线驱动真实 hook / TemplateList（jsonGet/jsonSend 走全局 fetch）。 */
      createRuntime: createRuntime,
    }

    /**
     * URE T-U14b（阶段 1）测试缝：暴露 dag run 节点树纯视图（nodeTreeView），
     * 供离线用例直接驱动（不依赖 React/宿主渲染；生产路径 NodeTree 组件调用同款函数）。只读、无副作用。
     * URE T-U14b2：增暴露 flowGraphView（流程图/子图绘制纯视图）与 initialPlanExpansion（子计划默认展开集）。
     * URE T-U14c：增暴露 subplanFrames / drillTargetOf / focusPlanOf / breadcrumbItems（布局与导航纯函数）。
     * URE T-U14c P2-①：增暴露 effectiveFocusOf（有效焦点：渲染 / 面包屑 / 下钻三处同源）。
     */
    exports.__runTree = {
      nodeTreeView: nodeTreeView,
      flowGraphView: flowGraphView,
      initialPlanExpansion: initialPlanExpansion,
      graphElements: graphElements,
      layoutPositions: layoutPositions,
      subplanCanvasView: subplanCanvasView,
      subplanFrames: subplanFrames,
      drillTargetOf: drillTargetOf,
      focusPlanOf: focusPlanOf,
      effectiveFocusOf: effectiveFocusOf,
      breadcrumbItems: breadcrumbItems,
      /** T-U14g：运行详情选中视图 / 选中节点取值 / 检查器滚动安全调用。 */
      runFlowSelectionView: runFlowSelectionView,
      runNodeAt: runNodeAt,
      inspectorScrollIntoView: inspectorScrollIntoView,
      /** T-U14i（A）：边端口路由纯函数（蛇形换带图四端口选择 + 三次贝塞尔布线；主图/子计划框/子计划画布共用）。 */
      selectEdgeRoute: selectEdgeRoute,
      edgeRoutePath: edgeRoutePath,
      /** T-U14i（B）：手动位置叠加与持久化纯函数（path|nodeId 键 / localStorage 按 runId 隔离 / 防抖自动保存）。 */
      manualPositionKey: manualPositionKey,
      applyManualPositions: applyManualPositions,
      runLayoutStorageKey: runLayoutStorageKey,
      createRunLayoutStore: createRunLayoutStore,
      createLayoutAutosave: createLayoutAutosave,
      createNodeDragController: createNodeDragController,
      /** T-U14i（C/D）：画布分隔尺寸钳制 + 分隔条控制器 + 布局方向分段按钮与 localStorage 偏好。 */
      createSplitResizer: createSplitResizer,
      clampCanvasSplit: clampCanvasSplit,
      canvasLayoutToggleNodes: canvasLayoutToggleNodes,
      canvasSplitBarView: canvasSplitBarView,
      canvasDetailRow: canvasDetailRow,
      readCanvasLayoutPref: readCanvasLayoutPref,
      writeCanvasLayoutPref: writeCanvasLayoutPref,
      readCanvasSplitPref: readCanvasSplitPref,
      writeCanvasSplitPref: writeCanvasSplitPref,
      safePanelStorage: safePanelStorage,
      /** T-U14j：节点拖动 window 兜底与自适应行数纯函数 + 版本角标视图（供离线断言）。 */
      autoHeightRows: autoHeightRows,
      canvasRevChipNodes: canvasRevChipNodes,
      /** PR-04b（T-C5）：回边布局忽略与回环渲染纯函数面（离线断言直测；生产路径 graphElements/Detail 调用同款）。 */
      backEdgeLabelText: backEdgeLabelText,
      edgeKeyOf: edgeKeyOf,
      classifyBackEdges: classifyBackEdges,
      hasBackEdges: hasBackEdges,
      deriveCycleFacts: deriveCycleFacts,
      attachBackEdgeFacts: attachBackEdgeFacts,
      cycleRegionLine: cycleRegionLine,
      cycleExitReasonText: cycleExitReasonText,
    }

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
