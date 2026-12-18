/**
 * 时钟注入缝（对齐本机 tree-engine 先例 `src/clock.js`）：
 * 引擎核心不直接调用 Date.now / setTimeout，一律经注入的 Clock，
 * 从而使"同输入同结果"可在虚拟时钟下逐字节断言。
 *
 * @typedef {object} Clock
 * @property {() => number} now        单调毫秒时刻
 * @property {(ms: number) => Promise<void>} sleep  可被取消的等待
 */

/** 生产时钟。 @returns {Clock} */
export function systemClock() {
  return {
    now: () => Date.now(),
    sleep: (ms) =>
      new Promise((resolve) => {
        if (ms <= 0) resolve()
        else setTimeout(resolve, ms)
      }),
  }
}

/**
 * 虚拟时钟（测试用）：
 * - `now()` 每次调用按固定步长自增 → 节点耗时可确定性断言；
 * - `sleep(ms)` 不占真实定时器，直接推进虚拟时间；
 * - 与真实 timer 的节点超时竞争可显式用 `advance()` 控制。
 */
export class VirtualClock {
  /**
   * @param {number} [startMs]
   * @param {{ stepMs?: number, autoAdvance?: boolean }} [options]
   */
  constructor(startMs = 0, options = {}) {
    this.current = startMs
    this.stepMs = options.stepMs ?? 1
    this.autoAdvance = options.autoAdvance ?? true
    /** @type {Array<{ at: number, resolve: () => void }>} */
    this.waiters = []
  }

  /** @returns {number} */
  now() {
    const t = this.current
    if (this.autoAdvance) this.current += this.stepMs
    return t
  }

  /**
   * 虚拟睡眠：推进时钟并唤醒到期 waiter（不占用宿主 timer）。
   * @param {number} ms
   * @returns {Promise<void>}
   */
  sleep(ms) {
    if (ms <= 0) return Promise.resolve()
    const at = this.current + ms
    this.current = at
    return Promise.resolve()
  }

  /**
   * 手动推进时间（配合真实 timer 的超时用例：该用例用 systemClock 的 sleep，
   * 但超时仲裁走真实 setTimeout；本方法用于没有 waiter 的场合）。
   * @param {number} ms
   */
  advance(ms) {
    this.current += ms
    for (const waiter of this.waiters.filter((w) => w.at <= this.current)) {
      waiter.resolve()
    }
    this.waiters = this.waiters.filter((w) => w.at > this.current)
  }
}
