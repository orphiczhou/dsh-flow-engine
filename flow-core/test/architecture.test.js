/**
 * 架构红线自检（对齐 docs/05 M1 出口条件与 docs/04 §4.2 硬规则）：
 * 1) `src/` 零 `@deepseek-ai/*` import（内核可离线测试）；
 * 2) 时间一律经注入 Clock：除 `clock.js`（时钟实现本身）与 `journal.js`（端口实现的缺省 now 兜底）外，
 *    `src/` 不直接调用 `Date.now()`；
 * 3) 表达式层不使用 `eval` / `new Function`（确定性 + 无代码注入面）；
 * 4) 内核模块不 import `@deepseek-ai` 宿主服务，也不读 `process.env`。
 */

import test from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

const ROOT = fileURLToPath(new URL('..', import.meta.url))

/** 列出内核源码文件。 */
function listSourceFiles() {
  const files = []
  const srcDir = path.join(ROOT, 'src')
  for (const name of fs.readdirSync(srcDir)) {
    if (name.endsWith('.js')) files.push(path.join(srcDir, name))
  }
  files.push(path.join(ROOT, 'index.js'), path.join(ROOT, 'cli.mjs'))
  return files
}

function read(file) {
  return fs.readFileSync(file, 'utf8')
}

/** 去注释（架构红线只约束真实代码，不约束文档注释里的关键词）。 */
function codeOnly(file) {
  return read(file)
    .replace(/\/\*[\s\S]*?\*\//g, '')
    .replace(/(^|[^:])\/\/[^\n]*/g, '$1')
}

test('[架构] src/ 与入口零 @deepseek-ai import（纯内核可离线测试）', () => {
  for (const file of listSourceFiles()) {
    const text = codeOnly(file)
    assert.ok(
      !/@deepseek-ai\//.test(text),
      `${path.relative(ROOT, file)} 出现 @deepseek-ai import（违反纯内核红线）`,
    )
    assert.ok(!/from\s+['"]dsh-/.test(text), `${path.relative(ROOT, file)} import 了 dsh-* 宿主包`)
  }
})

test('[架构] 时间注入：除 clock.js / journal.js 的缺省兜底外，src/ 不直调 Date.now', () => {
  for (const file of listSourceFiles()) {
    const relative = path.relative(ROOT, file)
    if (relative === 'cli.mjs') continue // CLI 是宿主装配层（显式提供真实时钟/日志时间戳）
    if (relative === path.join('src', 'clock.js') || relative === path.join('src', 'journal.js')) continue
    const text = codeOnly(file)
    assert.ok(!/Date\.now\s*\(/.test(text), `${relative} 直接调用了 Date.now()（应使用注入的 clock）`)
    assert.ok(!/Math\.random\s*\(/.test(text), `${relative} 直接调用了 Math.random()（随机应经注入）`)
  }
})

test('[架构] 表达式/schema 层不使用 eval / new Function（确定性、无代码注入面）', () => {
  for (const relative of ['src/expr.js', 'src/schema.js', 'src/scheduler.js', 'src/engine.js']) {
    const text = codeOnly(path.join(ROOT, relative))
    assert.ok(!/\beval\s*\(/.test(text), `${relative} 使用了 eval`)
    assert.ok(!/new\s+Function\s*\(/.test(text), `${relative} 使用了 new Function`)
  }
})

test('[架构] src/ 不读 process.env（宿主环境经显式参数注入）', () => {
  for (const file of listSourceFiles()) {
    const relative = path.relative(ROOT, file)
    if (relative === 'cli.mjs') continue // CLI 是宿主装配层，允许读环境/进程信息
    const text = codeOnly(file)
    assert.ok(!/process\.env/.test(text), `${relative} 读取了 process.env`)
  }
})
