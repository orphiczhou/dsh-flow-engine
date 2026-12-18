/**
 * 测试入口聚合（便于 `node --test flow-core/test` 这类"目录参数"命令在 Node 24 下工作：
 * 该版本会把目录参数按模块入口解析，于是命中本文件并注册全部子用例）。
 *
 * 也可直接用 glob：`node --test test/*.test.js`。
 */

import './schema.test.js'
import './scheduler.test.js'
import './engine.test.js'
import './journal.test.js'
import './cli.test.js'
import './integration.test.js'
import './architecture.test.js'
