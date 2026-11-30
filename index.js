/**
 * dsh-lag — 「卡顿模式」。
 *
 * 只在 preset `lag` 的会话里生效：
 * 1. 不真断网，把真实 LLM 正文按 1 -> 2 -> 4 -> 8 -> 16... 指数级分批吐出；
 * 2. 每批吐完立刻假装断连，通过 Typert RPC 向前端推送 DSH 风格的重试状态与倒计时（第 1/3 次 -> 第 2/3 次 -> 第 3/3 次最后一秒连上），再吐下一批字。
 */
import { randomUUID } from 'node:crypto'
import { appendFileSync } from 'node:fs'
import { join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

const PKG = resolve(fileURLToPath(new URL('.', import.meta.url)))
const DEBUG = join(PKG, 'debug.log')

const trace = (line) => {
  try { appendFileSync(DEBUG, `${new Date().toISOString()} ${line}\n`) } catch { /* 日志失败不影响模式 */ }
}

const PACKAGE_NAME = 'dsh-lag'
const SERVICE_NAME = 'dshLag'

const codec = (tag, parse) => ({
  mode: 'strict',
  typeSymbol: `dsh-lag#${tag}`,
  create: () => ({ parse }),
})
const jsonResult = codec('Result', (value) => value)

export const DESCRIPTORS = Object.freeze([
  {
    id: `${PACKAGE_NAME}#${SERVICE_NAME}/poll`,
    service: SERVICE_NAME,
    namespace: SERVICE_NAME,
    method: 'poll',
    invocation: { kind: 'direct' },
    result: jsonResult,
    parameters: [],
    cancellation: { parameter: 'signal' },
  },
])

function sleep(ms, signal) {
  if (ms <= 0 || signal?.aborted) return Promise.resolve()
  return new Promise((resolvePromise) => {
    const onAbort = () => {
      clearTimeout(timer)
      resolvePromise()
    }
    const timer = setTimeout(() => {
      if (signal) signal.removeEventListener('abort', onAbort)
      resolvePromise()
    }, ms)
    if (signal) signal.addEventListener('abort', onAbort, { once: true })
  })
}

export const name = PACKAGE_NAME
export const inject = ['agents', 'typert']

export function apply(ctx, config = {}) {
  const presetId = String(config?.agentPreset ?? 'lag')
  const maxAttempts = Math.max(1, Number(config?.maxAttempts ?? 3))
  const stepMs = Math.max(10, Number(config?.stepMs ?? 900))
  trace(`apply preset=${presetId} maxAttempts=${maxAttempts} stepMs=${stepMs}`)

  const chosen = new Map()
  const presetOf = (session) => {
    if (!session) return undefined
    const liveChoice = chosen.get(session.id)
    if (liveChoice !== undefined) return liveChoice
    try {
      const recorded = ctx.get('agentPresets')?.presetForSession(session)
      if (typeof recorded === 'string' && recorded !== '') return recorded
    } catch { /* ignore */ }
    return session?.header?.agentPreset
  }

  ctx.on('session/event', (session, event) => {
    if (event?.type === 'agent-preset/selected') {
      chosen.set(session.id, event.data?.agentPreset)
    }
  })
  ctx.on('session/disposed', (session) => {
    chosen.delete(session.id)
  })

  const queue = []
  const waiters = new Set()

  const pushEvent = (payload) => {
    queue.push({ id: randomUUID(), ...payload })
    if (queue.length > 20) queue.shift()
    if (waiters.size === 0) return
    const item = queue.shift()
    if (!item) return
    for (const wake of [...waiters]) {
      waiters.delete(wake)
      wake(item)
    }
  }

  class DshLagService {
    typertRemote = Object.freeze({
      service: this,
      serviceKey: SERVICE_NAME,
      namespace: SERVICE_NAME,
    })

    poll(signal) {
      if (signal?.aborted) return Promise.resolve(null)
      if (queue.length > 0) return Promise.resolve(queue.shift())
      return new Promise((resolvePromise) => {
        let timer
        const onWake = (payload) => {
          clearTimeout(timer)
          if (signal) signal.removeEventListener('abort', onAbort)
          resolvePromise(payload)
        }
        const onAbort = () => {
          waiters.delete(onWake)
          clearTimeout(timer)
          resolvePromise(null)
        }
        waiters.add(onWake)
        if (signal) signal.addEventListener('abort', onAbort, { once: true })
        timer = setTimeout(() => {
          waiters.delete(onWake)
          if (signal) signal.removeEventListener('abort', onAbort)
          resolvePromise(null)
        }, 20_000)
        timer.unref?.()
      })
    }

    dispose() {
      queue.length = 0
      for (const wake of [...waiters]) wake(null)
      waiters.clear()
    }
  }

  const service = new DshLagService()
  ctx.provide(SERVICE_NAME, service)
  ctx.typert.register({
    package: PACKAGE_NAME,
    face: 'host',
    schemas: [],
    model: { services: [], events: [], objects: [] },
    invocations: DESCRIPTORS,
  })
  ctx.effect(() => () => service.dispose(), 'dsh-lag: status queue')

  ctx.on('llm/stream', (options, next) => {
    const agent = ctx.agents?.currentInitiator?.()
    if (!agent || presetOf(agent.session) !== presetId) return next()

    const upstream = next()
    const signal = options?.signal

    return (async function* () {
      const iterator = upstream[Symbol.asyncIterator]()
      let burstIndex = 0
      let remainingQuota = 1

      const fakeDisconnectAndRetry = async (nextQuota) => {
        for (let attempt = 1; attempt <= maxAttempts; attempt++) {
          if (signal?.aborted) return
          const seconds = maxAttempts - attempt + 1
          pushEvent({
            clear: false,
            attempt,
            maxAttempts,
            seconds,
            delayMs: stepMs * seconds,
            nextQuota,
            failure: '网络连接中断：请求超时 (NETWORK_ERROR)',
          })
          await sleep(stepMs, signal)
        }
        pushEvent({ clear: true })
      }

      try {
        while (true) {
          const { value: chunk, done } = await iterator.next()
          if (done) break

          if (chunk?.type === 'text-delta' && typeof chunk.text === 'string') {
            const chars = Array.from(chunk.text)
            let offset = 0
            while (offset < chars.length) {
              if (signal?.aborted) return
              const take = Math.min(remainingQuota, chars.length - offset)
              const piece = chars.slice(offset, offset + take).join('')
              yield { type: 'text-delta', index: chunk.index, text: piece }
              offset += take
              remainingQuota -= take
              if (remainingQuota === 0) {
                burstIndex += 1
                const nextQuota = 2 ** burstIndex
                await fakeDisconnectAndRetry(nextQuota)
                remainingQuota = nextQuota
              }
            }
            continue
          }

          if (chunk?.type === 'block-end' && chunk.block?.type === 'text') {
            pushEvent({ clear: true })
            yield chunk
            continue
          }

          yield chunk
        }
      } finally {
        pushEvent({ clear: true })
        try { await iterator.return?.() } catch { /* ignore */ }
      }
    })()
  })
}
