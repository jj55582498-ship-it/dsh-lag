window.__ModuleLoader__.load({
  id: 'dsh-lag',
  factory: () => {
    const PACKAGE_NAME = 'dsh-lag'
    const SERVICE_NAME = 'dshLag'

    const codec = (tag, parse) => ({
      mode: 'strict',
      typeSymbol: `dsh-lag#${tag}`,
      create: () => ({ parse }),
    })
    const jsonResult = codec('Result', (value) => value)

    const DESCRIPTORS = Object.freeze([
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

    let banner = null

    function hideBanner() {
      if (banner) {
        banner.remove()
        banner = null
      }
    }

    function showRetryBanner(ev) {
      if (ev.clear) {
        hideBanner()
        return
      }
      if (!banner) {
        banner = document.createElement('div')
        banner.setAttribute('role', 'status')
        banner.style.cssText = [
          'position:fixed', 'top:88px', 'right:20px', 'z-index:2147483645',
          'max-width:360px', 'border-radius:12px', 'padding:10px 14px',
          'background:rgba(24,24,32,0.94)', 'color:#fef3c7',
          'border:1px solid rgba(245,158,11,0.45)',
          'box-shadow:0 12px 32px rgba(0,0,0,0.45)',
          'font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif',
          'font-size:12.5px', 'line-height:1.5', 'pointer-events:none',
        ].join(';')
        document.body.append(banner)
      }
      const isLast = ev.attempt === ev.maxAttempts && ev.seconds <= 1
      const label = isLast ? '正在重连（最后一秒抢救中…）' : '正在等待重试'
      banner.innerHTML = ''
      const line1 = document.createElement('div')
      line1.style.cssText = 'font-weight:600;color:#fbbf24;'
      line1.textContent = `⚠️ ${label}（第 ${ev.attempt}/${ev.maxAttempts} 次，${ev.seconds} 秒后）`

      const line2 = document.createElement('div')
      line2.style.cssText = 'font-size:11.5px;opacity:0.8;margin-top:3px;'
      line2.textContent = `延迟：${ev.delayMs} ms · 原因：${ev.failure}`

      banner.append(line1, line2)
    }

    return {
      name: PACKAGE_NAME,
      inject: ['remote'],
      async apply(ctx) {
        const remote = ctx.get('remote')
        if (!remote) return
        try {
          await remote.$mount({ package: PACKAGE_NAME, descriptors: DESCRIPTORS })
        } catch {
          return
        }
        const api = ctx.get(`remote.${SERVICE_NAME}`)
        if (!api) return

        const controller = new AbortController()
        let disposed = false
        ctx.effect(() => () => {
          disposed = true
          controller.abort()
          hideBanner()
        })

        ;(async () => {
          while (!disposed) {
            try {
              const res = await api.poll(controller.signal)
              if (res && typeof res === 'object' && 'ok' in res && !res.ok) {
                if (!disposed) await new Promise((r) => setTimeout(r, 800))
                continue
              }
              const ev = res && typeof res === 'object' && 'ok' in res ? res.value : res
              if (!ev) {
                if (!disposed) await new Promise((r) => setTimeout(r, 150))
                continue
              }
              showRetryBanner(ev)
            } catch {
              if (!disposed) await new Promise((r) => setTimeout(r, 800))
            }
          }
        })()
      },
    }
  },
})
