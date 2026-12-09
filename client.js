/**
 * Client half of dsh-mcp-events: one compact strip above the composer that
 * shows this chat's MCP event subscriptions grouped by server+event, with a
 * per-chat switch and per-subscription switches inside the expanded detail.
 *
 * State comes from the Host half over same-origin JSON routes:
 *   GET  /mcp-events/api/state?sessionId=
 *   POST /mcp-events/api/session        { sessionId, enabled }
 *   POST /mcp-events/api/subscription   { id, enabled }
 *   POST /mcp-events/api/subscriptions  { ids, enabled }
 */

window.__ModuleLoader__.load({
  id: 'dsh-mcp-events',
  factory(require) {
    const React = require('react')
    const h = React.createElement
    const { useEffect, useRef, useState } = React

    const NS = 'mcp-events'
    const dictionaries = {
      en: {
        'chip.session.on': 'MCP events: on',
        'chip.session.off': 'MCP events: off',
        'chip.session.title': 'Turn automatic event delivery for this chat on or off',
        'chip.status.active': 'active',
        'chip.status.error': 'error',
        'chip.status.connecting': 'connecting',
        'chip.status.paused': 'paused',
      },
      zh: {
        'chip.session.on': 'MCP 事件：开',
        'chip.session.off': 'MCP 事件：关',
        'chip.session.title': '打开或关闭本对话的自动事件推送',
        'chip.status.active': '活动中',
        'chip.status.error': '错误',
        'chip.status.connecting': '连接中',
        'chip.status.paused': '已暂停',
      },
    }

    const STATUS_COLOR = {
      active: 'var(--dsw-alias-state-success-primary, #34d399)',
      error: 'var(--dsw-alias-state-error-primary, #f87171)',
      connecting: 'var(--dsw-alias-state-warning-primary, #fbbf24)',
      paused: 'var(--dsw-alias-label-tertiary, #6b7280)',
    }

    const stripStyle = {
      display: 'flex',
      flexWrap: 'nowrap',
      alignItems: 'center',
      justifyContent: 'center',
      gap: '6px',
      margin: '2px auto 0',
      padding: '2px 0 4px',
      maxHeight: '30px',
      overflowX: 'auto',
      overflowY: 'hidden',
      fontSize: '12px',
      scrollbarWidth: 'none',
    }
    const chipStyle = {
      display: 'inline-flex',
      alignItems: 'center',
      gap: '6px',
      flex: '0 0 auto',
      maxWidth: '260px',
      padding: '3px 10px',
      border: '1px solid var(--dsw-alias-border-l1)',
      borderRadius: '999px',
      background: 'var(--dsw-alias-turn-trigger-bg, var(--dsw-alias-markdown-code-block))',
      color: 'var(--dsw-alias-label-primary)',
      font: 'inherit',
      fontSize: '12px',
      lineHeight: '18px',
      cursor: 'pointer',
      whiteSpace: 'nowrap',
    }
    const detailsStyle = {
      width: '100%',
      maxHeight: '180px',
      overflowY: 'auto',
      margin: '0 auto',
      padding: '4px 8px',
      border: '1px solid var(--dsw-alias-border-l1)',
      borderRadius: 'var(--dsw-radius-md, 8px)',
      background: 'var(--dsw-alias-markdown-code-block)',
      color: 'var(--dsw-alias-label-primary)',
      fontSize: '11px',
    }
    const rowStyle = {
      display: 'flex',
      alignItems: 'center',
      gap: '6px',
      padding: '2px 2px',
      minWidth: 0,
      cursor: 'pointer',
    }

    function statusColor(status) {
      return STATUS_COLOR[status] ?? STATUS_COLOR.connecting
    }

    function describe(event) {
      const time = typeof event.timestamp === 'string' ? event.timestamp.slice(11, 19) : ''
      const data = event.data === null || event.data === undefined ? '' : JSON.stringify(event.data)
      return `${time}  ${data.length > 160 ? `${data.slice(0, 160)}…` : data}`.trim()
    }

    function PowerButton({ on, title, onToggle }) {
      return h('button', {
        type: 'button',
        title,
        'aria-pressed': on,
        style: {
          flex: '0 0 auto',
          width: '14px',
          height: '14px',
          border: 0,
          padding: 0,
          borderRadius: '50%',
          background: on ? 'var(--dsw-alias-state-success-primary, #34d399)' : 'transparent',
          boxShadow: on ? 'none' : 'inset 0 0 0 1px var(--dsw-alias-label-tertiary, #6b7280)',
          cursor: 'pointer',
        },
        onClick: event => {
          event.stopPropagation()
          onToggle()
        },
      })
    }

    function EventsDock(props) {
      const sessionId = props.sessionId
      const t = typeof props.t === 'function' ? props.t : key => dictionaries.en[key] ?? key
      const [state, setState] = useState(null)
      const [expanded, setExpanded] = useState(null)
      const [error, setError] = useState(null)

      useEffect(() => {
        if (typeof sessionId !== 'string' || sessionId === '') return undefined
        let timer
        let cancelled = false
        const load = async () => {
          try {
            const response = await fetch(`/mcp-events/api/state?sessionId=${encodeURIComponent(sessionId)}`, {
              headers: { accept: 'application/json' },
              credentials: 'same-origin',
            })
            if (!response.ok) throw new Error(`HTTP ${response.status}`)
            const next = await response.json()
            if (!cancelled) {
              setState(next)
              setError(null)
            }
          } catch (loadError) {
            if (!cancelled) setError(String(loadError))
          }
        }
        load()
        timer = setInterval(load, 5000)
        return () => {
          cancelled = true
          clearInterval(timer)
        }
      }, [sessionId])

      const post = async (path, body) => {
        try {
          const response = await fetch(`/mcp-events/api/${path}`, {
            method: 'POST',
            headers: { 'content-type': 'application/json' },
            credentials: 'same-origin',
            body: JSON.stringify(body),
          })
          if (!response.ok) throw new Error(`HTTP ${response.status}`)
          return true
        } catch (postError) {
          setError(String(postError))
          return false
        }
      }

      if (state === null) return null
      const subscriptions = Array.isArray(state.subscriptions) ? state.subscriptions : []
      if (subscriptions.length === 0) return null

      const groups = []
      const byKey = new Map()
      for (const subscription of subscriptions) {
        const key = `${subscription.serverId}\u0000${subscription.event}`
        let group = byKey.get(key)
        if (group === undefined) {
          group = { key, serverId: subscription.serverId, event: subscription.event, items: [], status: 'active' }
          byKey.set(key, group)
          groups.push(group)
        }
        group.items.push(subscription)
        if (subscription.status === 'error') group.status = 'error'
        else if (subscription.status === 'connecting' && group.status !== 'error') group.status = 'connecting'
        else if (subscription.status === 'paused' && group.status === 'active') group.status = 'paused'
      }

      const patchItems = (ids, enabled) => {
        setState({
          ...state,
          subscriptions: state.subscriptions.map(item => (ids.includes(item.id) ? { ...item, enabled } : item)),
        })
      }

      const toggleSession = async () => {
        const next = state.enabled === false
        if (await post('session', { sessionId, enabled: next })) setState({ ...state, enabled: next })
      }

      const toggleGroup = async group => {
        const on = group.items.every(item => item.enabled !== false)
        const ids = group.items.map(item => item.id)
        if (await post('subscriptions', { ids, enabled: !on })) patchItems(ids, !on)
      }

      const toggleItem = async item => {
        const on = item.enabled === false
        if (await post('subscription', { id: item.id, enabled: on })) patchItems([item.id], on)
      }

      const sessionOn = state.enabled !== false

      return h('div', { style: { width: '100%', minWidth: 0 } }, [
        h('div', { key: 'strip', style: stripStyle, 'data-mcp-events': 'dock' }, [
          h('button', {
            key: 'session',
            type: 'button',
            style: { ...chipStyle, borderStyle: 'dashed' },
            title: t('chip.session.title'),
            onClick: toggleSession,
          }, [
            h('span', {
              key: 'dot',
              style: {
                width: '8px',
                height: '8px',
                borderRadius: '50%',
                background: sessionOn ? STATUS_COLOR.active : 'transparent',
                boxShadow: sessionOn ? 'none' : 'inset 0 0 0 1px var(--dsw-alias-label-tertiary, #6b7280)',
              },
            }),
            h('span', { key: 'label' }, sessionOn ? t('chip.session.on') : t('chip.session.off')),
          ]),
          ...groups.map(group => {
            const count = group.items.length
            const active = group.items.filter(item => item.enabled !== false).length
            return h('div', {
              key: group.key,
              role: 'button',
              style: { ...chipStyle, opacity: active === 0 ? 0.55 : 1 },
              title: `${group.serverId} · ${group.event} — ${active}/${count} ${t('chip.status.active')}`,
              onClick: () => setExpanded(expanded === group.key ? null : group.key),
            }, [
              h('span', {
                key: 'dot',
                style: {
                  width: '8px',
                  height: '8px',
                  borderRadius: '50%',
                  flex: '0 0 auto',
                  background: active === 0 ? 'transparent' : statusColor(group.status),
                  boxShadow: active === 0 ? 'inset 0 0 0 1px var(--dsw-alias-label-tertiary, #6b7280)' : 'none',
                },
              }),
              h('span', {
                key: 'label',
                style: { overflow: 'hidden', textOverflow: 'ellipsis' },
              }, `${group.serverId} · ${group.event}`),
              h('span', { key: 'count', style: { opacity: 0.7, flex: '0 0 auto' } }, count > 1 ? `×${count}` : ''),
              h(PowerButton, {
                key: 'power',
                on: active > 0,
                title: active > 0 ? 'Disable this event' : 'Enable this event',
                onToggle: () => toggleGroup(group),
              }),
            ])
          }),
        ]),
        expanded === null
          ? null
          : h(Details, {
            key: 'details',
            group: groups.find(group => group.key === expanded),
            t,
            error,
            onToggle: toggleItem,
          }),
      ])
    }

    function Details({ group, t, error, onToggle }) {
      if (group === undefined) return null
      return h('div', { style: detailsStyle, 'data-mcp-events': 'details' }, [
        ...group.items.map(item => h('div', {
          key: item.id,
          style: { ...rowStyle, opacity: item.enabled === false ? 0.55 : 1 },
          role: 'button',
          onClick: () => onToggle(item),
        }, [
          h('span', {
            key: 'dot',
            style: {
              width: '7px',
              height: '7px',
              borderRadius: '50%',
              flex: '0 0 auto',
              background: item.enabled === false ? 'transparent' : statusColor(item.status),
              boxShadow: item.enabled === false ? 'inset 0 0 0 1px var(--dsw-alias-label-tertiary, #6b7280)' : 'none',
            },
          }),
          h('span', {
            key: 'topic',
            style: { flex: '0 1 auto', overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' },
          }, item.topic || item.id.slice(-8)),
          h('span', { key: 'status', style: { flex: '0 0 auto', opacity: 0.7 } }, `${t(`chip.status.${item.status ?? 'connecting'}`)} · ${item.receivedCount ?? 0}`),
          ...(item.recent ?? []).slice(-1).map((event, index) => h('span', {
            key: `recent-${index}`,
            style: { flex: '1 1 auto', minWidth: 0, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap', opacity: 0.55, fontFamily: 'monospace' },
          }, describe(event))),
        ])),
        error === null
          ? null
          : h('div', { key: 'error', style: { color: 'var(--dsw-alias-state-error-primary, #f87171)' } }, error),
      ])
    }

    return {
      inject: ['slots', 'locale'],
      apply(ctx) {
        ctx.effect(
          () => ctx.locale.register(NS, dictionaries),
          'mcp-events: dictionaries',
        )
        ctx.slots.inject('conversation.input.dock', () => ctx.slots.register({
          name: 'conversation.input.dock',
          id: 'mcp-events',
          order: 20,
          locale: NS,
          inject: sessionId => ({ sessionId }),
        }, EventsDock))
      },
    }
  },
})
