/**
 * Client half of dsh-mcp-events: a single "MCP events" chip in the composer
 * footer, right of the access selector. Clicking it opens a popover that lists
 * this chat's subscriptions grouped by server+event, with per-chat,
 * per-group and per-subscription switches.
 *
 * State comes from the Host half over same-origin JSON routes:
 *   GET  /mcp-events/api/state?sessionId=
 *   POST /mcp-events/api/session        { sessionId, enabled }
 *   POST /mcp-events/api/subscription   { id, enabled }
 *   POST /mcp-events/api/subscriptions  { ids, enabled }
 *   POST /mcp-events/api/unsubscribe    { ids }
 */

window.__ModuleLoader__.load({
  id: 'dsh-mcp-events',
  factory(require) {
    const React = require('react')
    const h = React.createElement
    const { useCallback, useEffect, useRef, useState } = React

    const NS = 'mcp-events'
    const dictionaries = {
      en: {
        'chip.label': 'MCP events',
        'chip.title': 'MCP event subscriptions for this chat',
        'popover.title': 'MCP events',
        'popover.empty': 'No subscriptions in this chat yet.',
        'popover.chat': 'All events in this chat',
        'popover.count': '{active}/{total} on',
        'chip.status.active': 'active',
        'chip.status.error': 'error',
        'chip.status.connecting': 'connecting',
        'chip.status.paused': 'paused',
        'chip.status.off': 'off in this chat',
      },
      zh: {
        'chip.label': 'MCP 事件',
        'chip.title': '本对话的 MCP 事件订阅',
        'popover.title': 'MCP 事件',
        'popover.empty': '本对话还没有订阅。',
        'popover.chat': '本对话全部事件',
        'popover.count': '{active}/{total} 开',
        'chip.status.active': '活动中',
        'chip.status.error': '错误',
        'chip.status.connecting': '连接中',
        'chip.status.paused': '已暂停',
        'chip.status.off': '本会话未开启',
      },
    }

    const STATUS_COLOR = {
      active: 'var(--dsw-alias-state-success-primary, #34d399)',
      error: 'var(--dsw-alias-state-error-primary, #f87171)',
      connecting: 'var(--dsw-alias-state-warning-primary, #fbbf24)',
      paused: 'var(--dsw-alias-label-tertiary, #6b7280)',
    }

    const chipStyle = {
      display: 'inline-flex',
      alignItems: 'center',
      gap: '6px',
      flex: '0 0 auto',
      height: '26px',
      padding: '0 10px',
      border: 'none',
      borderRadius: '999px',
      background: 'transparent',
      color: 'var(--dsw-alias-label-primary)',
      font: 'inherit',
      fontSize: '12px',
      lineHeight: '1',
      cursor: 'pointer',
      whiteSpace: 'nowrap',
    }

    /** A small power switch rendered as a dot or as a pill. */
    function PowerButton({ on, title, onToggle }) {
      return h('button', {
        type: 'button',
        title,
        'aria-pressed': on === true,
        'data-mcp-events': 'power',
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

    function statusColor(status) {
      return STATUS_COLOR[status] ?? STATUS_COLOR.connecting
    }

    function topicOf(subscription) {
      return subscription.topic !== undefined && subscription.topic !== '' ? subscription.topic : subscription.id.slice(-8)
    }

    async function postJson(path, body) {
      const response = await fetch(path, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify(body),
      })
      if (!response.ok) throw new Error(`mcp-events control failed: ${response.status}`)
      return response.json()
    }

    function EventsChip({ sessionId }) {
      const [state, setState] = useState(null)
      const [open, setOpen] = useState(false)
      const [expanded, setExpanded] = useState(null)
      const [anchor, setAnchor] = useState(null)
      const [hover, setHover] = useState(false)
      const rootRef = useRef(null)
      const chipRef = useRef(null)

      const refresh = useCallback(async () => {
        if (typeof sessionId !== 'string' || sessionId === '') return
        try {
          const response = await fetch(`/mcp-events/api/state?sessionId=${encodeURIComponent(sessionId)}`, { headers: { accept: 'application/json' } })
          if (response.ok) setState(await response.json())
        } catch {}
      }, [sessionId])

      useEffect(() => {
        void refresh()
        const timer = setInterval(() => { void refresh() }, 15000)
        return () => clearInterval(timer)
      }, [refresh])

      const toggleOpen = useCallback(() => {
        setOpen(current => {
          const next = !current
          if (next && chipRef.current !== null) {
            const rect = chipRef.current.getBoundingClientRect()
            const width = 360
            setAnchor({
              width,
              left: Math.max(8, Math.min(window.innerWidth - width - 8, rect.right - width)),
              bottom: Math.max(8, window.innerHeight - rect.top + 8),
            })
          }
          return next
        })
      }, [])

      useEffect(() => {
        if (!open) return
        const onPointer = event => {
          if (rootRef.current !== null && !rootRef.current.contains(event.target) && !event.target.closest?.('[data-mcp-events="popover"]')) setOpen(false)
        }
        const onKey = event => { if (event.key === 'Escape') setOpen(false) }
        document.addEventListener('mousedown', onPointer)
        document.addEventListener('keydown', onKey)
        return () => {
          document.removeEventListener('mousedown', onPointer)
          document.removeEventListener('keydown', onKey)
        }
      }, [open])

      const subscriptions = state?.subscriptions ?? []
      const total = subscriptions.length
      const active = subscriptions.filter(item => item.enabled !== false).length
      const chatEnabled = state?.enabled !== false
      const groups = []
      for (const subscription of subscriptions) {
        const key = `${subscription.serverId}\u0000${subscription.event}`
        let group = groups.find(candidate => candidate.key === key)
        if (group === undefined) {
          group = { key, serverId: subscription.serverId, event: subscription.event, subscriptions: [], total: 0, active: 0 }
          groups.push(group)
        }
        group.subscriptions.push(subscription)
        group.total += 1
        if (subscription.enabled !== false) group.active += 1
      }

      const toggleChat = async () => {
        if (typeof sessionId !== 'string') return
        await postJson('/mcp-events/api/session', { sessionId, enabled: !chatEnabled })
        await refresh()
      }
      const toggleGroup = async group => {
        await postJson('/mcp-events/api/subscriptions', {
          ids: group.subscriptions.map(item => item.id),
          enabled: !(group.active > 0),
          sessionId,
        })
        await refresh()
      }
      const toggleSubscription = async subscription => {
        await postJson('/mcp-events/api/subscription', { id: subscription.id, enabled: !subscription.enabled, sessionId })
        await refresh()
      }

      return h('span', { ref: rootRef, style: { display: 'inline-flex', alignItems: 'center' } },
        h('button', {
          ref: chipRef,
          type: 'button',
          'data-mcp-events': 'chip',
          title: state === null ? 'MCP events' : `${active}/${total} subscriptions on`,
          onClick: toggleOpen,
          onMouseEnter: () => setHover(true),
          onMouseLeave: () => setHover(false),
          style: { ...chipStyle, background: hover ? 'var(--dsw-alias-interactive-bg-hover, transparent)' : 'transparent' },
        },
          h('span', { style: { display: 'inline-flex', alignItems: 'center', height: '26px', lineHeight: '1' } }, 'MCP events'),
          total > 0 ? h('span', {
            style: { display: 'inline-flex', alignItems: 'center', height: '26px', opacity: 0.65, fontSize: '12px', lineHeight: '1', fontVariantNumeric: 'tabular-nums' },
          }, `${active}/${total}`) : null,
          h('span', {
            'data-mcp-events': 'chevron',
            style: {
              width: '5px',
              height: '5px',
              borderRight: '1.5px solid currentColor',
              borderBottom: '1.5px solid currentColor',
              transform: `rotate(${open ? 225 : 45}deg)`,
              opacity: 0.55,
              marginLeft: '2px',
              alignSelf: 'center',
              marginTop: '-1px',
              transition: 'transform 120ms ease',
            },
          }),
        ),
        open && anchor !== null ? h('div', {
          'data-mcp-events': 'popover',
          style: {
            position: 'fixed',
            left: `${anchor.left}px`,
            bottom: `${anchor.bottom}px`,
            width: `${anchor.width}px`,
            maxHeight: '360px',
            display: 'flex',
            flexDirection: 'column',
            zIndex: 2000,
            border: '1px solid var(--dsw-alias-border-l1)',
            borderRadius: 'var(--dsw-radius-md, 10px)',
            background: 'var(--dsw-alias-bg-layer-2, var(--dsw-alias-markdown-code-block))',
            boxShadow: '0 8px 24px rgba(0, 0, 0, 0.35)',
            color: 'var(--dsw-alias-label-primary)',
            fontSize: '12px',
            overflow: 'hidden',
          },
        },
          h('div', { style: { display: 'flex', alignItems: 'center', gap: '8px', padding: '8px 10px', borderBottom: '1px solid var(--dsw-alias-border-l1)' } },
            h('span', { style: { fontWeight: 600, whiteSpace: 'nowrap' } }, 'MCP events'),
            h('span', { style: { opacity: 0.6, fontSize: '11px' } }, `${active}/${total} on`),
            h('span', { style: { flex: 1 } }),
            h(PowerButton, { on: chatEnabled, title: 'Toggle all events in this chat', onToggle: toggleChat }),
            h('button', {
              type: 'button',
              'aria-label': 'Close',
              onClick: () => setOpen(false),
              style: { border: 0, background: 'transparent', color: 'inherit', opacity: 0.6, cursor: 'pointer', fontSize: '14px', lineHeight: '14px', padding: '0 2px' },
            }, '✕'),
          ),
          h('div', { style: { overflowY: 'auto', padding: '4px' } },
            total === 0
              ? h('div', { style: { padding: '10px', opacity: 0.6 } }, 'No subscriptions in this chat yet.')
              : groups.map(group => {
                const key = group.key
                const isOpen = expanded === key
                return h('div', { key },
                  h('div', {
                    'data-mcp-events': 'group',
                    onClick: () => setExpanded(isOpen ? null : key),
                    style: { display: 'flex', alignItems: 'center', gap: '6px', padding: '5px 6px', borderRadius: '6px', cursor: 'pointer' },
                  },
                    h(PowerButton, { on: group.active > 0, title: `Toggle ${group.serverId} · ${group.event}`, onToggle: () => { void toggleGroup(group) } }),
                    h('span', { style: { overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' } }, `${group.serverId} · ${group.event}`),
                    h('span', { style: { opacity: 0.6 } }, `×${group.total}`),
                    h('span', { style: { flex: 1 } }),
                    h('span', { style: { opacity: 0.5, fontSize: '10px' } }, isOpen ? '▴' : '▾'),
                  ),
                  isOpen
                    ? h('div', { style: { padding: '2px 4px 6px 22px' } },
                      group.subscriptions.map(subscription =>
                        h('div', {
                          key: subscription.id,
                          'data-mcp-events': 'row',
                          style: { display: 'flex', alignItems: 'center', gap: '6px', padding: '2px 4px', borderRadius: '4px' },
                        },
                          h(PowerButton, { on: subscription.enabled !== false, title: 'Toggle this subscription', onToggle: () => { void toggleSubscription(subscription) } }),
                          h('span', { style: { width: '6px', height: '6px', borderRadius: '50%', background: statusColor(subscription.status) } }),
                          h('span', { style: { overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap', flex: '0 1 auto' } }, topicOf(subscription)),
                          h('span', { style: { opacity: 0.55, fontSize: '10px', flex: '0 0 auto' } }, `${subscription.status} · ${subscription.receivedCount ?? 0}`),
                        )),
                    )
                    : null,
                )
              }),
          ),
        ) : null,
      )
    }

    return {
      name: 'mcp-events',
      inject: ['slots'],
      apply(ctx) {
        ctx.effect(() => ctx.slots.inject('conversation.input.right', () => ctx.slots.register({
          name: 'conversation.input.right',
          id: 'mcp-events',
          order: 30,
          locale: NS,
          dictionaries,
          inject: sessionId => ({ sessionId }),
        }, EventsChip)), 'mcp-events: composer chip')
      },
    }
  },
})
