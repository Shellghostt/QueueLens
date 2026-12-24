import { render, screen, fireEvent, cleanup } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { AnalyticsViews } from './AnalyticsViews'
import { queryPath, readDashboard } from './api'
import { firstRoute } from './navigation'

afterEach(() => { cleanup(); vi.unstubAllGlobals(); vi.useRealTimers() })
describe('bounded read-only analytics', () => {
  it('requests exact queues and thirty closed UTC days', () => {
    vi.useFakeTimers(); vi.setSystemTime(new Date('2026-12-25T09:38:12Z'))
    const u = new URL(queryPath({ ...firstRoute, view: 'analytics', window: '30d', queue: 'jobs/雪?%' }), 'http://localhost')
    expect(u.searchParams.get('queue')).toBe('jobs/雪?%')
    expect(u.searchParams.get('to')).toBe('2026-12-25T09:00:00.000Z')
    expect(u.searchParams.get('from')).toBe('2026-11-25T09:00:00.000Z')
    expect(u.searchParams.get('step')).toBe('1h')
  })
  it('rejects oversized timeseries, rules, and invalid history cursors', async () => {
    for (const [path, data] of [
      ['/dashboard/api/analytics?queue=x', { available: true, points: Array(745).fill({}), limitations: [] }],
      ['/dashboard/api/alert-rules', { items: Array(101).fill({}) }],
      ['/dashboard/api/alerts?status=all', { items: [], next_before: Number.MAX_SAFE_INTEGER + 1 }],
    ] as const) {
      vi.stubGlobal('fetch', vi.fn().mockResolvedValue(new Response(JSON.stringify(data))))
      await expect(readDashboard(path, new AbortController().signal)).rejects.toThrow()
    }
  })
  it('requires queue selection and renders untrusted rule text without HTML', () => {
    const navigate = vi.fn()
    const page = render(<AnalyticsViews route={{ ...firstRoute, view: 'analytics' }} data={null} navigate={navigate} />)
    expect(screen.getByText('Choose a queue for latency history')).toBeTruthy()
    fireEvent.change(screen.getByPlaceholderText('Choose a queue'), { target: { value: 'queue/雪' } })
    fireEvent.click(screen.getByText('Apply queue'))
    expect(navigate).toHaveBeenCalledWith(expect.objectContaining({ queue: 'queue/雪', cursor: '' }))
    page.rerender(<AnalyticsViews route={{ ...firstRoute, view: 'alert-rules' }} data={{ max_rules: 100, items: [{ id: 'rule', name: '<img src=x onerror=alert(1)>', queue: 'q', worker_id: '', enabled: false, kind: 'queue_depth', threshold: 1, window_s: 10, version: 2, updated_at: '' }] }} navigate={navigate} />)
    expect(screen.getByText('<img src=x onerror=alert(1)>')).toBeTruthy()
    expect(document.querySelector('img')).toBeNull()
    expect(screen.getByText('Disabled')).toBeTruthy()
  })
  it('replaces history pages with bounded before-ID cursors', () => {
    const navigate = vi.fn()
    render(<AnalyticsViews route={{ ...firstRoute, view: 'alerts' }} data={{ items: [], next_before: 19, consistency: 'live_id_keyset' }} navigate={navigate} />)
    fireEvent.click(screen.getByText('Older episodes'))
    expect(navigate).toHaveBeenCalledWith(expect.objectContaining({ cursor: '19' }))
    fireEvent.change(screen.getByLabelText('Alert episode status'), { target: { value: 'resolved' } })
    expect(navigate).toHaveBeenCalledWith(expect.objectContaining({ cursor: '', status: 'resolved' }))
  })
})
