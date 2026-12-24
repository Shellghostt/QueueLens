import type { FormEvent } from 'react'
import { CartesianGrid, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import { Button } from './components/ui/button'
import type { Route } from './types'
import type { AlertPage, AnalyticsData, AnalyticsSeries, RulePage } from './analytics-types'

const number = (value: number | null | undefined) => value == null || !Number.isFinite(value) ? 'Unknown' : new Intl.NumberFormat(undefined, { maximumFractionDigits: 2 }).format(value)
const utc = (value: string | null) => value ? new Date(value).toLocaleString(undefined, { timeZone: 'UTC', dateStyle: 'medium', timeStyle: 'short' }) : 'Not resolved'
type Props = { route: Route; data: AnalyticsData | null; navigate: (route: Partial<Route>) => void }

function QueueScope({ route, navigate }: Omit<Props, 'data'>) {
  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    const queue = new FormData(event.currentTarget).get('queue')
    navigate({ ...route, queue: typeof queue === 'string' ? queue : '', cursor: '' })
  }
  return <form className="analytics-scope" onSubmit={submit}><label>Exact queue<input key={route.queue} name="queue" defaultValue={route.queue} maxLength={256} placeholder={route.view === 'analytics' ? 'Choose a queue' : 'All queues'} /></label><Button type="submit" variant="outline">Apply queue</Button></form>
}

export function AnalyticsViews({ route, data, navigate }: Props) {
  if (route.view === 'analytics') {
    const series = data as AnalyticsSeries | null
    const latest = series?.points.filter(point => point.available).at(-1)
    return <><QueueScope route={route} navigate={navigate} />
      {!route.queue ? <section className="panel empty"><h2>Choose a queue for latency history</h2><p>Hourly rollups retain observed attempt outcomes and supplied durations. Enter an exact queue name above.</p></section> : !series ? null : !series.available ? <div className="notice notice-warning">Analytics unavailable: {series.reason?.replaceAll('_', ' ')}. Pending corrections and missing evidence remain unknown.</div> : <>
        <div className="metric-grid">{[
          ['Observed hours', `${series.points.filter(point => point.available).length} / ${series.points.length}`, 'Gaps do not imply zero activity'],
          ['Latest completed', number(latest?.completed), 'Selected attempts in the latest observed hour'],
          ['Latest p99 duration', latest?.p99_ms == null ? 'Unknown' : `${number(latest.p99_ms)} ms`, 'Upper estimate · less than 3.125% quantization'],
          ['Latest duration samples', number(latest?.duration_count), `${number(latest?.missing_duration)} completions without eligible duration`],
        ].map(([title, value, detail]) => <section className="metric-card" key={title}><div className="metric-label">{title}</div><div className="metric-value">{value}</div><p>{detail}</p></section>)}</div>
        <section className="panel"><div className="panel-heading"><div><h2>Supplied completion duration</h2><p>{route.queue} · UTC hourly bins · p50 / p95 / p99</p></div></div>
          <div className="chart" role="img" aria-label="Hourly duration percentile chart with gaps for unknown samples"><ResponsiveContainer width="100%" height="100%"><LineChart data={series.points} margin={{ top: 15, right: 20, left: 0, bottom: 5 }}><CartesianGrid stroke="#243040" strokeDasharray="3 4" /><XAxis dataKey="at" tickFormatter={value => new Date(String(value)).toISOString().slice(5, 16).replace('T', ' ')} tick={{ fill: '#8594a9', fontSize: 11 }} minTickGap={60} /><YAxis tick={{ fill: '#8594a9', fontSize: 11 }} unit=" ms" /><Tooltip labelFormatter={value => utc(String(value))} contentStyle={{ background: '#151e2b', border: '1px solid #344155', borderRadius: 8 }} />{[['p50_ms', '#42cbb5'], ['p95_ms', '#6ea8ff'], ['p99_ms', '#f2b761']].map(([key, color]) => <Line key={key} dataKey={key} name={key.replace('_ms', '')} stroke={color} dot={false} connectNulls={false} isAnimationActive={false} />)}</LineChart></ResponsiveContainer></div>
          <p className="inline-caveat">These are weighted duration-sample histograms, never averages of hourly percentiles. Missing/conflicting/reused timing evidence is excluded. {utc(series.from)} — {utc(series.until)} UTC, end excluded.</p>
        </section>
        <section className="panel"><div className="panel-heading"><div><h2>Hourly observations</h2><p>Latest {Math.min(48, series.points.length)} of {series.points.length} hours · latest observed {latest ? utc(latest.at) : 'unknown'} UTC</p></div></div><div className="table-scroll"><table><thead><tr><th>Hour (UTC)</th><th>Completed</th><th>Failed</th><th>Failure fraction</th><th>Duration samples</th><th>p95 / p99</th></tr></thead><tbody>{series.points.slice(-48).map(point => <tr key={point.at}><td>{utc(point.at)}</td><td>{number(point.completed)}</td><td>{number(point.failed)}</td><td>{point.failure_fraction == null ? 'Unknown' : `${number(point.failure_fraction * 100)}%`}</td><td>{number(point.duration_count)}</td><td>{number(point.p95_ms)} / {number(point.p99_ms)} ms</td></tr>)}</tbody></table></div></section>
        <details className="evidence-footer"><summary>Sample coverage and limitations</summary>{series.limitations.map(text => <p key={text}>{text}</p>)}</details>
      </>}
    </>
  }
  if (route.view === 'alert-rules') {
    const rules = data as RulePage | null
    return <section className="panel"><div className="panel-heading"><div><h2>Alert rules</h2><p>Read-only view · manage rules through the authenticated admin API</p></div></div>
      {!rules ? null : rules.items.length === 0 ? <div className="empty"><h3>No alert rules configured</h3><p>An administrator can add rules for depth, failure fraction, p99 duration, explicit stalls or worker receipt age.</p></div> : <div className="table-scroll"><table><thead><tr><th>Rule</th><th>Condition</th><th>Scope</th><th>Threshold</th><th>Window</th><th>Enabled</th></tr></thead><tbody>{rules.items.map(rule => <tr key={rule.id}><td>{rule.name}<small className="cell-note">Version {rule.version}</small></td><td>{rule.kind.replaceAll('_', ' ')}</td><td>{rule.queue || rule.worker_id}</td><td>&gt; {number(rule.threshold)}</td><td>{number(rule.window_s)} s</td><td>{rule.enabled ? 'Enabled' : 'Disabled'}</td></tr>)}</tbody></table></div>}
    </section>
  }
  const page = data as AlertPage | null
  return <><div className="analytics-toolbar"><QueueScope route={route} navigate={navigate} /><label>Episode status<select aria-label="Alert episode status" value={route.status} onChange={event => navigate({ ...route, status: event.target.value, cursor: '' })}><option value="all">All episodes</option><option value="active">Open episodes</option><option value="resolved">Resolved episodes</option></select></label></div>
    <section className="panel"><div className="panel-heading"><div><h2>Alert history</h2><p>Observed episodes · an open episode stays open while evidence is unknown or stale</p></div></div>
      {!page ? null : page.items.length === 0 ? <div className="empty"><h3>No episodes on this page</h3><p>Try another filter. No history does not establish that production jobs are healthy.</p></div> : <div className="table-scroll"><table><thead><tr><th>Rule / scope</th><th>Episode</th><th>Value at firing</th><th>Fired (UTC)</th><th>Resolved (UTC)</th><th>Latest delivery</th></tr></thead><tbody>{page.items.map(alert => <tr key={alert.id}><td>{alert.rule.name}<small className="cell-note">{alert.rule.queue || alert.rule.worker_id}</small></td><td><span className={`badge ${alert.resolved_at ? 'badge-teal' : 'badge-amber'}`}>{alert.resolved_at ? 'Resolved' : 'Open episode'}</span></td><td>{number(alert.value)} &gt; {number(alert.rule.threshold)}</td><td>{utc(alert.fired_at)}</td><td>{utc(alert.resolved_at)}</td><td>{alert.delivery || 'Not queued'}</td></tr>)}</tbody></table></div>}
    </section><div className="pagination"><Button variant="outline" disabled={!route.cursor} onClick={() => navigate({ ...route, cursor: '' })}>Newest episodes</Button><Button variant="outline" disabled={page?.next_before == null} onClick={() => navigate({ ...route, cursor: String(page?.next_before) })}>Older episodes</Button></div>
  </>
}
