// The session side of the Telegram bridge; link.py is the other side.
import type { Register } from 'claude-code'

const VERSION = 1
const WITHDRAW_AFTER_MS = 3000
const SETTLE_MS = 300
const SHOWN_MS = 1000
const HEARTBEAT_MS = 15000
const POLL_MS = 5000
const PRUNE_MS = 3600000
// Longer than the bridge looks for a late result (30 minutes).
const KEEP_MS = 86400000
// A menu can be drawn a moment after its command has returned.
const OWN_MENU_MS = 1500
const TALK_CHARS = 60000

type Request = {
  id: string
  op: 'send' | 'model' | 'effort' | 'compact' | 'aside'
  text?: string
  value?: string
  conversation?: string
  expires: number
}

let dir = ''
let pid = 0
let writes = 0
let status: { status: string; waitingFor?: string } = { status: 'idle' }
let turn = ''
let isRunning = false
let turnEndedAt = 0
// Who opened the dialog on the screen. A menu a person opened with a command or
// a key is not Claude asking for anything.
let commands = 0
let commandAt = 0
let askedAt = 0
// When the last wait of each kind ended: a closed menu says nothing about a permission.
const settled: Record<string, number> = {}
let opener: 'person' | 'claude' = 'person'
let publishing: Promise<void> | undefined
let isStale = false
let draining = false
let again = false
// The one text of ours that may be in the box: set before the fill, cleared
// by its submission or by its withdrawal.
let staged: { id: string; text: string; submitted: boolean; mixed: boolean } | undefined

// The box drops outer blank space when it submits.
// Claude Code also escapes its own paste tag inside a prompt: "<\\pasted_content".
const plain = (text: string) =>
  text.replace(/<\\(\/?pasted_content\b)/g, '<$1').replace(/<\/\\(pasted_content\b)/g, '</$1').trim()
const same = (a: string, b: string) => plain(a) === plain(b)

// A long draft is drawn as its two ends around a marker; the whole text is
// submitted, and the submit hook compares the whole text.
const TRUNCATED = /\[\.\.\.Truncated text #\d+ \+\d+ lines\.\.\.\]/
function shows(box: string, text: string) {
  if (same(box, text)) return true
  const ends = box.trim().split(TRUNCATED)
  const whole = text.trim()
  return ends.length === 2 && ends[0]!.length + ends[1]!.length < whole.length
    && whole.startsWith(ends[0]!) && whole.endsWith(ends[1]!)
}

async function writeFile($: any, name: string, value: object) {
  writes += 1
  const temporary = `${dir}/.${name.replace('/', '-')}.${writes}.tmp`
  await $.fs.write(temporary, JSON.stringify(value))
  await $.fs.rename(temporary, `${dir}/${name}`)
}

async function answer($: any, id: string, phase: string, extra: object = {}) {
  await writeFile($, `out/${id}.json`, { id, phase, conversation: await $.session.id(), at: Date.now(), ...extra })
}

// One writer at a time: two overlapping ones could leave the older state on top.
function publish($: any): Promise<void> {
  isStale = true
  publishing ??= (async () => {
    try {
      while (isStale) {
        isStale = false
        const conversation = await $.session.id()
        const { context, rateLimits } = await $.session.usage()
        await writeFile($, 'state.json', {
          v: VERSION, pid, conversation, ...status, turn, running: isRunning,
          ...(status.status === 'waiting' ? { opener, askedAt } : {}), settled,
          // An older bridge ignores this; a newer one asks an older mod for nothing it lacks.
          can: ['aside'],
          context: context.percent, limits: rateLimits, at: Date.now(),
        })
      }
    } finally {
      publishing = undefined
    }
  })()
  return publishing
}

// A restarted session has sent no request yet, so there is no copy to ask; what
// was said is there all the same.
async function recentTalk($: any): Promise<string> {
  const rows = await $.session.messages({ last: 400 })
  if (!Array.isArray(rows)) return ''
  return rows.filter(row => row.text.trim())
    .map(row => `${row.role}: ${row.text.trim()}`).join('\n\n').slice(-TALK_CHARS)
}

// A copy of the conversation answers; the conversation itself sees nothing.
async function aside($: any, request: Request) {
  try {
    await answer($, request.id, 'started')
    let reply = await $.model.fork({ prompt: request.text ?? '' })
    if (!reply.isAnswered && reply.reason === 'nothing-to-fork') {
      const talk = await recentTalk($)
      if (!talk) return answer($, request.id, 'refused', { reason: 'empty' })
      reply = await $.model.complete({
        model: await $.session.model(), prompt: `<conversation>\n${talk}\n</conversation>\n\n${request.text}`,
      })
    }
    await (reply.isAnswered
      ? answer($, request.id, 'done', { text: reply.text })
      : answer($, request.id, 'failed', { reason: reply.reason }))
  } catch (error: any) {
    await answer($, request.id, 'failed', { reason: String(error?.message ?? error).slice(0, 300) })
  }
}

async function send($: any, request: Request) {
  const text = request.text ?? ''
  const before = (await $.prompt.read()).text
  if (before.trim() !== '') return answer($, request.id, 'refused', { reason: 'draft' })
  staged = { id: request.id, text, submitted: false, mixed: false }
  const mine = staged
  const filled = await $.prompt.fill({ text, mode: 'insert' })
  // The box redraws a moment after the fill resolves, later for a long text.
  let shown = (await $.prompt.read()).text
  for (let waited = 0; !mine.submitted && !shows(shown, text) && waited < SHOWN_MS; waited += 50) {
    await $.clock.sleep(50)
    shown = (await $.prompt.read()).text
  }
  // A person's own Enter can be faster than this look at the box.
  if (mine.submitted || mine.mixed) return
  if (shown.trim() === '') {
    staged = undefined
    return answer($, request.id, 'refused', { reason: filled.refusal ?? 'dialog' })
  }
  if (!shows(shown, text)) {
    // A person typed at the same moment. Their keys are in the box with our
    // text, so it is theirs now: never submit it and never erase it.
    staged = undefined
    return answer($, request.id, 'mixed')
  }
  await answer($, request.id, 'filled')
  // The bridge presses the submit key now. If it died, or the key was lost,
  // take the text back: an empty box proves that nothing was sent.
  const deadline = Date.now() + WITHDRAW_AFTER_MS
  while (!mine.submitted && !mine.mixed && Date.now() < deadline) await $.clock.sleep(100)
  for (;;) {
    // Two equal looks: nobody is typing into the box right now.
    const first = (await $.prompt.read()).text
    await $.clock.sleep(SETTLE_MS)
    const left = (await $.prompt.read()).text
    if (mine.submitted || mine.mixed) return
    if (first !== left) continue
    const ours = shows(left, text)
    // A dialog that opened over the box refuses the fill: wait it out.
    const isTaken = !ours || (await $.prompt.fill({ text: '', mode: 'replace' })).isFilled
    await $.clock.sleep(SETTLE_MS)
    if (mine.submitted || mine.mixed) return
    if (isTaken) {
      staged = undefined
      return answer($, request.id, ours ? 'withdrawn' : 'mixed')
    }
    await $.clock.sleep(1000)
  }
}

async function command($: any, request: Request) {
  if (!['model', 'effort', 'compact'].includes(request.op))
    return answer($, request.id, 'refused', { reason: 'unknown operation' })
  await answer($, request.id, 'started')
  const value = request.value ?? ''
  if (request.op === 'model') {
    const { deny } = await $.config.set({ key: 'model', value })
    if (deny) return answer($, request.id, 'refused', { reason: deny })
    return answer($, request.id, 'done', { text: await $.session.model() })
  }
  if (request.op === 'effort') {
    const { text } = await $.command.run({ command: 'effort', args: value })
    return answer($, request.id, 'done', { text: text ?? '' })
  }
  const result = await $.session.compact(value ? { instructions: value } : {})
  if (result.skip) return answer($, request.id, 'refused', { reason: result.skip })
  return answer($, request.id, 'done', { text: '' })
}

async function handle($: any, name: string) {
  const claimed = `${dir}/claimed/${name}`
  try {
    // Whoever renames the file owns it: the bridge withdraws the same way.
    await $.fs.rename(`${dir}/in/${name}`, claimed)
  } catch {
    return
  }
  let request: Request
  try {
    request = JSON.parse(await $.fs.read(claimed))
  } finally {
    await $.fs.remove(claimed)
  }
  if (Date.now() > request.expires) return answer($, request.id, 'refused', { reason: 'expired' })
  if (request.conversation && request.conversation !== await $.session.id())
    return answer($, request.id, 'refused', { reason: 'conversation' })
  // Not awaited: it touches neither the box nor the turn, and takes seconds.
  if (request.op === 'aside') return void aside($, request)
  if (status.status === 'waiting') return answer($, request.id, 'refused', { reason: 'dialog' })
  if (request.op === 'compact' && status.status !== 'idle')
    return answer($, request.id, 'refused', { reason: 'busy' })
  try {
    await (request.op === 'send' ? send($, request) : command($, request))
  } catch (error: any) {
    staged = undefined
    await answer($, request.id, 'failed', { reason: String(error?.message ?? error).slice(0, 300) })
  }
}

async function drain($: any) {
  if (draining) { again = true; return }
  draining = true
  try {
    do {
      again = false
      for (const file of await $.fs.list(`${dir}/in`))
        if (/^[0-9a-f]{64}\.json$/.test(file.name)) await handle($, file.name)
    } while (again)
  } finally {
    draining = false
  }
}

// The bridge deletes a result it has read; one written after that stays.
async function prune($: any) {
  for (const file of await $.fs.list(`${dir}/out`))
    if (file.kind === 'file' && Date.now() - file.mtimeMs > KEEP_MS) await $.fs.remove(`${dir}/out/${file.name}`)
}

// Another live session that holds this conversation, by its own report.
async function holder($: any, conversation: string): Promise<string> {
  const root = dir.slice(0, dir.lastIndexOf('/'))
  for (const entry of await $.fs.list(root)) {
    const path = `${root}/${entry.name}`
    if (path === dir || !/^s-/.test(entry.name) || !(await $.fs.exists(`${path}/state.json`))) continue
    const other = JSON.parse(await $.fs.read(`${path}/state.json`))
    if (other.conversation === conversation && Date.now() - other.at < 3 * HEARTBEAT_MS
      && await $.fs.exists(`/proc/${other.pid}`)) return entry.name
  }
  return ''
}

async function listen($: any) {
  const bell = `${dir}/bell`
  const script = '[ -p "$1" ] || mkfifo -m 600 "$1" || exit 1; while :; do read -r _ < "$1" && echo; done'
  for await (const _ of $.process.spawn({ argv: ['sh', '-c', script, 'starling-link', bell] })) await drain($)
}

export const register: Register = on => {
  on('session.start', async ($, e, next) => {
    const started = await next(e)
    if (!e.isInteractive) return started
    const env = await $.process.run(['sh', '-c', 'printf "%s\\n%s\\n%s" "$KZC_SESSION_ID" "${KZC_STATE_DIR:-$HOME/.local/state/kzc}" "$PPID"'])
    const [session, root, parent] = env.stdout.split('\n')
    if (!/^s-[A-Za-z0-9._-]+$/.test(session ?? '')) return started
    dir = `${root}/link/${session}`
    pid = Number(parent)
    await $.process.run(['mkdir', '-p', '-m', '700', `${root}/link`, dir, `${dir}/in`, `${dir}/out`, `${dir}/claimed`])
    // A claim left by a lost process may have reached the box or not.
    for (const file of await $.fs.list(`${dir}/claimed`)) {
      await answer($, file.name.replace(/\.json$/, ''), 'unknown')
      await $.fs.remove(`${dir}/claimed/${file.name}`)
    }
    status = (await $.session.info()).state ?? status
    await publish($)
    $.clock.every(HEARTBEAT_MS, () => publish($))
    $.clock.every(POLL_MS, () => drain($))
    $.clock.every(PRUNE_MS, () => prune($))
    void prune($).catch(() => undefined)
    void listen($).catch(() => undefined)
    return started
  })

  on('session.state', async ($, e, next) => {
    if (e.status === 'waiting' && (status.status !== 'waiting' || status.waitingFor !== e.waitingFor)) {
      askedAt = Date.now()
      const isPerson = commands > 0 || askedAt - commandAt < OWN_MENU_MS
        || !(isRunning || askedAt - turnEndedAt < OWN_MENU_MS)
      opener = e.waitingFor === 'dialog open' && isPerson ? 'person' : 'claude'
    }
    if (status.waitingFor && status.waitingFor !== e.waitingFor) settled[status.waitingFor] = Date.now()
    status = { status: e.status, ...(e.waitingFor ? { waitingFor: e.waitingFor } : {}) }
    if (dir) void publish($).catch(() => undefined)
    return next(e)
  })

  on('session.end', async ($, e, next) => {
    const ended = await next(e)
    if (dir && (e.reason === 'clear' || e.reason === 'resume')) await publish($)
    return ended
  })

  on('turn.start', async ($, e, next) => {
    if (!e.agentId) {
      turn = e.turnId
      isRunning = true
      if (dir) void publish($).catch(() => undefined)
    }
    return next(e)
  })

  on('turn.complete', async ($, e, next) => {
    if (!e.agentId) {
      isRunning = false
      turnEndedAt = Date.now()
      if (dir) void publish($).catch(() => undefined)
    }
    return next(e)
  })

  on('command.run', async ($, e, next) => {
    commands += 1
    try {
      return await next(e)
    } finally {
      commands -= 1
      commandAt = Date.now()
    }
  }).catch(($, e, next) => next(e))

  on('prompt.submit', async ($, e, next) => {
    const mine = staged
    if (!mine || e.origin.kind !== 'composer') return next(e)
    if (!same(e.text, mine.text)) {
      if (!plain(e.text).includes(plain(mine.text))) return next(e)
      // A person typed into our text just before the key. Their words are not
      // finished: give the box back as it was, and let their own Enter send it.
      mine.mixed = true
      staged = undefined
      void answer($, mine.id, 'mixed').catch(() => undefined)
      const draft = e.text
      void $.clock.sleep(50).then(() => $.prompt.fill({ text: draft, mode: 'replace' })).catch(() => undefined)
      return { drop: 'A Telegram message arrived while you were typing. Nothing was sent; press Enter to send the box.' }
    }
    mine.submitted = true
    staged = undefined
    const result = await next(e)
    try {
      await answer($, mine.id, result.drop === undefined ? 'submitted' : 'refused', {
        reason: result.drop, turn: e.turnId ?? '',
      })
    } catch {
      // An interrupt can abort the write. The prompt itself has entered, and
      // the bridge finds it in the prompt journal.
    }
    return result
  }).catch(($, e, next) => next(e))

  on('session.load', async ($, e, next) => {
    if (!dir || !e.id || e.messages) return next(e)
    const other = await holder($, e.id)
    if (!other) return next(e)
    const reason = `This conversation is already open in ${other}. Use: starling attach ${other}`
    $.ui.toast(reason)
    return { skip: reason }
  }).catch(($, e, next) => next(e))
}
