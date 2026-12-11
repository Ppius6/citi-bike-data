import { useEffect, useRef, useState } from 'react'
import type { FormEvent } from 'react'
import { renderMarkdownLite } from './markdownLite'
import './App.css'

interface Message {
  role: 'user' | 'agent'
  text: string
  queries?: string[]
  memoryCandidateId?: string
  feedback?: 'pending' | 'saved' | 'discarded' | 'error'
  isError?: boolean
}

interface ChatResponse {
  answer: string
  queries: string[]
  memory_candidate_id?: string | null
}

const STARTERS: { topic: string; questions: string[] }[] = [
  { topic: 'Ride durations', questions: ['How long is a typical casual ride on weekends?', 'Which hour has the longest average trip?'] },
  { topic: 'Stations', questions: ['Busiest start stations at 8am on weekdays', 'Stations where more trips end than start'] },
  { topic: 'Rider types', questions: ['Member vs casual share of trips by month', 'When do casual riders ride most?'] },
  { topic: 'Bike types', questions: ['E-bike share of trips over the last 6 months', 'Are e-bike trips longer than classic ones?'] },
]

const REQUEST_TIMEOUT_MS = 150000
const MAX_QUESTION_CHARS = 4000

class RequestError extends Error {
  readonly status: number
  constructor(status: number) {
    super(`Request failed: ${status}`)
    this.status = status
  }
}

// Links such as https://chat.example.com/?q=Busiest+stations+in+November open
// with the question filled in. It is never sent automatically: link previews and
// prefetching must not spend model credit, and the user can edit it first.
function takePrefillFromUrl(): string {
  const url = new URL(window.location.href)
  const question = url.searchParams.get('q')?.trim().slice(0, MAX_QUESTION_CHARS) ?? ''
  if (url.searchParams.has('q')) {
    url.searchParams.delete('q')
    window.history.replaceState(null, '', url.pathname + url.search + url.hash)
  }
  return question
}

function App() {
  const [messages, setMessages] = useState<Message[]>([])
  const [input, setInput] = useState(takePrefillFromUrl)
  const [isLoading, setIsLoading] = useState(false)
  const [isDark, setIsDark] = useState(() => localStorage.getItem('theme') === 'dark')
  const listRef = useRef<HTMLDivElement>(null)
  const inputRef = useRef<HTMLInputElement>(null)
  const abortRef = useRef<{ controller: AbortController; stoppedByUser: boolean } | null>(null)

  useEffect(() => {
    if (isDark) {
      document.documentElement.setAttribute('data-theme', 'dark')
      localStorage.setItem('theme', 'dark')
    } else {
      document.documentElement.removeAttribute('data-theme')
      localStorage.setItem('theme', 'light')
    }
  }, [isDark])

  const scrollToBottom = () => {
    requestAnimationFrame(() => {
      listRef.current?.scrollTo({ top: listRef.current.scrollHeight, behavior: 'smooth' })
    })
  }

  const ask = async (raw: string) => {
    const question = raw.trim()
    if (!question || isLoading) return

    const history = messages
      .filter((m) => !m.isError)
      .slice(-20)
      .map((m) => ({
        role: m.role === 'agent' ? 'assistant' : 'user',
        content: m.text.slice(0, 4000),
      }))
    while (history.reduce((total, msg) => total + msg.content.length, question.length) > 24000) {
      history.shift()
    }

    setMessages((prev) => [...prev, { role: 'user', text: question }])
    setInput('')
    setIsLoading(true)
    scrollToBottom()

    const controller = new AbortController()
    const request = { controller, stoppedByUser: false }
    abortRef.current = request
    const timer = window.setTimeout(() => controller.abort(), REQUEST_TIMEOUT_MS)

    try {
      const res = await fetch('/api/chat', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ message: question, history }),
        signal: controller.signal,
      })
      if (!res.ok) throw new RequestError(res.status)
      const data: ChatResponse = await res.json()
      setMessages((prev) => [...prev, {
        role: 'agent',
        text: data.answer,
        queries: data.queries,
        memoryCandidateId: data.memory_candidate_id ?? undefined,
      }])
    } catch (error) {
      const text = request.stoppedByUser
        ? 'Stopped. Ask again whenever you like.'
        : error instanceof RequestError && error.status === 429
          ? "You've asked a lot of questions in a short time. Please wait a minute and try again."
          : "Sorry, something went wrong reaching the agent. Please try again."
      setMessages((prev) => [...prev, { role: 'agent', text, isError: true }])
    } finally {
      window.clearTimeout(timer)
      abortRef.current = null
      setIsLoading(false)
      scrollToBottom()
      inputRef.current?.focus()
    }
  }

  const sendMessage = (event: FormEvent) => {
    event.preventDefault()
    ask(input)
  }

  const stop = () => {
    if (!abortRef.current) return
    abortRef.current.stoppedByUser = true
    abortRef.current.controller.abort()
  }

  const newChat = () => {
    if (isLoading) stop()
    setMessages([])
    setInput('')
    inputRef.current?.focus()
  }

  const sendFeedback = async (index: number, approved: boolean) => {
    const candidateId = messages[index].memoryCandidateId
    if (!candidateId) return
    const update = (feedback: Message['feedback']) => setMessages((prev) => prev.map(
      (message, i) => i === index ? { ...message, feedback } : message,
    ))
    update('pending')
    try {
      const res = await fetch('/api/feedback', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ candidate_id: candidateId, approved }),
        signal: AbortSignal.timeout(15000),
      })
      if (!res.ok) throw new Error('Feedback unavailable')
      update(approved ? 'saved' : 'discarded')
    } catch {
      update('error')
    }
  }

  const isEmpty = messages.length === 0

  return (
    <div className="page">
      <header className="header">
        <button type="button" className="brand" onClick={newChat} aria-label="Citi Bike chat, start a new chat">
          <span className="brand-logo">
            <img src={isDark ? '/citi-bike-logo-dark.png' : '/citi-bike-logo.png'} alt="" />
          </span>
          <span className="brand-subtitle">Chat with the trip data</span>
        </button>
        <div className="header-actions">
          {!isEmpty && (
            <button type="button" className="ghost-button" onClick={newChat}>New chat</button>
          )}
          <button
            type="button"
            className="icon-button"
            aria-label={isDark ? 'Switch to light mode' : 'Switch to dark mode'}
            onClick={() => setIsDark((prev) => !prev)}
          >
            {isDark ? <SunIcon /> : <MoonIcon />}
          </button>
        </div>
      </header>

      <main className="thread" ref={listRef}>
        <div className="column">
          {isEmpty ? (
            <section className="empty">
              <h1>What do you want to know about the rides?</h1>
              <p className="empty-lede">
                Ask me anything about the Citi Bike trips data. I will try my best to answer your questions!
              </p>
              <div className="starter-grid">
                {STARTERS.map((group) => (
                  <div key={group.topic} className="starter-card">
                    <div className="starter-topic">{group.topic}</div>
                    {group.questions.map((q) => (
                      <button key={q} type="button" className="starter" onClick={() => ask(q)}>
                        {q}
                      </button>
                    ))}
                  </div>
                ))}
              </div>
            </section>
          ) : (
            messages.map((message, index) => message.role === 'user' ? (
              <div key={index} className="user-bubble">{message.text}</div>
            ) : (
              <AgentCard
                key={index}
                message={message}
                onFeedback={(approved) => sendFeedback(index, approved)}
              />
            ))
          )}

          {isLoading && (
            <WorkingIndicator />
          )}
        </div>
      </main>

      <footer className="composer-wrap">
        <form className="composer" onSubmit={sendMessage}>
          <label htmlFor="ask" className="visually-hidden">Ask a question</label>
          <input
            id="ask"
            ref={inputRef}
            type="text"
            maxLength={4000}
            value={input}
            onChange={(event) => setInput(event.target.value)}
            placeholder={isEmpty
              ? 'e.g. Average ride duration for casual riders last weekend'
              : 'Ask a follow-up'}
            disabled={isLoading}
            autoFocus
          />
          {isLoading ? (
            <button type="button" className="send-button stop" onClick={stop} aria-label="Stop">
              <StopIcon />
            </button>
          ) : (
            <button type="submit" className="send-button" disabled={!input.trim()} aria-label="Send">
              <ArrowIcon />
            </button>
          )}
        </form>
        <p className="privacy-note">
          Please do not include personal information. Some answers ask whether they were helpful. The ones you mark as helpful are kept for up to 12 months as examples to improve future answers.
        </p>
      </footer>
    </div>
  )
}

const WORKING_PHRASES = [
  'Pedaling through the data…',
  'Checking the docks…',
  'Shifting gears…',
  'Counting the rides…',
  'Writing some SQL…',
  'Rebalancing the numbers…',
  'Cruising past the stations…',
  'Reading the trip logs…',
  'Pumping up the tires…',
  'Ringing the bell…',
]
const WORKING_PHRASE_MS = 2500

function WorkingIndicator() {
  const [index, setIndex] = useState(() => Math.floor(Math.random() * WORKING_PHRASES.length))
  useEffect(() => {
    const timer = window.setInterval(
      () => setIndex((current) => (current + 1) % WORKING_PHRASES.length),
      WORKING_PHRASE_MS,
    )
    return () => window.clearInterval(timer)
  }, [])
  return (
    <div className="working" role="status">
      <span className="pulse" aria-hidden="true" />
      {/* The rotating phrase is decorative; screen readers hear one steady status. */}
      <span className="visually-hidden">Working on your answer</span>
      <span key={index} className="working-phrase" aria-hidden="true">{WORKING_PHRASES[index]}</span>
    </div>
  )
}

function AgentCard({ message, onFeedback }: { message: Message; onFeedback: (approved: boolean) => void }) {
  if (message.isError) {
    return <div className="agent-note">{message.text}</div>
  }

  return (
    <article className="answer-card">
      <div className="answer-body" dangerouslySetInnerHTML={{ __html: renderMarkdownLite(message.text) }} />

      {message.queries && message.queries.length > 0 && <SqlBlock queries={message.queries} />}

      {message.memoryCandidateId && (
        <div className="feedback" aria-live="polite">
          {message.feedback === 'saved' ? <span>Thanks, glad it helped.</span> :
            message.feedback === 'discarded' ? <span>Thanks for letting us know.</span> : (
              <>
                <span>Was this helpful?</span>
                <button type="button" className="pill" disabled={message.feedback === 'pending'}
                  onClick={() => onFeedback(true)}>Yes</button>
                <button type="button" className="pill" disabled={message.feedback === 'pending'}
                  onClick={() => onFeedback(false)}>No</button>
                {message.feedback === 'error' && <span className="feedback-error">Couldn’t save feedback. Try again.</span>}
              </>
            )}
        </div>
      )}
    </article>
  )
}

function SqlBlock({ queries }: { queries: string[] }) {
  const [copied, setCopied] = useState(false)
  const sql = queries.join(';\n\n')

  const copy = async () => {
    try {
      await navigator.clipboard.writeText(sql)
      setCopied(true)
      window.setTimeout(() => setCopied(false), 1500)
    } catch {
      setCopied(false)
    }
  }

  return (
    <details className="sql">
      <summary>
        <ChevronIcon />
        <span className="sql-title">SQL used</span>
        <span className="sql-meta">{queries.length} {queries.length === 1 ? 'query' : 'queries'}</span>
      </summary>
      <div className="sql-toolbar">
        <button type="button" className="copy-button" onClick={copy}>{copied ? 'Copied' : 'Copy'}</button>
      </div>
      {queries.map((query, i) => <pre key={i}>{query}</pre>)}
    </details>
  )
}

const iconProps = { width: 16, height: 16, viewBox: '0 0 24 24', fill: 'none', stroke: 'currentColor', strokeWidth: 1.7, 'aria-hidden': true } as const
const MoonIcon = () => <svg {...iconProps}><path d="M20 14.5A8 8 0 0 1 9.5 4a8 8 0 1 0 10.5 10.5z" /></svg>
const SunIcon = () => <svg {...iconProps}><circle cx="12" cy="12" r="4" /><path d="M12 2v2M12 20v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M2 12h2M20 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4" /></svg>
const ArrowIcon = () => <svg {...iconProps} width={18} height={18}><path d="M12 19V5M5 12l7-7 7 7" /></svg>
const StopIcon = () => <svg width="14" height="14" viewBox="0 0 24 24" fill="currentColor" aria-hidden="true"><rect x="6" y="6" width="12" height="12" rx="2" /></svg>
const ChevronIcon = () => <svg {...iconProps} width={14} height={14} className="chevron"><path d="M9 6l6 6-6 6" /></svg>

export default App