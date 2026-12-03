import { css } from '@mts/kit/style'

const script = `
const f = document.getElementById('f'), q = document.getElementById('q'), out = document.getElementById('out')
const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i
const labels = { done: 'готово', pending: 'обрабатывается…', none: 'не указано', rejected: 'отклонено' }
const genders = { male: 'мужской', female: 'женский' }
let timer, tries = 0, gen = 0

const el = (tag, props = {}, ...kids) => { const n = Object.assign(document.createElement(tag), props); n.append(...kids); return n }
const dl = (pairs) => el('dl', {}, ...pairs.flatMap(([k, v]) => [el('dt', {}, k), el('dd', {}, v ?? '—')]))
const section = (title, status, pairs) =>
  el('section', {}, el('h2', {}, title, el('span', { className: 'st ' + status }, labels[status])), status === 'done' ? dl(pairs) : '')

function render(p) {
  const s = p.status
  out.className = 'out'
  out.replaceChildren(
    dl([['personId', el('code', {}, p.personId)]]),
    section('Личные данные', s.person, [['ФИО', p.fullName], ['Возраст', String(p.age)], ['Пол', genders[p.gender] ?? p.gender]]),
    section('Работа', s.job, [['Должность', p.position], ['Зарплата', p.salary == null ? null : p.salary.toLocaleString('ru-RU')]]),
    section('Карта', s.card, [['Номер карты', p.cardNumber]]),
    s.card === 'rejected' ? el('p', {}, 'Причина: ' + p.cardRejectReason) : '',
  )
}

async function show(id, g = gen) {
  clearTimeout(timer)
  history.replaceState(null, '', '?id=' + id)
  const res = await fetch('/manage/api/profiles/' + encodeURIComponent(id))
  const json = await res.json()
  if (g !== gen) return
  if (res.status === 404 && tries++ < 30) {
    out.className = 'out'
    out.textContent = 'Профиль ещё не создан, событие обрабатывается…'
    timer = setTimeout(() => show(id, g), 1000)
    return
  }
  if (!res.ok) { out.className = 'out err'; out.textContent = json.error; return }
  render(json)
  if (Object.values(json.status).includes('pending')) timer = setTimeout(() => show(id, g), 1000)
}

async function search(name, g = gen) {
  clearTimeout(timer)
  const res = await fetch('/manage/api/profiles?name=' + encodeURIComponent(name))
  const json = await res.json()
  if (g !== gen) return
  if (!res.ok) { out.className = 'out err'; out.textContent = json.error; return }
  out.className = 'out'
  if (json.length === 0) { out.textContent = 'Никого не найдено'; return }
  if (json.length === 1) return show(json[0].personId, g)
  out.replaceChildren(el('p', {}, 'Найдено: ' + json.length), el('ul', { className: 'list' }, ...json.map((p) =>
    el('li', {}, el('a', { href: '?id=' + p.personId, onclick: (e) => { e.preventDefault(); tries = 0; show(p.personId, ++gen) } }, p.fullName), ', ' + p.age + ' лет'))))
}

f.addEventListener('submit', (e) => {
  e.preventDefault()
  const v = q.value.trim()
  tries = 0
  gen++
  if (v) (uuid.test(v) ? show(v) : search(v)).catch((err) => { out.className = 'out err'; out.textContent = err.message })
})

const params = new URLSearchParams(location.search)
const start = params.get('id') ?? params.get('q')
if (start) { q.value = start; f.requestSubmit() }
`

export function Page({ personUrl }: { personUrl: string }) {
  return (
    <html lang="ru">
      <head>
        <meta charset="utf-8" />
        <meta name="viewport" content="width=device-width, initial-scale=1" />
        <title>Профиль пользователя</title>
        <style dangerouslySetInnerHTML={{ __html: css }} />
      </head>
      <body>
        <main>
          <h1>Профиль пользователя</h1>
          <p class="sub">Сводные данные из Person, Job и Cards, собранные сервисом Manage.</p>
          <nav>
            <a href={personUrl}>← Регистрация</a>
          </nav>
          <form id="f" class="inline">
            <input id="q" aria-label="ID или ФИО" placeholder="personId или часть ФИО" required />
            <button type="submit">Найти</button>
          </form>
          <div id="out" class="out" role="status" aria-live="polite" />
        </main>
        <script dangerouslySetInnerHTML={{ __html: script }} />
      </body>
    </html>
  )
}
