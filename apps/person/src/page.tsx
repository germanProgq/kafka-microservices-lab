import { css } from '@mts/kit/style'

const script = (manageUrl: string) => `
const f = document.getElementById('f'), out = document.getElementById('out'), btn = f.querySelector('button')
f.addEventListener('submit', async (ev) => {
  ev.preventDefault()
  const body = {}
  for (const [k, v] of new FormData(f)) {
    const s = String(v).trim()
    if (s !== '') body[k] = k === 'age' || k === 'salary' ? Number(s) : s
  }
  btn.disabled = true
  out.className = 'out'
  out.textContent = ''
  try {
    const res = await fetch('/api/persons', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) })
    const json = await res.json()
    if (!res.ok) throw new Error(json.error || res.statusText)
    const link = document.createElement('a')
    link.href = ${JSON.stringify(manageUrl).replaceAll('<', '\\u003c')} + '?id=' + json.personId
    link.textContent = 'Открыть профиль'
    out.append('Пользователь создан, personId: ', Object.assign(document.createElement('code'), { textContent: json.personId }), '. ', link)
    f.reset()
  } catch (e) {
    out.className = 'out err'
    out.textContent = e.message
  } finally {
    btn.disabled = false
  }
})
`

export function Page({ manageUrl }: { manageUrl: string }) {
  return (
    <html lang="ru">
      <head>
        <meta charset="utf-8" />
        <meta name="viewport" content="width=device-width, initial-scale=1" />
        <title>Регистрация пользователя</title>
        <style dangerouslySetInnerHTML={{ __html: css }} />
      </head>
      <body>
        <main>
          <h1>Регистрация пользователя</h1>
          <p class="sub">Только вымышленные данные. Профиль соберётся из событий Kafka за пару секунд.</p>
          <nav>
            <a href={manageUrl}>Поиск профиля →</a>
          </nav>
          <form id="f">
            <label>
              ФИО
              <input name="fullName" required minlength={3} maxlength={200} autocomplete="off" />
            </label>
            <div class="row">
              <label>
                Возраст
                <input name="age" type="number" required min={0} max={150} />
              </label>
              <label>
                Пол
                <select name="gender" required>
                  <option value="male">Мужской</option>
                  <option value="female">Женский</option>
                </select>
              </label>
            </div>
            <div class="row">
              <label>
                <span>
                  Должность <small>необязательно</small>
                </span>
                <input name="position" maxlength={100} />
              </label>
              <label>
                <span>
                  Зарплата <small>необязательно</small>
                </span>
                <input name="salary" type="number" min={1} />
              </label>
            </div>
            <label>
              <span>
                Номер карты <small>8 цифр; пусто — сгенерирует Cards</small>
              </span>
              <input name="cardNumber" pattern="\d{8}" inputmode="numeric" maxlength={8} />
            </label>
            <button type="submit">Создать</button>
          </form>
          <div id="out" class="out" role="status" />
        </main>
        <script dangerouslySetInnerHTML={{ __html: script(manageUrl) }} />
      </body>
    </html>
  )
}
