'use strict'
const field = id => document.getElementById(id)
const base = '/api/v1/ext/multirelay'
const origin = new URL(location.href).origin
const address = new URL(base, origin)
address.protocol = address.protocol === 'https:' ? 'wss:' : 'ws:'
const channel = new MessageChannel()
const pending = new Map()
const handshake = crypto.randomUUID()
let ready
const connected = new Promise((resolve, reject) => {
  const timeout = setTimeout(
    () => reject(new Error('Open Multirelay inside LNbits.')),
    10000
  )
  ready = () => {
    clearTimeout(timeout)
    resolve()
  }
})
channel.port1.onmessage = ({data}) => {
  if (data?.type === 'lnbits-extension:connected' && data.id === handshake)
    ready()
  if (data?.type === 'lnbits-extension:response') pending.get(data.id)?.(data)
}
parent.postMessage({type: 'lnbits-extension:connect', id: handshake}, origin, [
  channel.port2
])
async function bridge(payload) {
  await connected
  const id = crypto.randomUUID()
  return new Promise((resolve, reject) => {
    const timeout = setTimeout(() => {
      pending.delete(id)
      reject(new Error('LNbits request timed out.'))
    }, 20000)
    pending.set(id, data => {
      clearTimeout(timeout)
      pending.delete(id)
      if (!data.ok || data.data?.ok === false)
        reject(new Error(data.error || data.data?.error || 'Request failed.'))
      else resolve(data.data)
    })
    channel.port1.postMessage({
      type: 'lnbits-extension:request',
      id,
      ...payload
    })
  })
}
function api(path, method = 'GET', body = null) {
  return bridge({action: 'api', path: base + path, method, body})
}
let busy = false
let relayInfo
async function action(work) {
  if (busy) return
  busy = true
  try {
    field('feedback').textContent = ''
    await work()
    await refresh()
  } catch (e) {
    field('feedback').textContent = e.message
  } finally {
    busy = false
  }
}
function setAccess(body) {
  return api('/settings', 'POST', body)
}
function cell(row, text) {
  const td = row.insertCell()
  td.textContent = text
  return td
}
async function refresh() {
  const state = await api('/status')
  relayInfo = state.info
  field('open-info').disabled = !relayInfo
  const callers = Object.entries(state.internalClients)
    .map(([id, count]) => id + ' × ' + count)
    .join(', ')
  field('summary').textContent =
    state.clients +
    ' connected clients · ' +
    state.subscriptions +
    ' active subscriptions' +
    (callers ? ' · Internal clients: ' + callers : '')
  field('public').checked = state.public
  field('private').checked = state.private
  field('private-link').hidden = !state.private
  field('public-link').hidden = !state.public
  field('public-url').value = address.href
  field('private-url').value =
    address.href + '/' + encodeURIComponent(state.token)
  field('probe').textContent = state.probe?.status || ''
  const rows = field('relays')
  rows.replaceChildren()
  for (const relay of state.relays) {
    const row = rows.insertRow()
    for (const text of [
      relay.url,
      relay.connected ? 'Connected' : 'Offline',
      relay.sent,
      relay.received,
      relay.failures,
      relay.notice || '—'
    ])
      cell(row, text)
    const remove = document.createElement('button')
    remove.textContent = 'Remove'
    remove.onclick = () =>
      action(() => setAccess({action: 'remove', url: relay.url}))
    cell(row, '').append(remove)
  }
  if (!state.relays.length)
    cell(rows.insertRow(), 'No upstream relays configured.').colSpan = 7
}
field('reveal').onclick = () => {
  const box = field('private-url')
  const visible = box.type === 'password'
  box.type = visible ? 'text' : 'password'
  field('reveal').textContent = visible
    ? 'Hide private URL'
    : 'Show private URL'
  field('reveal').setAttribute('aria-pressed', String(visible))
}
field('add').onclick = () =>
  action(async () => {
    const url = field('relay-url').value.trim()
    await setAccess({action: 'add', url})
    field('relay-url').value = ''
    try {
      await setAccess({action: 'connect', url})
    } catch {
      await refresh()
      throw new Error('Relay saved. The connection failed and will be retried.')
    }
  })
field('public').onchange = () =>
  action(() => setAccess({action: 'access', public: field('public').checked}))
field('private').onchange = () =>
  action(() =>
    setAccess({action: 'private-access', private: field('private').checked})
  )
field('rotate').onclick = () => action(() => setAccess({action: 'rotate'}))
for (const key of ['public', 'private'])
  field('copy-' + key).onclick = () =>
    action(async () => {
      await navigator.clipboard.writeText(field(key + '-url').value)
      field('feedback').textContent = 'Copied relay URL.'
    })
field('test').onclick = () =>
  action(async () => {
    const senderKey = field('sender').value.trim()
    field('sender').value = ''
    await api('/test', 'POST', {
      senderKey,
      recipient: field('recipient').value.trim(),
      message: field('message').value
    })
  })
const infoForm = field('info-form')
const infoDialog = field('info-dialog')
const infoInputs = Array.from(infoForm.elements).filter(input => input.name)
field('open-info').onclick = () => {
  if (!relayInfo) return
  const extra = {...relayInfo}
  for (const input of infoInputs) {
    const value = relayInfo[input.name]
    input.value = Array.isArray(value) ? value.join(', ') : (value ?? '')
    delete extra[input.name]
  }
  field('info-extra').value = Object.keys(extra).length
    ? JSON.stringify(extra, null, 2)
    : ''
  field('info-error').textContent = ''
  infoDialog.showModal()
}
field('cancel-info').onclick = () => infoDialog.close()
infoForm.onkeydown = event => {
  if (event.key === 'Enter' && event.target instanceof HTMLInputElement) {
    event.preventDefault()
    field('save-info').click()
  }
}
field('save-info').onclick = async () => {
  const save = field('save-info')
  if (save.disabled || !infoForm.reportValidity()) return
  save.disabled = true
  try {
    const raw = field('info-extra').value.trim()
    const info = raw ? JSON.parse(raw) : {}
    if (!info || typeof info !== 'object' || Array.isArray(info))
      throw new Error('Additional fields must be a JSON object.')
    for (const input of infoInputs) {
      if (Object.hasOwn(info, input.name))
        throw new Error('Use the separate field for ' + input.name + '.')
      const value = input.value.trim()
      if (!value) continue
      if (input.name === 'supported_nips') {
        const nips = value.split(',').map(n => n.trim())
        if (nips.some(n => !/^\d+$/.test(n) || Number(n) > 65535))
          throw new Error('Enter comma-separated NIP numbers.')
        info.supported_nips = [...new Set(nips.map(Number))]
      } else info[input.name] = value
    }
    const saved = await setAccess({action: 'save-info', info})
    relayInfo = saved.info
    infoDialog.close()
    field('feedback').textContent = 'Relay information saved.'
  } catch (e) {
    field('info-error').textContent = e.message
  } finally {
    save.disabled = false
  }
}
action(async () => {})
setInterval(() => {
  if (!document.hidden && !busy && !infoDialog.open) action(async () => {})
}, 10000)
