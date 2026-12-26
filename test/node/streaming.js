import EventEmitter from 'events'
import { mock } from 'node:test'
import test from 'tape'
import Piece from 'torrent-piece'
import Torrent from '../../lib/torrent.js'
import { Selections } from '../../lib/selections.js'

function setup (streaming = true) {
  const wire = Object.assign(new EventEmitter(), {
    requests: [],
    type: 'webrtc',
    peerPieces: { buffer: [], get: () => true },
    peerExtensions: {},
    lt_donthave: new EventEmitter(),
    hasFast: true,
    peerAllowedFastSet: [363, 0],
    peerChoking: true,
    amInterested: true,
    interested () {},
    haveNone () {},
    downloadSpeed: () => 0,
    request (index, offset, length, cb) {
      this.requests.push({ index, offset, length, cb })
    },
    destroy () {
      this.destroyed = true
      this.emit('close')
    }
  })
  const torrent = Object.assign(Object.create(Torrent.prototype), {
    streaming,
    strategy: 'sequential',
    ready: true,
    wires: [wire],
    pieces: Array.from({ length: 400 }, () => new Piece(65536)),
    bitfield: { get: () => false },
    _critical: [],
    _numConns: 1,
    _peers: new Map([[0, wire]]),
    _queue: [1, 2, 3],
    _reservations: [],
    _selections: new Selections(),
    _update () {},
    _debug () {}
  })
  function select (from, to, priority = 1, offset = 0) {
    torrent._selections.insert({ from, to, priority, offset, isStreamSelection: true })
    torrent._selections.sort((a, b) => b.priority - a.priority)
  }
  return { torrent, wire, select }
}

test('streaming: respect range priority and the playback head', t => {
  const { torrent, wire, select } = setup()
  const send = () => {
    torrent._updateWire(wire)
    return wire.requests.splice(0).map(r => r.index)
  }
  t.deepEqual(send(), [], 'no selection, no speculative requests')
  select(0, 399, 0)
  select(5, 390, 1, 2)
  t.deepEqual(send(), [], 'skip unrelated Allowed Fast pieces, including a lower priority head')
  wire.peerAllowedFastSet.push(5, 7)
  t.deepEqual(send(), [7, 7], 'skip the downloaded prefix')
  torrent._selections.clear()
  select(19, 399)
  t.deepEqual(send(), [], 'a seek invalidates the previous range')
  wire.peerChoking = false
  t.deepEqual(send(), [19, 19], 'start at the new head instead of probing the last piece')
  t.end()
})

test('streaming: wait for a slot, extend on useful payload, expire after inactivity', async t => {
  mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1000 })
  try {
    const { torrent, wire, select } = setup()
    select(0, 399)
    torrent._onWireWithMetadata(wire)
    mock.timers.tick(59000)
    t.notOk(wire.destroyed, '60s grace period')
    torrent._updateWire(wire)
    const request = wire.requests.shift()
    t.equal(request.index, 0, 'use only the relevant Allowed Fast piece')
    await request.cb(null, new Uint8Array(request.length))
    mock.timers.tick(1000)
    t.notOk(wire.destroyed, 'partial progress survives the initial deadline')
    mock.timers.tick(58999)
    t.notOk(wire.destroyed, 'one more millisecond before expiration')
    mock.timers.tick(1)
    t.ok(wire.destroyed, 'old traffic cannot pin an idle peer forever')
  } finally {
    mock.timers.reset()
  }
  t.end()
})

test('streaming: timer lifecycle and queue pressure', t => {
  mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1000 })
  try {
    for (const state of ['already open', 'unchoke', 'no queue', 'closed', 'stalled']) {
      const { torrent, wire } = setup()
      if (state === 'already open') wire.peerChoking = false
      if (state === 'no queue') torrent._queue = []
      torrent._onWireWithMetadata(wire)
      if (state === 'unchoke') {
        wire.peerChoking = false
        wire.emit('unchoke')
      }
      if (state === 'closed') wire.emit('close')
      mock.timers.tick(60000)
      t.equal(!!wire.destroyed, state === 'stalled', state)
      wire.emit('close')
    }
    const { torrent, wire, select } = setup(false)
    select(0, 399)
    torrent._onWireWithMetadata(wire)
    torrent._updateWire(wire)
    t.equal(wire.requests[0].index, 363, 'opt-out keeps original Allowed Fast scheduling')
    mock.timers.tick(5000)
    t.ok(wire.destroyed, 'opt-out keeps the original timer')
  } finally {
    mock.timers.reset()
  }
  t.end()
})

test('streaming: a response to an abandoned selection does not extend the grace period', async t => {
  mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1000 })
  try {
    const { wire, torrent, select } = setup()
    select(0, 399)
    torrent._onWireWithMetadata(wire)
    torrent._updateWire(wire)
    const request = wire.requests.shift()
    torrent._selections.clear()
    select(100, 399)
    mock.timers.tick(59000)
    await request.cb(null, new Uint8Array(request.length))
    mock.timers.tick(1000)
    t.ok(wire.destroyed, 'expired despite a late block from the previous range')
  } finally {
    mock.timers.reset()
  }
  t.end()
})
