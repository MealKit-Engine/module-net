#include "LockstepImpl.h"

#include "monocypher.h"

// Tick window, input delay and confirmation (LockstepSession::Impl), and the public LockstepSession API.
// The rest of Impl: LockstepHost.cpp, LockstepClient.cpp, LockstepMigration.cpp, LockstepVoice.cpp.

namespace mealkit::net {

u32 LockstepSession::Impl::needMask(u32 tick) const {
    u32 mask = 0;
    for (u32 player = 0; player < kMaxPlayers; ++player)
        if (requiredFrom[player] <= tick) mask |= 1u << player;
    return mask;
}

Slot& LockstepSession::Impl::claim(u32 tick) {
    Slot& s = slot(tick);
    if (s.tick != tick) {
        s = Slot{};
        s.tick = tick;
    }
    return s;
}

u32 LockstepSession::Impl::windowLow() const {
    u32 low = executedNext;
    if (host)
        for (const Peer& p : peers)
            if (!(p.late && !p.started) && !p.catchUp) low = std::min(low, p.bundleNext); // joiners receive from joinLog
    return low;
}

void LockstepSession::Impl::beginRunning() {
    for (Slot& s : slots) s = Slot{};
    for (HashEntry& h : hashes) h = HashEntry{};
    // Starts with the first inputDelay ticks all confirmed with empty input.
    for (u32 t = 0; t < inputDelay; ++t) {
        Slot& s = claim(t);
        s.mask = allMask();
        s.complete = true;
    }
    finalNext = inputDelay;
    for (u32 player = 0; player < kMaxPlayers; ++player) requiredFrom[player] = player < playerCount ? 0 : kNoTick;
    width = playerCount;
    connected = allMask();
    departed.clear();
    joinLog.clear();
    joinLogging = false;
    snapshotWanted = false;
    lastFinalize = lastBundle = now;
    waitMask = 0;
    executedNext = 0;
    localSubmittedNext = inputDelay;
    hostInputAckNext = inputDelay;
    latestHashTick = kNoTick;
    desynced = false;
    desyncTick = 0;
    outCommands.clear();
    pendingCommands.clear();
    nextCommandSeq = 0;
    delayChangePending = false;
    lastDelayChange = lastDelayCheck = now;
    for (PlayerInput& input : lastLocalInput) input = {};
    matchFlowing = false;
    migrateHold = 0.0;
    lastSuccession = -1.0; // send the list renumbered by match right away
    state = SessionState::Running;
}

u32 LockstepSession::Impl::desiredDelay() const {
    f32 worst = 0.0f;
    for (const Peer& p : peers) worst = std::max(worst, p.rttMs);
    return delayForRtt(worst, autoDelay);
}

void LockstepSession::Impl::adjustDelay() {
    if (!autoDelay.enabled || offline || delayChangePending || now - lastDelayCheck < kDelayCheckInterval) return;
    lastDelayCheck = now;
    if (now - lastDelayChange < kDelayChangeInterval) return;
    const u32 want = desiredDelay();
    u32 next = inputDelay;
    if (want > inputDelay) next = want; // increases happen at once (stutter disappears immediately)
    else if (want + 2 <= inputDelay) next = inputDelay - 1;
    if (next == inputDelay) return;
    if (queueDelay(next)) lastDelayChange = now;
}

bool LockstepSession::Impl::queueDelay(u32 next) {
    if (!host || state != SessionState::Running || pendingCommands.size() >= kMaxPendingCommands) return false;
    Command c;
    c.player = localPlayer;
    c.size = 5;
    std::memcpy(c.data, &kDelayCommandType, 4);
    c.data[4] = static_cast<u8>(std::clamp(next, 1u, 30u));
    pendingCommands.push_back(c);
    delayChangePending = true;
    return true;
}

void LockstepSession::Impl::applyDelay(u32 tick, u32 next) {
    next = std::clamp(next, 1u, 30u);
    if (next == inputDelay) return;
    MEALKIT_INFO("Input delay %u -> %u ticks from tick %u", inputDelay, next, tick);
    // When it grows, the gap between (tick-1+old) and (tick+new) is empty: filled with my last input (when it shrinks, submitLocalInput skips overlapping ticks)
    for (u32 t = tick + inputDelay; t < tick + next; ++t) {
        if (host) {
            Slot& s = claim(t);
            if (!(s.mask & (1u << localPlayer))) {
                for (u32 i = 0; i < localSeats(); ++i) s.inputs.players[localSeat(i)] = lastLocalInput[i];
                s.mask |= localMask();
            }
        } else {
            for (u32 i = 0; i < session::kMaxLocalPlayers; ++i) localInputs[t % kTickWindow][i] = lastLocalInput[i];
            localSubmittedNext = std::max(localSubmittedNext, t + 1);
        }
    }
    inputDelay = next;
    delayChangePending = false;
    if (host) finalize();
    else sendPending = true;
}

void LockstepSession::Impl::rttSample(Peer& p, u32 echo) {
    if (!echo) return;
    const f32 sample = static_cast<f32>(toMs(now) - echo);
    if (sample > static_cast<f32>(kTimeout * 1000.0)) return; // not a time this host sent
    p.rttMs = p.rttMs == 0.0f ? sample : p.rttMs * 0.8f + sample * 0.2f;
}

bool LockstepSession::Impl::finalize() {
    const u32 before = finalNext;
    for (;;) {
        Slot& s = slot(finalNext);
        if (s.tick != finalNext) break;
        if (!s.complete) {
            if (host && holding()) break; // new host: further confirmed ticks may arrive (deciding on its own would diverge)
            const u32 need = host ? needMask(finalNext) : allMask();
            if ((s.mask & need) != need) break;
            if (host) packCommands(s.inputs);
            s.complete = true;
        }
        if (host && joinLogging && joinLogBase + joinLog.size() == finalNext) joinLog.push_back(s.inputs);
        ++finalNext;
    }
    if (finalNext != before) lastFinalize = now;
    return finalNext != before;
}

bool LockstepSession::Impl::holding() {
    if (migrateHold == 0.0) return false;
    bool wait = false;
    for (const Peer& p : peers) wait = wait || !p.heard || p.clientFinal > finalNext;
    if (!wait || now >= migrateHold) {
        migrateHold = 0.0;
        MEALKIT_INFO("Host migration: continuing from tick %u", finalNext);
        return false;
    }
    return true;
}

void LockstepSession::Impl::packCommands(TickInputs& in) {
    in.commandBytes = 0;
    if (pendingCommands.empty()) return;
    std::vector<bool> taken(pendingCommands.size(), false);
    for (u32 player = 0; player < kMaxPlayers; ++player) {
        for (size_t i = 0; i < pendingCommands.size(); ++i) {
            const Command& c = pendingCommands[i];
            if (c.player != player) continue;
            if (in.commandBytes + 2u + c.size > kCommandBytesPerTick) break;
            in.commands[in.commandBytes] = c.player;
            in.commands[in.commandBytes + 1] = c.size;
            std::memcpy(in.commands + in.commandBytes + 2, c.data, c.size);
            in.commandBytes = static_cast<u16>(in.commandBytes + 2u + c.size);
            taken[i] = true;
        }
    }
    size_t keep = 0;
    for (size_t i = 0; i < pendingCommands.size(); ++i)
        if (!taken[i]) pendingCommands[keep++] = pendingCommands[i];
    pendingCommands.resize(keep);
}

void LockstepSession::Impl::queuePresence(u8 player, bool isConnected, const std::vector<u8>& loadout) {
    Command c;
    c.player = player;
    std::memcpy(c.data, &kPresenceCommandType, 4);
    c.data[4] = isConnected ? 1 : 0;
    const u32 n = std::min<u32>(static_cast<u32>(loadout.size()), kMaxCommandBytes - 5);
    if (n) std::memcpy(c.data + 5, loadout.data(), n);
    c.size = static_cast<u8>(5 + n);
    pendingCommands.push_back(c);
}

void LockstepSession::Impl::applyPresence(u8 player, bool isConnected, const u8* loadout, u32 size) {
    if (player >= kMaxPlayers) return;
    if (isConnected) {
        connected |= 1u << player;
        playerCount = std::max(playerCount, player + 1u);
        if (size) loadouts[player].assign(loadout, loadout + std::min(size, kMaxLoadoutBytes));
    } else {
        connected &= ~(1u << player);
    }
    if (host) width = std::max(width, playerCount);
}

const TickInputs* LockstepSession::Impl::finalized(u32 tick) const {
    const Slot& s = slot(tick);
    if (s.tick == tick && s.complete) return &s.inputs;
    if (tick >= joinLogBase && tick - joinLogBase < joinLog.size()) return &joinLog[tick - joinLogBase];
    return nullptr;
}

void LockstepSession::Impl::dropPeer(size_t index, const char* why) {
    const Peer& p = peers[index];
    MEALKIT_WARN("Player %u %s - the match goes on without them", p.playerId, why);
    for (u32 i = 0; i <= p.guests.size(); ++i) { // everyone on that PC
        const u8 player = i == 0 ? p.playerId : p.guests[i - 1].player;
        requiredFrom[player] = kNoTick;
        departed.push_back({player, p.token, i == 0 ? p.name : p.guests[i - 1].name, static_cast<u8>(i), p.install});
        queuePresence(player, false, {});
    }
    peers.erase(peers.begin() + static_cast<std::ptrdiff_t>(index));
    if (finalize()) sendPending = true;
}

void LockstepSession::Impl::send(const Address& to, const Writer& w) {
    if (!w.ok) return;
    if (transport) transport->send(to, w.data, w.size);
    sentBytes += w.size;
}

void LockstepSession::Impl::end(const char* reason) {
    if (state == SessionState::Ended) return;
    MEALKIT_WARN("Session ended: %s", reason);
    endReason = reason;
    Writer w;
    header(w, Packet::Disconnect);
    for (const Peer& p : peers) {
        send(p.address, w);
        send(p.address, w);
    }
    state = SessionState::Ended;
}

void LockstepSession::Impl::flagDesync(u32 tick, u32 player, u64 hostHash, u64 peerHash) {
    if (desynced) return;
    desynced = true;
    desyncTick = tick;
    MEALKIT_ERROR("DESYNC at tick %u: host %016llx vs player %u %016llx", tick,
                  static_cast<unsigned long long>(hostHash), player, static_cast<unsigned long long>(peerHash));
}

Peer* LockstepSession::Impl::findPeer(const Address& a) {
    for (Peer& p : peers)
        if (p.address == a) return &p;
    return nullptr;
}

std::string LockstepSession::Impl::displayName(const std::string& name, u8 player) const {
    return name.empty() ? "P" + std::to_string(player + 1) : name;
}

void LockstepSession::Impl::addChat(u8 player, const std::string& name, const std::string& text) {
    ChatMessage entry;
    entry.serial = ++chatSerial;
    entry.player = player;
    entry.name = name;
    entry.text = text;
    for (const LobbyMember& member : members)
        if (member.player == player) entry.person = member.person;
    chatLog.push_back(std::move(entry));
    if (chatLog.size() > kChatLogSize) chatLog.erase(chatLog.begin());
}


u64 detail::seatKey(u64 token) {
    if (token == 0) return 0;
    static const char kLabel[] = "mealkit-net-seat-v1";
    u8 in[sizeof(kLabel) - 1 + sizeof(u64)];
    std::memcpy(in, kLabel, sizeof(kLabel) - 1);
    std::memcpy(in + sizeof(kLabel) - 1, &token, sizeof(u64));
    u64 key = 0;
    crypto_blake2b(reinterpret_cast<u8*>(&key), sizeof(key), in, sizeof(in));
    return key ? key : 1;
}

namespace {
u64 newToken() {
    std::random_device device;
    const u64 token = (static_cast<u64>(device()) << 32) ^ device();
    return token ? token : 1;
}
} // namespace

LockstepSession::LockstepSession() : m(new Impl()) { m->localToken = newToken(); }

LockstepSession::~LockstepSession() {
    shutdown();
    delete m;
}

void LockstepSession::setContentHash(u64 hash) { m->contentHash = hash; }
void LockstepSession::setContentParts(const u64* parts) {
    for (u32 i = 0; i < static_cast<u32>(ContentPart::Count); ++i) m->contentParts[i] = parts[i];
}
void LockstepSession::setPacks(const std::vector<PackInfo>& packs) {
    m->packs.assign(packs.begin(), packs.begin() + std::min<size_t>(packs.size(), session::kMaxPacks));
}
void LockstepSession::setBuild(u64 simVersion, const std::string& gameVersion) {
    m->simVersion = simVersion;
    m->gameVersion = gameVersion;
}
const RejectInfo& LockstepSession::rejectInfo() const { return m->rejectInfo; }
u64 LockstepSession::contentHash() const { return m->contentHash; }
void LockstepSession::setAcceptOtherBuilds(bool accept) { m->acceptOtherBuilds = accept; }
void LockstepSession::setConditions(const NetConditions& conditions) { m->conditions = conditions; }
void LockstepSession::setInstallId(u64 id) { m->installId = id; }
void LockstepSession::setUserId(u64 id) { m->userId = id; }
void LockstepSession::setEncryption(bool enabled) { m->encrypt = enabled; }
bool LockstepSession::encryption() const { return m->encrypt; }
void LockstepSession::setRoomSecret(const std::string& secret) { m->roomSecret = secret; }
void LockstepSession::setAutoDelay(const AutoDelay& autoDelay) { m->autoDelay = autoDelay; }
bool LockstepSession::requestInputDelay(u32 ticks) { return m->queueDelay(ticks); }


bool LockstepSession::openOffline() {
    if (m->state != SessionState::Idle) return false;
    m->offline = true;
    m->host = true;
    m->maxPlayers = 1;
    m->playerCount = 1;
    m->localPlayer = 0;
    m->inputDelay = 1;
    m->state = SessionState::Lobby;
    m->maxPlayers = 1 + static_cast<u32>(m->guests.size());
    m->seatOwnGuests();
    m->rebuildMembers();
    return true;
}

bool LockstepSession::startOffline(u64 seed, u32 matchData) {
    if (!openOffline()) return false;
    startMatch(seed, matchData);
    return true;
}

bool LockstepSession::startReplay(u64 seed, u32 matchData, const std::vector<std::vector<u8>>& loadouts,
                                  std::vector<TickInputs> inputs, std::vector<u64> hashes) {
    if (m->state != SessionState::Idle) return false;
    const u32 players = std::clamp(static_cast<u32>(loadouts.size()), 1u, kMaxPlayers);
    m->offline = true;
    m->host = true;
    m->replay = true;
    m->maxPlayers = m->playerCount = players;
    m->localPlayer = 0;
    m->inputDelay = 1;
    m->seed = seed;
    m->matchData = matchData;
    for (std::vector<u8>& l : m->loadouts) l.clear();
    for (u32 i = 0; i < players && i < loadouts.size(); ++i)
        m->loadouts[i].assign(loadouts[i].begin(),
                              loadouts[i].begin() + std::min<size_t>(loadouts[i].size(), kMaxLoadoutBytes));
    m->replayInputs = std::move(inputs);
    m->replayHashes = std::move(hashes);
    m->rebuildMembers();
    ++m->matchIndex;
    m->beginRunning();
    MEALKIT_INFO("Replaying a match: %u tick(s), %u player(s), seed %016llx", static_cast<u32>(m->replayInputs.size()),
                 players, static_cast<unsigned long long>(seed));
    return true;
}

bool LockstepSession::isReplay() const { return m->replay; }
u32 LockstepSession::replayTicks() const { return m->replay ? static_cast<u32>(m->replayInputs.size()) : 0; }

bool LockstepSession::host(u16 port, u32 maxPlayers, u32 inputDelay, bool loopbackOnly) {
    if (m->state != SessionState::Idle) return false;
    if (!startup()) return false;
    m->netStarted = true;
    auto udp = std::make_unique<UdpTransport>();
    if (!udp->open(port, loopbackOnly)) return false;
    MEALKIT_INFO("Hosting on UDP port %u", udp->localPort());
    m->port = udp->localPort();
    if (m->encrypt) return hostWith(withEncryption(std::move(udp), m->roomSecret), maxPlayers, inputDelay);
    return hostWith(std::move(udp), maxPlayers, inputDelay);
}

bool LockstepSession::hostDedicated(u16 port, u32 maxPlayers, u32 inputDelay, bool loopbackOnly) {
    if (m->state != SessionState::Idle) return false;
    m->dedicated = true;
    if (host(port, maxPlayers, inputDelay, loopbackOnly)) return true;
    m->dedicated = false;
    return false;
}

bool LockstepSession::dedicated() const { return m->dedicated; }

bool LockstepSession::join(const Address& hostAddress) {
    if (m->state != SessionState::Idle) return false;
    if (!startup()) return false;
    m->netStarted = true;
    auto udp = std::make_unique<UdpTransport>();
    if (!udp->open(0, hostAddress.ip == kLoopbackIp)) return false;
    m->port = udp->localPort();
    if (m->encrypt) return joinWith(withEncryption(std::move(udp), m->roomSecret), hostAddress);
    return joinWith(std::move(udp), hostAddress);
}

bool LockstepSession::hostWith(std::unique_ptr<Transport> transport, u32 maxPlayers, u32 inputDelay) {
    if (m->state != SessionState::Idle || !transport) return false;
    m->transport = withConditions(std::move(transport), m->conditions);
    m->host = true;
    m->maxPlayers = std::clamp(maxPlayers, 1u, kMaxPlayers - (m->dedicated ? 1u : 0u)); // a dedicated server keeps slot 0
    m->inputDelay = std::clamp(inputDelay, 1u, 30u);
    m->playerCount = 1;
    m->localPlayer = 0;
    m->state = SessionState::Lobby;
    m->seatOwnGuests();
    m->rebuildMembers();
    MEALKIT_INFO("Session open: max %u players, input delay %u ticks", m->maxPlayers, m->inputDelay);
    return true;
}

bool LockstepSession::joinWith(std::unique_ptr<Transport> transport, const Address& hostAddress) {
    if (m->state != SessionState::Idle || !transport) return false;
    m->transport = withConditions(std::move(transport), m->conditions);
    m->host = false;
    m->peers.assign(1, Peer{});
    m->peers[0].address = hostAddress;
    m->state = SessionState::Connecting;
    MEALKIT_INFO("Connecting to %s ...", hostAddress.toString().c_str());
    return true;
}

bool LockstepSession::setLocalLoadout(const void* data, u32 size) {
    if (size > kMaxLoadoutBytes || m->state == SessionState::Running || m->state == SessionState::Ended) return false;
    const u8* bytes = static_cast<const u8*>(data);
    const std::vector<u8> next(bytes, bytes + size);
    if (next == m->localLoadout) return true;
    m->localLoadout = next;
    if (!m->host && !m->peers.empty()) m->peers[0].lastControlSend = -1.0; // if in the lobby, resend right away
    return true;
}

const std::vector<u8>& LockstepSession::loadout(u32 player) const {
    static const std::vector<u8> none;
    return player < kMaxPlayers ? m->loadouts[player] : none;
}

void LockstepSession::setLocalName(const std::string& name) {
    const std::string clamped = clampUtf8(name, kMaxNameBytes);
    if (clamped == m->localName) return;
    m->localName = clamped;
    if (!m->host && !m->peers.empty()) m->peers[0].lastControlSend = -1.0;
}

const std::string& LockstepSession::localName() const { return m->localName; }

void LockstepSession::setLocalReady(bool ready) {
    if (ready == m->localReady) return;
    m->localReady = ready;
    if (!m->host && !m->peers.empty()) m->peers[0].lastControlSend = -1.0;
}

bool LockstepSession::localReady() const { return m->localReady; }

void LockstepSession::setLocalInputKind(InputKind kind) {
    if (kind == m->localInput) return;
    m->localInput = kind;
    if (!m->host && !m->peers.empty()) m->peers[0].lastControlSend = -1.0;
}

InputKind LockstepSession::localInputKind() const { return m->localInput; }
void LockstepSession::setSameInputOnly(bool sameOnly) { m->sameInputOnly = sameOnly; }
void LockstepSession::setCrossplay(bool allowed) {
    if (allowed == m->crossplay) return;
    m->crossplay = allowed;
    if (!m->host && !m->peers.empty()) m->peers[0].lastControlSend = -1.0;
}
bool LockstepSession::crossplay() const { return m->crossplay; }

const std::vector<LobbyMember>& LockstepSession::lobbyMembers() const { return m->members; }

bool LockstepSession::kickPlayer(u32 player) {
    if (!m->host || m->offline || (m->state != SessionState::Lobby && m->state != SessionState::Running)) return false;
    const auto at = std::find_if(m->peers.begin(), m->peers.end(), [&](const Peer& p) { return player < kMaxPlayers && (p.mask() & (1u << player)) != 0; });
    if (at == m->peers.end()) return false;
    m->kicked.push_back({at->install, at->token, at->address});
    m->sendReject(at->address, Reject::Kicked); // if it's lost, whatever they send next gets it again
    MEALKIT_INFO("Player %u was removed from the room", player);
    if (m->state == SessionState::Running) {
        const u64 token = at->token;
        const u32 places = at->mask();
        m->dropPeer(static_cast<size_t>(at - m->peers.begin()), "was removed");
        // Their place is free for someone else
        m->departed.erase(std::remove_if(m->departed.begin(), m->departed.end(), [&](const Departed& d) { return (places & (1u << d.playerId)) != 0 && d.token == token; }),
                          m->departed.end());
    } else {
        m->peers.erase(at);
        for (Peer& p : m->peers) p.lastControlSend = -1.0; // everyone sees it right away
        m->sendSuccession();
    }
    m->rebuildMembers();
    return true;
}

bool LockstepSession::passHost(u32 player) {
    if (!m->host || m->offline || m->dedicated || m->state != SessionState::Lobby) return false;
    for (size_t i = 0; i < m->peers.size(); ++i) {
        if (m->peers[i].playerId != player) continue;
        m->passTo(i);
        return true;
    }
    return false;
}

bool LockstepSession::movePlayer(u32 player, u32 to) {
    if (!m->host || m->offline || m->dedicated || m->state != SessionState::Lobby || player >= kMaxPlayers || to >= m->maxPlayers) return false;
    auto placeOf = [&](u32 id) -> u8* {
        if (m->localPlayer == id) return &m->localPlayer;
        for (Guest& g : m->guests)
            if (g.player == id) return &g.player;
        for (Peer& p : m->peers) {
            if (p.playerId == id) return &p.playerId;
            for (Guest& g : p.guests)
                if (g.player == id) return &g.player;
        }
        return nullptr;
    };
    u8* moved = placeOf(player);
    if (!moved) return false;
    if (player == to) return true;
    u8* other = placeOf(to);
    *moved = static_cast<u8>(to);
    if (other) *other = static_cast<u8>(player);
    for (Departed& d : m->departed) // a place kept for someone who left goes the other way
        if (d.playerId == to) d.playerId = static_cast<u8>(player);
    std::swap(m->voiceGroup[player], m->voiceGroup[to]);
    m->hostPlayer = m->localPlayer;
    m->seated = true;
    m->sortPeers();
    m->rebuildMembers();
    for (Peer& p : m->peers) {
        m->sendAccept(p);
        p.lastControlSend = -1.0;
    }
    m->sendSuccession();
    return true;
}

u16 LockstepSession::localPort() const { return m->port; }

void LockstepSession::startMatch(u64 seed, u32 matchData) {
    if (!m->host || m->state != SessionState::Lobby) return;
    // Indices without gaps (someone may have left the lobby): the host first, or the room's own order once the host arranged it
    const bool keep = m->seated && !m->dedicated;
    struct Seat {
        u8* player;
        std::vector<u8> loadout;
    };
    std::vector<Seat> order;
    for (Guest& g : m->guests)
        if (g.player < kMaxPlayers) order.push_back({&g.player, m->guestLoadout(g)});
    for (Peer& p : m->peers) {
        order.push_back({&p.playerId, p.loadout});
        for (Guest& g : p.guests) order.push_back({&g.player, g.loadout});
    }
    order.push_back({&m->localPlayer, m->localLoadout});
    std::sort(order.begin(), order.end(), [&](const Seat& a, const Seat& b) {
        if (!keep && (a.player == &m->localPlayer) != (b.player == &m->localPlayer)) return a.player == &m->localPlayer;
        return *a.player < *b.player;
    });
    for (std::vector<u8>& l : m->loadouts) l.clear();
    for (size_t i = 0; i < order.size(); ++i) {
        *order[i].player = static_cast<u8>(i);
        m->loadouts[i] = std::move(order[i].loadout);
    }
    m->hostPlayer = m->localPlayer;
    m->rebuildMembers(); // list at start (shown during the match)
    m->playerCount = static_cast<u32>(order.size());
    m->seed = seed;
    m->matchData = matchData;
    if (m->autoDelay.enabled && !m->offline) { // from round-trip times measured in the lobby
        m->inputDelay = m->desiredDelay();
        MEALKIT_INFO("Input delay %u ticks (automatic, worst round trip %.0f ms)", m->inputDelay,
                     m->peers.empty() ? 0.0 : static_cast<f64>(std::max_element(m->peers.begin(), m->peers.end(), [](const Peer& a, const Peer& b) {
                                                   return a.rttMs < b.rttMs;
                                               })->rttMs));
    }
    ++m->matchIndex;
    for (size_t i = 0; i < m->peers.size(); ++i) {
        Peer& p = m->peers[i];
        p.started = false;
        p.lastControlSend = -1.0;
        p.inputNext = m->inputDelay;
        p.bundleNext = m->inputDelay;
        p.echoTime = 0;
        p.commandNext = 0;
        p.late = p.catchUp = false;
        p.snapshot.reset();
        for (HashEntry& e : p.reported) e = HashEntry{};
    }
    m->beginRunning();
    if (m->dedicated) { // slot 0 is the server: no input is waited for, and everyone's simulation sees it as not connected
        m->requiredFrom[0] = kNoTick;
        m->connected &= ~1u;
        m->queuePresence(0, false, {});
    }
    MEALKIT_INFO("Match %u started with %u player(s), seed %016llx", m->matchIndex, m->playerCount,
                 static_cast<unsigned long long>(seed));
}

void LockstepSession::returnToLobby() {
    if (!m->host || m->state != SessionState::Running) return;
    m->state = SessionState::Lobby;
    m->localReady = false;
    for (Peer& p : m->peers) {
        p.ready = false;
        p.started = false;
        p.lastControlSend = -1.0; // send the lobby signal right away (clients go to the lobby on receiving it)
    }
    m->rebuildMembers();
    MEALKIT_INFO("Back to the lobby after match %u", m->matchIndex);
}

u32 LockstepSession::matchIndex() const { return m->matchIndex; }

void LockstepSession::update(f64 now) {
    MEALKIT_ZONE("Network");
    m->now = now;
    m->noteAbsence();
    if (m->offline) {
        m->rebuildMembers();
        return;
    }
    if (m->state == SessionState::Idle || m->state == SessionState::Ended) return;

    u8 buffer[1500];
    Address from;
    i32 received;
    while (m->transport && (received = m->transport->receive(from, buffer, sizeof(buffer))) >= 0) {
        m->recvBytes += static_cast<u64>(received);
        Reader r(buffer, static_cast<u32>(received));
        if (r.get<u32>() != kMagic || !r.ok) continue;
        const Packet type = static_cast<Packet>(r.get<u8>());
        if (m->host) m->hostReceive(from, r, type);
        else m->clientReceive(from, r, type);
        if (m->state == SessionState::Ended) return;
        if (m->rejoinWanted) break;
    }

    if (!m->rejoinWanted) {
        if (m->host) m->hostUpdate();
        else m->clientUpdate();
    }
    if (m->rejoinWanted) {
        std::unique_ptr<Transport> transport = std::move(m->transport);
        std::vector<Address> to = std::move(m->rejoinTo);
        startRejoin(std::move(transport), std::move(to));
        return;
    }
    m->flushVoice(); // after the match's own packets

    const f64 window = now - m->statsWindowStart;
    if (window >= 1.0) {
        m->stats.sentBytesPerSec = static_cast<u32>(static_cast<f64>(m->sentBytes) / window);
        m->stats.recvBytesPerSec = static_cast<u32>(static_cast<f64>(m->recvBytes) / window);
        m->sentBytes = m->recvBytes = 0;
        m->statsWindowStart = now;
    }
}

void LockstepSession::shutdown() {
    if (m->state == SessionState::Connecting || m->state == SessionState::Lobby || m->state == SessionState::Running) {
        // The host is leaving: the rest continue per the succession list (host migration). Ending is end()'s Disconnect
        const bool handoff = m->host && !m->dedicated && !m->offline && !m->peers.empty() && m->state != SessionState::Connecting;
        if (handoff) m->sendSuccession(); // the final list (so it arrives before the Handoff)
        Writer w;
        header(w, handoff ? Packet::Handoff : Packet::Disconnect);
        for (const Peer& p : m->peers) {
            m->send(p.address, w);
            m->send(p.address, w);
        }
        m->state = SessionState::Ended;
        m->endReason = "Session closed";
    }
    m->transport.reset();
    if (m->netStarted) {
        cleanup();
        m->netStarted = false;
    }
}

// A new session state for the same person: settings, name and who plays here stay, rooms and matches don't
LockstepSession::Impl* LockstepSession::Impl::renewed() const {
    Impl* fresh = new Impl();
    fresh->contentHash = contentHash;
    fresh->acceptOtherBuilds = acceptOtherBuilds;
    fresh->conditions = conditions;
    fresh->encrypt = encrypt;
    fresh->roomSecret = roomSecret;
    std::copy(std::begin(contentParts), std::end(contentParts), std::begin(fresh->contentParts));
    fresh->packs = packs;
    fresh->simVersion = simVersion;
    fresh->gameVersion = gameVersion;
    fresh->autoDelay = autoDelay;
    fresh->awayPause = awayPause;
    fresh->localName = localName;
    fresh->localLoadout = localLoadout;
    fresh->guests = guests; // the same people on this PC, without places
    for (Guest& g : fresh->guests) g.player = session::kNoPlayer;
    fresh->localToken = localToken; // same person: rejoining gets the old slot
    fresh->installId = installId;
    fresh->userId = userId;
    return fresh;
}

void LockstepSession::reset() {
    shutdown();
    Impl* fresh = m->renewed();
    delete m;
    m = fresh;
}

void LockstepSession::startRejoin(std::unique_ptr<Transport> transport, std::vector<Address> to) {
    Impl* fresh = m->renewed();
    fresh->transport = std::move(transport);
    fresh->netStarted = m->netStarted;
    fresh->port = m->port;
    fresh->localInput = m->localInput;
    fresh->sameInputOnly = m->sameInputOnly;
    fresh->crossplay = m->crossplay;
    fresh->voiceHandler = std::move(m->voiceHandler);
    fresh->chatLog = std::move(m->chatLog);
    fresh->chatSerial = m->chatSerial;
    fresh->stats = m->stats;
    fresh->voiceSent = m->voiceSent;
    fresh->voiceRecv = m->voiceRecv;
    fresh->statsWindowStart = fresh->now = fresh->lastUpdate = fresh->lastBundle = fresh->rejoinStart = fresh->rejoinTried = m->now;
    fresh->rejoins = static_cast<u8>(m->rejoins == 255 ? 1 : m->rejoins + 1);
    fresh->rejoinTo = std::move(to);
    fresh->peers.resize(1);
    fresh->peers[0].address = fresh->rejoinTo[0];
    fresh->peers[0].lastRecv = m->now;
    fresh->state = SessionState::Connecting;
    delete m;
    m = fresh;
}

bool LockstepSession::connectionLost() {
    if (m->offline || m->replay || m->dedicated || (m->state != SessionState::Running && m->state != SessionState::Lobby)) return false;
    const Peer* other = m->peers.empty() ? nullptr : &m->peers[0];
    if (!other) return false;
    m->wantRejoin(other->address);
    std::vector<Address> to = std::move(m->rejoinTo);
    startRejoin(nullptr, std::move(to));
    return true;
}

void LockstepSession::rejoinWith(std::unique_ptr<Transport> transport, const Address& hostAddress) {
    if (m->state != SessionState::Connecting || m->rejoinTo.empty() || !transport) return;
    m->transport = withConditions(std::move(transport), m->conditions);
    std::vector<Address>& to = m->rejoinTo; // the one given first, then those known from before
    to.erase(std::remove(to.begin(), to.end(), hostAddress), to.end());
    to.insert(to.begin(), hostAddress);
    m->rejoinAt = 0;
    m->rejoinTried = m->now;
    m->peers[0].address = hostAddress;
    m->peers[0].lastRecv = m->now;
    m->peers[0].lastControlSend = -1.0;
}

void LockstepSession::setAwayPause(f64 seconds) { m->awayPause = std::clamp(seconds, 0.0, kMaxAwayPause); }

void LockstepSession::setAway(bool away) {
    if (m->awayNow == away) return;
    m->awayNow = away;
    if (away) {
        m->sendAway();
        return;
    }
    if (m->transport) m->transport->resumed();
    if (m->state == SessionState::Running || m->state == SessionState::Lobby) m->returned = true; // some systems' clocks stop meanwhile: the gap may look short
    for (Peer& p : m->peers) p.lastSend = -1.0; // they hear from me at once
}

SessionState LockstepSession::state() const { return m->state; }
const char* LockstepSession::endReason() const { return m->endReason.c_str(); }
bool LockstepSession::isHost() const { return m->host; }
bool LockstepSession::isOffline() const { return m->offline; }
u8 LockstepSession::localPlayer() const { return m->localPlayer; }
u32 LockstepSession::playerCount() const { return m->playerCount; }
u32 LockstepSession::lobbyPlayerCount() const {
    return m->host ? m->seatCount() : m->lobbyCount;
}
u32 LockstepSession::maxPlayers() const { return m->maxPlayers; }
u64 LockstepSession::seed() const { return m->seed; }
u32 LockstepSession::matchData() const { return m->matchData; }
u32 LockstepSession::inputDelay() const { return m->inputDelay; }

bool LockstepSession::canExecute(u32 tick) const {
    if (m->replay) return m->state == SessionState::Running && tick < m->replayInputs.size();
    const Slot& s = m->slot(tick);
    return m->state == SessionState::Running && s.tick == tick && s.complete;
}

const TickInputs& LockstepSession::inputs(u32 tick) const {
    if (m->replay) return m->replayInputs[tick];
    return m->slot(tick).inputs;
}

void LockstepSession::tickExecuted(u32 tick, u64 stateHash) {
    m->executedNext = tick + 1;
    if (m->replay) {
        m->latestHashTick = tick;
        m->latestHash = stateHash;
        if (tick < m->replayHashes.size() && m->replayHashes[tick] != stateHash && !m->desynced) {
            m->desynced = true;
            m->desyncTick = tick;
            MEALKIT_ERROR("Replay diverged at tick %u: state hash %016llx, recorded %016llx (different build or data?)",
                          tick, static_cast<unsigned long long>(stateHash),
                          static_cast<unsigned long long>(m->replayHashes[tick]));
        }
        return;
    }
    forEachCommand(m->slot(tick).inputs, [&](u8 player, const u8* data, u32 size) { // engine commands: input delay change, connect/disconnect
        u32 type = 0;
        if (size >= 5) std::memcpy(&type, data, 4);
        if (size == 5 && type == kDelayCommandType) m->applyDelay(tick, data[4]);
        if (size >= 5 && type == kPresenceCommandType) m->applyPresence(player, data[4] != 0, data + 5, size - 5);
    });
    if (m->catchingUp && tick + 1 + kCaughtUpTicks >= m->finalNext) { // caught up: send from my next input
        m->catchingUp = m->late = false;
        m->localSubmittedNext = m->hostInputAckNext = tick + m->inputDelay;
        MEALKIT_INFO("Caught up with the match at tick %u", tick);
    }
    m->hashes[tick % kTickWindow] = {tick, stateHash};
    m->latestHashTick = tick;
    m->latestHash = stateHash;
    if (m->host) {
        for (const Peer& p : m->peers) {
            const HashEntry& e = p.reported[tick % kTickWindow];
            if (e.tick == tick && e.hash != stateHash) m->flagDesync(tick, p.playerId, stateHash, e.hash);
        }
    }
}

void LockstepSession::submitLocalInput(u32 tick, const PlayerInput& input) { submitLocalInputs(tick, &input, 1); }

void LockstepSession::submitLocalInputs(u32 tick, const PlayerInput* inputs, u32 count) {
    if (m->state != SessionState::Running || m->replay || m->catchingUp) return;
    // A dedicated server plays nobody, but this empty input is how its simulation claims the next ticks, so they confirm even when every client is gone
    const u32 seats = m->localSeats();
    for (u32 i = 0; i < session::kMaxLocalPlayers; ++i) m->lastLocalInput[i] = i < count && i < seats && !m->dedicated ? inputs[i] : PlayerInput{};
    if (m->host) {
        if (tick < m->finalNext) return; // a tick already submitted because the delay shrank (confirmed ones aren't changed)
        Slot& s = m->claim(tick);
        if (s.mask & (1u << m->localPlayer)) return;
        for (u32 i = 0; i < seats; ++i) s.inputs.players[m->localSeat(i)] = m->lastLocalInput[i];
        s.mask |= m->localMask();
        if (m->finalize() && !m->offline) {
            for (Peer& p : m->peers) m->sendBundle(p); // distribute as soon as confirmed (minimizes delay)
        }
    } else {
        if (tick < m->localSubmittedNext) return; // a tick already submitted because the delay shrank
        for (u32 i = 0; i < session::kMaxLocalPlayers; ++i) m->localInputs[tick % kTickWindow][i] = m->lastLocalInput[i];
        m->localSubmittedNext = std::max(m->localSubmittedNext, tick + 1);
        m->sendInput();
    }
}

u32 LockstepSession::connectedMask() const { return m->connected; }

u32 LockstepSession::localPlayerCount() const {
    if (m->replay) return 1;
    return m->state == SessionState::Running ? m->localSeats() : 1u + static_cast<u32>(m->guests.size());
}

u8 LockstepSession::localPlayerAt(u32 index) const {
    if (index == 0) return m->localPlayer;
    return index <= m->guests.size() && !m->replay ? m->guests[index - 1].player : session::kNoPlayer;
}

bool LockstepSession::setLocalPlayers(u32 count) {
    const u32 have = 1u + static_cast<u32>(m->guests.size());
    if (count == have) return true;
    if (count == 0 || count > session::kMaxLocalPlayers || m->dedicated) return false;
    if (m->state != SessionState::Idle && m->state != SessionState::Lobby) return false;
    if (m->state == SessionState::Lobby && !m->offline && count > have && lobbyPlayerCount() + (count - have) > m->maxPlayers) return false;
    m->guests.resize(count - 1);
    if (m->state != SessionState::Lobby) return true;
    if (m->offline) m->maxPlayers = count;
    if (m->host) {
        m->seatOwnGuests();
        m->rebuildMembers();
        if (!m->peers.empty()) m->sendSuccession();
    }
    for (Peer& p : m->peers) p.lastControlSend = -1.0; // the room sees it right away
    return true;
}

void LockstepSession::setLocalNameAt(u32 index, const std::string& name) {
    if (index == 0) return setLocalName(name);
    if (index > m->guests.size()) return;
    const std::string clamped = clampUtf8(name, kMaxNameBytes);
    if (clamped == m->guests[index - 1].name) return;
    m->guests[index - 1].name = clamped;
    if (!m->host && !m->peers.empty()) m->peers[0].lastControlSend = -1.0;
}

bool LockstepSession::setLocalLoadoutAt(u32 index, const void* data, u32 size) {
    if (index == 0) return setLocalLoadout(data, size);
    if (index > m->guests.size() || size > kMaxLoadoutBytes || m->state == SessionState::Running || m->state == SessionState::Ended) return false;
    const u8* bytes = static_cast<const u8*>(data);
    Guest& g = m->guests[index - 1];
    const std::vector<u8> next(bytes, bytes + size);
    if (g.ownLoadout && next == g.loadout) return true;
    g.loadout = next;
    g.ownLoadout = true;
    if (!m->host && !m->peers.empty()) m->peers[0].lastControlSend = -1.0;
    return true;
}

u32 LockstepSession::hostMigrations() const { return m->migrations; }

Address LockstepSession::hostAddress() const { return m->host || m->peers.empty() ? Address{} : m->peers[0].address; }

Address LockstepSession::successorAddress() const {
    // First client in player index order that can take over (the next person on the succession list)
    if (m->host)
        for (const Peer& p : m->peers)
            if (!m->joining(p)) return p.address;
    return {};
}

bool LockstepSession::snapshotWanted() const { return m->host && m->state == SessionState::Running && m->snapshotWanted; }

void LockstepSession::provideSnapshot(u32 tick, const std::vector<u8>& bytes) {
    if (!snapshotWanted() || tick != m->executedNext || tick > m->finalNext) return;
    m->snapshotWanted = false;
    auto compressed = std::make_shared<const std::vector<u8>>(compressBytes(bytes.data(), static_cast<u32>(bytes.size())));
    if (compressed->empty() || bytes.size() > kMaxSnapshotBytes) {
        MEALKIT_ERROR("Could not compress the join snapshot, or it is too large to send");
        return;
    }
    // Confirmed ticks to catch up on: from the snapshot tick (still in the ring buffer)
    if (!m->joinLogging || tick < m->joinLogBase) {
        m->joinLog.clear();
        m->joinLogBase = tick;
        for (u32 t = tick; t < m->finalNext; ++t) m->joinLog.push_back(m->slot(t).inputs);
        m->joinLogging = true;
    }
    for (Peer& p : m->peers) {
        if (!p.late || p.started || p.snapshot) continue;
        p.snapshot = compressed;
        p.snapshotTick = tick;
        p.snapshotRaw = static_cast<u32>(bytes.size());
        p.snapshotCount = m->playerCount;
        p.snapshotConnected = m->connected;
        p.snapshotAcked = p.snapshotSent = 0;
        p.snapshotProgress = m->now;
        p.bundleNext = tick;
        p.inputNext = 0;
        p.commandNext = 0;
        p.echoTime = 0;
        p.catchUp = true;
        p.lastControlSend = -1.0;
        for (HashEntry& e : p.reported) e = HashEntry{};
    }
    MEALKIT_INFO("Join snapshot at tick %u: %zu bytes, %zu compressed", tick, bytes.size(), compressed->size());
}

u32 LockstepSession::joinTick() const { return m->joinTick; }

bool LockstepSession::takeJoinSnapshot(std::vector<u8>& out) {
    if (m->joinSnapshot.empty()) return false;
    out = std::move(m->joinSnapshot);
    m->joinSnapshot = {};
    return true;
}

bool LockstepSession::catchingUp() const { return m->catchingUp; }

bool LockstepSession::submitCommand(const void* data, u32 size) { return submitCommandAt(0, data, size); }

bool LockstepSession::submitCommandAt(u32 index, const void* data, u32 size) {
    if (m->state != SessionState::Running || m->replay || index >= m->localSeats() || size == 0 || size > kMaxCommandBytes) return false;
    Command c;
    c.size = static_cast<u8>(size);
    std::memcpy(c.data, data, size);
    if (m->host) {
        if (m->pendingCommands.size() >= kMaxPendingCommands) return false;
        c.player = m->localSeat(index);
        m->pendingCommands.push_back(c);
    } else {
        if (m->outCommands.size() >= kMaxOutCommands) return false;
        c.seq = m->nextCommandSeq++;
        c.player = static_cast<u8>(index);
        m->outCommands.push_back(c);
        m->sendPending = true;
    }
    return true;
}

bool LockstepSession::sendChat(const std::string& text) {
    if (m->state != SessionState::Lobby && m->state != SessionState::Running) return false;
    const std::string line = clampUtf8(text, kMaxChatBytes);
    if (line.empty() || m->now - m->lastLocalChat < kChatInterval) return false;
    m->lastLocalChat = m->now;
    const std::string name = m->displayName(m->localName, m->localPlayer);
    if (m->host) { // solo play also comes here (only into its own log)
        m->relayChat(m->localPlayer, name, line);
        return true;
    }
    if (m->outChat.size() >= kMaxOutChat) return false;
    m->outChat.push_back({m->nextChatSeq++, line});
    m->lastChatSend = -1.0; // send right away
    return true;
}

const std::vector<ChatMessage>& LockstepSession::chatLog() const { return m->chatLog; }

bool LockstepSession::desynced() const { return m->desynced; }
u32 LockstepSession::desyncTick() const { return m->desyncTick; }
const SessionStats& LockstepSession::stats() const { return m->stats; }

u32 LockstepSession::pingMs(u32 player) const {
    if (player >= kMaxPlayers) return 0;
    if (m->state == SessionState::Running) return m->playerPing[player];
    for (const LobbyMember& member : m->members)
        if (member.player == player) return member.pingMs;
    return 0;
}

u32 LockstepSession::waitingFor() const { return m->state == SessionState::Running ? m->waitMask : 0u; }

} // namespace mealkit::net
