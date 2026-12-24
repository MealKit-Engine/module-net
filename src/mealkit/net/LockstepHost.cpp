// LockstepSession::Impl, part of module-net Lockstep (LockstepImpl.h). Host side: lobby, accepting and rejecting peers, bundles, chat relay, late join snapshots.
#include "LockstepImpl.h"

namespace mealkit::net {

u8 LockstepSession::Impl::freePlayerId() const {
    for (u8 id = 0; id < kMaxPlayers; ++id) {
        bool used = id == localPlayer;
        for (const Peer& p : peers) used = used || p.playerId == id;
        for (const Departed& d : departed) used = used || d.playerId == id;
        if (!used) return id;
    }
    return 0;
}

u8 LockstepSession::Impl::lobbyPlayerId(u64 token) {
    auto used = [&](u8 id) {
        return id == localPlayer || std::any_of(peers.begin(), peers.end(), [&](const Peer& p) { return p.playerId == id; });
    };
    for (size_t i = 0; i < departed.size(); ++i) {
        const u8 id = departed[i].playerId;
        if (token == 0 || departed[i].token != token || used(id)) continue;
        departed.erase(departed.begin() + static_cast<std::ptrdiff_t>(i));
        return id;
    }
    if (const u8 id = freePlayerId(); id < maxPlayers && !used(id)) return id;
    u8 id = 0; // only places kept for people who left: the first of them
    while (id + 1u < kMaxPlayers && used(id)) ++id;
    departed.erase(std::remove_if(departed.begin(), departed.end(), [&](const Departed& d) { return d.playerId == id; }), departed.end());
    return id;
}

bool LockstepSession::Impl::isKicked(const Address& from, u64 token, u64 install) const {
    return std::any_of(kicked.begin(), kicked.end(), [&](const Kicked& k) {
        return (install != 0 && k.install == install) || (token != 0 && k.token == token) || k.address == from;
    });
}

void LockstepSession::Impl::sortPeers() {
    std::sort(peers.begin(), peers.end(), [](const Peer& a, const Peer& b) { return a.playerId < b.playerId; });
}

void LockstepSession::Impl::rebuildMembers() {
    members.clear();
    if (!dedicated) { // a dedicated server is nobody's teammate: it isn't listed
        LobbyMember self;
        self.player = localPlayer; // a successor host may not be 0
        self.name = displayName(localName, localPlayer);
        self.ready = true; // the host is the one who starts
        self.host = true;
        self.input = localInput;
        self.loadout = localLoadout;
        members.push_back(std::move(self));
    }
    for (const Peer& p : peers) {
        LobbyMember entry;
        entry.player = p.playerId;
        entry.name = displayName(p.name, p.playerId);
        entry.ready = p.ready;
        entry.input = p.input;
        entry.pingMs = static_cast<u32>(p.rttMs + 0.5f);
        entry.loadout = p.loadout;
        members.push_back(std::move(entry));
    }
    std::sort(members.begin(), members.end(), [](const LobbyMember& a, const LobbyMember& b) { return a.player < b.player; });
}

void LockstepSession::Impl::sendAccept(const Peer& p) {
    Writer w;
    header(w, Packet::ConnectAccept);
    w.put(p.playerId);
    w.put(static_cast<u8>(maxPlayers));
    w.put(static_cast<u8>(state == SessionState::Running ? 1 : 0)); // mid-match: don't go to the lobby, wait for the snapshot
    send(p.address, w);
}

void LockstepSession::Impl::sendReject(const Address& to, Reject reason, u32 contentMask) {
    Writer w;
    header(w, Packet::ConnectReject);
    w.put(static_cast<u8>(reason));
    w.put(contentMask);
    w.text(gameVersion);
    w.text(determinismGroup());
    w.text(platformName());
    w.put(static_cast<u8>(localInput));
    w.put(static_cast<u8>(packs.size()));
    for (const PackInfo& p : packs) {
        w.text(p.id);
        w.text(p.version);
    }
    send(to, w);
}

void LockstepSession::Impl::sendLobby(const Peer& p, Packet type) {
    Writer w;
    header(w, type);
    w.put(static_cast<u8>(members.size()));
    w.put(static_cast<u8>(maxPlayers));
    w.put(matchIndex);
    w.put(toMs(now)); // the client echoes it back in its join request (round-trip time in the lobby too)
    const u32 countAt = w.size;
    w.put(static_cast<u8>(0));
    u8 written = 0;
    for (u32 k = 0; k < members.size(); ++k) {
        const LobbyMember& entry = members[(memberCursor + k) % members.size()];
        const u32 need = 6 + static_cast<u32>(entry.name.size()) + static_cast<u32>(entry.loadout.size()) + 1;
        if (w.size + need > kMaxPacket) break;
        w.put(entry.player);
        w.put(static_cast<u16>(std::min<u32>(entry.pingMs, 0xFFFF)));
        w.put(static_cast<u8>((entry.ready ? kMemberReady : 0) | (entry.host ? kMemberHost : 0) | (seated ? kMemberSeated : 0) | inputBits(entry.input)));
        w.text(entry.name);
        w.put(static_cast<u8>(entry.loadout.size()));
        w.bytes(entry.loadout.data(), static_cast<u32>(entry.loadout.size()));
        ++written;
    }
    w.data[countAt] = written;
    send(p.address, w);
}

void LockstepSession::Impl::sendStart(const Peer& p) {
    Writer w;
    header(w, Packet::Start);
    const u32 count = p.late ? p.snapshotCount : playerCount;
    w.put(p.playerId);
    w.put(static_cast<u8>(count));
    w.put(static_cast<u8>(inputDelay));
    w.put(seed);
    w.put(matchData);
    w.put(matchIndex);
    for (u32 i = 0; i < count; ++i) {
        w.put(static_cast<u8>(loadouts[i].size()));
        w.bytes(loadouts[i].data(), static_cast<u32>(loadouts[i].size()));
    }
    w.put(static_cast<u8>(p.late ? 1 : 0));
    if (p.late) { // late join: snapshot tick/size, connections at that tick
        w.put(p.snapshotTick);
        w.put(p.snapshotRaw);
        w.put(static_cast<u32>(p.snapshot->size()));
        w.put(p.snapshotConnected);
    }
    send(p.address, w);
}

void LockstepSession::Impl::sendBundle(Peer& p) {
    Writer w;
    header(w, Packet::Bundle);
    w.put(matchByte());
    w.put(p.inputNext);
    w.put(p.echoTime);
    w.put(static_cast<u8>(desynced ? 1 : 0));
    w.put(desyncTick);
    w.put(p.commandNext);
    w.put(toMs(now));
    w.put(static_cast<u8>(waitMask));
    w.put(static_cast<u8>(width));
    for (u32 player = 0; player < width; ++player) w.put(static_cast<u16>(std::min<u32>(playerPing[player], 0xFFFF)));
    const u32 first = p.bundleNext;
    const u32 perTick = width * kInputBytes + 2; // + command byte count
    const u32 available = finalNext > first ? std::min(finalNext - first, kMaxTicksPerPacket) : 0;
    u32 count = 0, bytes = w.size + 4 + 1;
    while (count < available) { // ticks with commands are large, so only as many as fit in the packet
        const TickInputs* in = finalized(first + count);
        if (!in || bytes + perTick + in->commandBytes > kMaxPacket) break;
        bytes += perTick + in->commandBytes;
        ++count;
    }
    w.put(first);
    w.put(static_cast<u8>(count));
    for (u32 i = 0; i < count; ++i) {
        const TickInputs& in = *finalized(first + i);
        for (u32 player = 0; player < width; ++player) w.bytes(in.players[player].bytes, kInputBytes);
        w.put(in.commandBytes);
        w.bytes(in.commands, in.commandBytes);
    }
    send(p.address, w);
    p.lastSend = now;
}

void LockstepSession::Impl::sendChatRelay(Peer& p) {
    Writer w;
    header(w, Packet::ChatRelay);
    w.put(p.chatNext);
    const u32 first = std::max(p.relayNext, relayLog.empty() ? relayEnd : relayLog.front().index);
    w.put(first);
    const u32 countAt = w.size;
    w.put(static_cast<u8>(0));
    u8 count = 0;
    for (const RelayChat& c : relayLog) {
        if (c.index < first) continue;
        if (w.size + 3 + c.name.size() + c.text.size() > kMaxPacket || count == 255) break;
        w.put(c.player);
        w.text(c.name);
        w.text(c.text);
        ++count;
    }
    w.data[countAt] = count;
    send(p.address, w);
    p.lastChatSend = now;
    p.chatAckDirty = false;
}

void LockstepSession::Impl::relayChat(u8 player, const std::string& name, const std::string& text) {
    RelayChat c;
    c.index = relayEnd++;
    c.player = player;
    c.name = name;
    c.text = text;
    relayLog.push_back(std::move(c));
    addChat(player, name, text);
    // Lines acknowledged by everyone are dropped (if it backs up too much, oldest first)
    u32 low = relayEnd;
    for (const Peer& p : peers) low = std::min(low, p.relayNext);
    while (!relayLog.empty() && (relayLog.front().index < low || relayLog.size() > kMaxRelayLog)) relayLog.pop_front();
}

void LockstepSession::Impl::hostChat() {
    for (Peer& p : peers) {
        const bool unsent = p.relayNext < relayEnd;
        if ((unsent || p.chatAckDirty) && now - p.lastChatSend >= kChatResendInterval) sendChatRelay(p);
    }
}

Peer* LockstepSession::Impl::acceptLate(const Address& from, u64 token, const std::string& name, const std::vector<u8>& loadout) {
    // The same person from a new address (network changed, or quit without announcing and restarted): treated as the old connection disconnecting.
    // Same token, or same name with a quiet old connection
    for (size_t i = 0; i < peers.size(); ++i)
        if ((token != 0 && peers[i].token == token) ||
            (!name.empty() && peers[i].name == name && now - peers[i].lastRecv > kStaleConnection)) {
            dropPeer(i, "reconnected");
            break;
        }
    size_t found = departed.size();
    for (size_t i = 0; i < departed.size() && found == departed.size(); ++i)
        if (token != 0 && departed[i].token == token) found = i;
    for (size_t i = 0; i < departed.size() && found == departed.size(); ++i)
        if (!name.empty() && departed[i].name == name) found = i;
    u8 id = 0;
    if (found < departed.size()) {
        id = departed[found].playerId;
        departed.erase(departed.begin() + static_cast<std::ptrdiff_t>(found));
    } else {
        if (hostSlots() + peers.size() + departed.size() >= maxPlayers) {
            sendReject(from, Reject::Full);
            return nullptr;
        }
        id = freePlayerId();
    }
    const bool rejoin = id < playerCount;
    Peer p;
    p.address = from;
    p.playerId = id;
    p.lastRecv = now;
    p.relayNext = relayEnd;
    p.token = token;
    p.name = name;
    p.loadout = loadout;
    p.late = true;
    peers.push_back(std::move(p));
    std::sort(peers.begin(), peers.end(), [](const Peer& a, const Peer& b) { return a.playerId < b.playerId; });
    width = std::max(width, id + 1u);
    queuePresence(id, true, loadout);
    snapshotWanted = true;
    MEALKIT_INFO("Player %u %s the match from %s (tick %u)", id, rejoin ? "rejoined" : "joined", from.toString().c_str(),
                 executedNext);
    return findPeer(from);
}

void LockstepSession::Impl::sendSnapshot(Peer& p) {
    const std::vector<u8>& data = *p.snapshot;
    const u32 size = static_cast<u32>(data.size());
    if (p.snapshotAcked >= size) return;
    if (now - p.snapshotProgress > kSnapshotResend) {
        p.snapshotSent = p.snapshotAcked;
        p.snapshotProgress = now;
    }
    while (p.snapshotSent < size && p.snapshotSent - p.snapshotAcked < kSnapshotWindow) {
        const u32 n = std::min(kSnapshotChunk, size - p.snapshotSent);
        Writer w;
        header(w, Packet::Snapshot);
        w.put(matchByte());
        w.put(p.snapshotSent);
        w.put(static_cast<u16>(n));
        w.bytes(data.data() + p.snapshotSent, n);
        send(p.address, w);
        p.snapshotSent += n;
    }
}

void LockstepSession::Impl::hostReceive(const Address& from, Reader& r, Packet type) {
    Peer* peer = findPeer(from);
    if (peer) peer->lastRecv = now;
    if (!peer && type != Packet::ConnectRequest && type != Packet::Disconnect && isKicked(from, 0, 0)) { // it missed the notice
        sendReject(from, Reject::Kicked);
        return;
    }

    switch (type) {
    case Packet::ConnectRequest: {
        const u64 build = r.get<u64>();
        const std::string group = r.text(32);
        const std::string version = r.text(64);
        const u64 content = r.get<u64>();
        u64 parts[static_cast<u32>(ContentPart::Count)] = {};
        for (u64& part : parts) part = r.get<u64>();
        const u8 loadoutSize = r.get<u8>();
        std::vector<u8> loadout(std::min<u32>(loadoutSize, kMaxLoadoutBytes));
        r.bytes(loadout.data(), static_cast<u32>(loadout.size()));
        const u8 flags = r.get<u8>();
        std::string name = r.text(kMaxNameBytes);
        const u32 hostEcho = r.get<u32>();
        const u64 token = r.get<u64>();
        const std::string platform = r.text(16);
        const bool peerCrossplay = r.get<u8>() != 0;
        if (!r.ok) return;
        const u64 install = r.remaining() >= sizeof(u64) ? r.get<u64>() : 0; // an older game sends none: it still hears why it can't join
        if (!peer && isKicked(from, token, install)) {
            sendReject(from, Reject::Kicked);
            return;
        }
        // Must be the same simulation: determinism group (compiler/CPU) → simulation version (game version + simulation source) → game data
        const bool sameGroup = sameSimulationGroup(group, platform);
        if (!sameGroup || build != mySimVersion()) {
            if (!acceptOtherBuilds) {
                sendReject(from, !sameGroup ? Reject::Platform : Reject::Version);
                return;
            }
            if (!peer) MEALKIT_WARN("Accepting a peer with a different build (%s %s, test option)", group.c_str(), version.c_str());
        }
        if (content != contentHash) {
            u32 mask = 0;
            for (u32 i = 0; i < static_cast<u32>(ContentPart::Count); ++i)
                if (parts[i] != contentParts[i]) mask |= 1u << i;
            sendReject(from, Reject::Content, mask);
            return;
        }
        if (platform != platformName() && (!crossplay || !peerCrossplay)) {
            sendReject(from, Reject::Crossplay);
            return;
        }
        if (!peer && sameInputOnly && inputOf(flags) != localInput) { // new joiners only: switching devices in the room doesn't kick
            sendReject(from, Reject::Input);
            return;
        }
        if (!peer && state == SessionState::Running) {
            peer = acceptLate(from, token, name, loadout);
            if (!peer) return;
            peer->input = inputOf(flags);
        }
        if (!peer) {
            if (state != SessionState::Lobby) {
                sendReject(from, Reject::InProgress);
                return;
            }
            if (hostSlots() + peers.size() >= maxPlayers) {
                sendReject(from, Reject::Full);
                return;
            }
            Peer p;
            p.address = from;
            p.playerId = lobbyPlayerId(token);
            p.lastRecv = now;
            p.relayNext = relayEnd; // chat from before joining isn't sent
            p.token = token;
            peers.push_back(p);
            std::sort(peers.begin(), peers.end(), [](const Peer& a, const Peer& b) { return a.playerId < b.playerId; });
            peer = findPeer(from);
            MEALKIT_INFO("Player joined from %s (%zu/%u)", from.toString().c_str(), peers.size() + hostSlots(), maxPlayers);
        }
        peer->install = install;
        rttSample(*peer, hostEcho);
        if (state == SessionState::Lobby) { // new values every lobby signal
            peer->loadout = std::move(loadout);
            peer->name = std::move(name);
            peer->ready = (flags & kMemberReady) != 0;
            peer->input = inputOf(flags);
        }
        sendAccept(*peer);
        break;
    }
    case Packet::Input: {
        if (!peer || state != SessionState::Running) return;
        if (r.get<u8>() != matchByte()) return; // late packet from the previous match
        peer->started = true;
        const u32 bundleNext = r.get<u32>();
        const u32 echo = r.get<u32>();
        const u32 hashTick = r.get<u32>();
        const u64 hash = r.get<u64>();
        const u32 hostEcho = r.get<u32>();
        const u32 first = r.get<u32>();
        const u8 count = r.get<u8>();
        if (!r.ok) return;
        rttSample(*peer, hostEcho);
        if (!peer->heard) peer->bundleNext = std::min(bundleNext, finalNext); // first time after host migration: send from the end this peer has
        peer->heard = true;
        peer->clientFinal = bundleNext;
        if (requiredFrom[peer->playerId] == kNoTick && count > 0) { // late join/reconnect: wait from the first input sent after catching up
            requiredFrom[peer->playerId] = std::max(first, finalNext);
            peer->inputNext = requiredFrom[peer->playerId];
            MEALKIT_INFO("Player %u is caught up: inputs from tick %u", peer->playerId, peer->inputNext);
            lastSuccession = -1.0; // can take over from now: send the list right away
        }

        peer->bundleNext = std::max(peer->bundleNext, std::min(bundleNext, finalNext));
        peer->echoTime = echo;
        const u32 bit = 1u << peer->playerId;
        for (u32 i = 0; i < count; ++i) {
            PlayerInput input;
            r.bytes(input.bytes, kInputBytes);
            if (!r.ok) break;
            const u32 t = first + i;
            if (t < peer->inputNext || !inWindow(t)) continue;
            Slot& s = claim(t);
            if (!(s.mask & bit)) {
                s.inputs.players[peer->playerId] = input;
                s.mask |= bit;
            }
        }
        for (;;) {
            const Slot& s = slot(peer->inputNext);
            if (s.tick != peer->inputNext || !(s.mask & bit)) break;
            ++peer->inputNext;
        }
        const u32 commandFirst = r.get<u32>();
        const u8 commandCount = r.get<u8>();
        if (r.ok && peer->commandNext == kUnknownSeq) peer->commandNext = commandFirst; // first time after host migration
        for (u32 i = 0; r.ok && i < commandCount; ++i) {
            Command c;
            c.size = r.get<u8>();
            if (c.size == 0 || c.size > kMaxCommandBytes) break;
            r.bytes(c.data, c.size);
            if (!r.ok) break;
            const u32 seq = commandFirst + i;
            if (seq < peer->commandNext) continue; // already received (re-sent)
            if (seq > peer->commandNext || pendingCommands.size() >= kMaxPendingCommands) break;
            c.player = peer->playerId;
            pendingCommands.push_back(c);
            ++peer->commandNext;
        }
        if (hashTick != kNoTick) {
            peer->reported[hashTick % kTickWindow] = {hashTick, hash};
            const HashEntry& own = hashes[hashTick % kTickWindow];
            if (own.tick == hashTick && own.hash != hash) flagDesync(hashTick, peer->playerId, own.hash, hash);
        }
        if (finalize()) sendPending = true;
        break;
    }
    case Packet::Voice:
        voiceReceive(from, r, true);
        break;
    case Packet::Chat: {
        if (!peer) return;
        const u32 relayAck = r.get<u32>();
        const u32 firstSeq = r.get<u32>();
        const u8 count = r.get<u8>();
        if (!r.ok) return;
        peer->relayNext = std::max(peer->relayNext, std::min(relayAck, relayEnd));
        if (peer->chatNext == kUnknownSeq) peer->chatNext = firstSeq; // first time after host migration
        for (u32 i = 0; i < count; ++i) {
            const std::string text = r.text(kMaxChatBytes);
            if (!r.ok) break;
            const u32 seq = firstSeq + i;
            if (seq < peer->chatNext) continue; // already received
            if (seq > peer->chatNext) break;
            ++peer->chatNext;
            peer->chatAckDirty = true;
            if (!text.empty()) relayChat(peer->playerId, displayName(peer->name, peer->playerId), text);
        }
        break;
    }
    case Packet::TickFill: { // host migration: ticks the old host confirmed but I didn't receive
        if (!peer || state != SessionState::Running || r.get<u8>() != matchByte()) return;
        const u32 first = r.get<u32>();
        const u8 count = r.get<u8>();
        for (u32 i = 0; r.ok && i < count; ++i) {
            TickInputs in{};
            for (u32 player = 0; player < kMaxPlayers; ++player) r.bytes(in.players[player].bytes, kInputBytes);
            in.commandBytes = r.get<u16>();
            if (in.commandBytes > kCommandBytesPerTick) break;
            r.bytes(in.commands, in.commandBytes);
            if (!r.ok) break;
            const u32 t = first + i;
            if (t < finalNext || !inWindow(t)) continue;
            Slot& s = claim(t);
            s.inputs = in; // what the old host decided is correct (my own input I filled in is the same value)
            s.mask = ~0u;
            s.complete = true;
        }
        lastTickRequest = -1.0;
        if (finalize()) sendPending = true;
        break;
    }
    case Packet::SnapshotAck: {
        const u32 received = r.get<u32>();
        if (!peer || !r.ok || !peer->snapshot) return;
        const u32 acked = std::min(received, static_cast<u32>(peer->snapshot->size()));
        if (acked > peer->snapshotAcked) {
            peer->snapshotAcked = acked;
            peer->snapshotSent = std::max(peer->snapshotSent, acked);
            peer->snapshotProgress = now;
        }
        break;
    }
    case Packet::Disconnect: {
        if (!peer) return;
        if (state == SessionState::Running) {
            dropPeer(static_cast<size_t>(peer - peers.data()), "left");
        } else {
            MEALKIT_INFO("Player left the lobby (%s)", from.toString().c_str());
            peers.erase(peers.begin() + (peer - peers.data()));
        }
        break;
    }
    default: break;
    }
}

void LockstepSession::Impl::sendSuccession() {
    Writer w;
    header(w, Packet::Succession);
    const u32 countAt = w.size;
    w.put(static_cast<u8>(0));
    u8 count = 0;
    auto entry = [&](u8 player, bool isConnected, u64 token, const std::string& name, const Address& a) {
        if (w.size + 1 + 1 + 8 + 1 + name.size() + 4 + 2 + 8 > kMaxPacket) return;
        w.put(player);
        w.put(static_cast<u8>(isConnected ? 1 : 0));
        w.put(token);
        w.text(name);
        w.put(a.ip);
        w.put(a.port);
        w.put(a.userId);
        ++count;
    };
    entry(localPlayer, true, localToken, localName, Address{});
    if (!dedicated) { // nobody takes over a dedicated server: a list of only the host leaves clients with no successor (the match ends)
        for (const Peer& p : peers) entry(p.playerId, !joining(p), p.token, p.name, p.address);
        for (const Departed& d : departed) entry(d.playerId, false, d.token, d.name, Address{});
    }
    w.data[countAt] = count;
    for (const Peer& p : peers) send(p.address, w);
    lastSuccession = now;
}

void LockstepSession::Impl::hostUpdate() {
    rebuildMembers();
    if (!peers.empty() && now - lastSuccession >= kSuccessionInterval) sendSuccession();
    if (state == SessionState::Lobby) {
        bool sentLobby = false;
        for (size_t i = 0; i < peers.size();) {
            if (now - peers[i].lastRecv > kTimeout) {
                MEALKIT_INFO("Lobby: %s timed out", peers[i].address.toString().c_str());
                peers.erase(peers.begin() + static_cast<std::ptrdiff_t>(i));
                continue;
            }
            if (now - peers[i].lastControlSend >= kLobbyInterval) {
                sendLobby(peers[i]);
                peers[i].lastControlSend = now;
                sentLobby = true;
            }
            ++i;
        }
        if (sentLobby && !members.empty()) memberCursor = (memberCursor + 1) % static_cast<u32>(members.size());
        hostChat();
        return;
    }
    if (state != SessionState::Running) return;
    requestTicks();
    if (holding()) lastFinalize = now; // while waiting, it isn't reported as a stall
    else if (finalize()) sendPending = true;
    adjustDelay();
    playerPing[localPlayer] = 0;
    for (const Peer& p : peers)
        if (p.playerId < kMaxPlayers) playerPing[p.playerId] = static_cast<u32>(p.rttMs + 0.5f);
    waitMask = 0;
    if (now - lastFinalize > kStallReport) { // confirmation stalled: players whose input for this tick hasn't arrived
        const Slot& s = slot(finalNext);
        waitMask = needMask(finalNext) & ~(s.tick == finalNext ? s.mask : 0u);
    }
    for (size_t i = 0; i < peers.size();) {
        if (now - peers[i].lastRecv > kTimeout) dropPeer(i, "timed out");
        else ++i;
    }
    bool logNeeded = false;
    for (Peer& p : peers) {
        if (p.late && !p.started) { // late join: once the snapshot is ready, start packet and snapshot chunks
            if (p.snapshot) {
                if (now - p.lastControlSend >= kStartResendInterval) {
                    sendStart(p);
                    p.lastControlSend = now;
                }
                sendSnapshot(p);
            }
            logNeeded = true;
            continue;
        }
        if (p.catchUp && finalNext - p.bundleNext < kTickWindow / 2) p.catchUp = false; // now within the ring buffer
        logNeeded = logNeeded || p.catchUp;
        if (!p.started && now - p.lastControlSend >= kStartResendInterval) {
            sendStart(p);
            p.lastControlSend = now;
        } else if (p.started && now - p.lastControlSend >= kLobbyInterval) { // roster during the match (so people who started before a lobby signal know names too)
            sendLobby(p, Packet::Roster);
            p.lastControlSend = now;
        }
        if (sendPending || now - p.lastSend >= kKeepAliveInterval) sendBundle(p);
    }
    trimJoinLog(logNeeded);
    sendPending = false;
    hostChat();
}

void LockstepSession::Impl::trimJoinLog(bool needed) {
    if (!needed) {
        joinLog.clear();
        joinLogging = false;
        return;
    }
    u32 low = finalNext;
    for (const Peer& p : peers)
        if ((p.late && !p.started && p.snapshot) || p.catchUp) low = std::min(low, p.bundleNext);
    while (!joinLog.empty() && joinLogBase < low) {
        joinLog.pop_front();
        ++joinLogBase;
    }
}

} // namespace mealkit::net
