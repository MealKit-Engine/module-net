// LockstepSession::Impl, part of module-net Lockstep (LockstepImpl.h). Host side: lobby, accepting and rejecting peers, bundles, chat relay, late join snapshots.
#include "LockstepImpl.h"

namespace mealkit::net {

u8 LockstepSession::Impl::freePlayerId() const {
    for (u8 id = 0; id < kMaxPlayers; ++id) {
        bool used = (seatMask() & (1u << id)) != 0;
        for (const Departed& d : departed) used = used || d.playerId == id;
        if (!used) return id;
    }
    return 0;
}

u32 LockstepSession::Impl::localSeats() const {
    u32 count = 1;
    for (const Guest& g : guests) count += g.player < kMaxPlayers;
    return count;
}

u32 LockstepSession::Impl::localMask() const {
    u32 mask = 1u << localPlayer;
    for (const Guest& g : guests)
        if (g.player < kMaxPlayers) mask |= 1u << g.player;
    return mask;
}

u32 LockstepSession::Impl::seatMask() const {
    u32 mask = localMask();
    for (const Peer& p : peers) mask |= p.mask();
    return mask;
}

u32 LockstepSession::Impl::seatCount() const {
    u32 count = dedicated ? 0u : localSeats();
    for (const Peer& p : peers) count += 1u + static_cast<u32>(p.guests.size());
    return count;
}

bool LockstepSession::Impl::seatGuests(Peer& p, const std::vector<Guest>& wanted) {
    bool changed = false;
    if (p.guests.size() > wanted.size()) {
        p.guests.resize(wanted.size());
        changed = true;
    }
    for (size_t i = 0; i < wanted.size(); ++i) {
        if (i >= p.guests.size()) {
            if (seatCount() >= maxPlayers) break;
            Guest g;
            g.player = lobbyPlayerId(p.token, static_cast<u8>(i + 1));
            p.guests.push_back(std::move(g));
            changed = true;
        }
        p.guests[i].name = wanted[i].name;
        p.guests[i].loadout = wanted[i].loadout;
    }
    return changed;
}

void LockstepSession::Impl::seatOwnGuests() {
    if (dedicated) guests.clear();
    for (Guest& g : guests) {
        if (g.player < kMaxPlayers) continue;
        if (seatCount() >= maxPlayers) break;
        g.player = lobbyPlayerId(0);
    }
}

void LockstepSession::Impl::writeGuestSeats(Writer& w, const Peer& p) const {
    w.put(static_cast<u8>(p.guests.size()));
    for (const Guest& g : p.guests) w.put(g.player);
}

void LockstepSession::Impl::readGuestSeats(Reader& r) {
    const u32 count = r.remaining() > 0 ? r.get<u8>() : 0u;
    for (u32 i = 0; i < std::max(count, static_cast<u32>(guests.size())); ++i) {
        const u8 player = i < count ? r.get<u8>() : session::kNoPlayer;
        if (i < guests.size()) guests[i].player = r.ok && player < kMaxPlayers ? player : session::kNoPlayer;
    }
}

u8 LockstepSession::Impl::lobbyPlayerId(u64 token, u8 guest) {
    auto used = [&](u8 id) { return (seatMask() & (1u << id)) != 0; };
    for (size_t i = 0; i < departed.size(); ++i) {
        const u8 id = departed[i].playerId;
        if (token == 0 || departed[i].token != token || departed[i].guest != guest || used(id)) continue;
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
        self.owner = localPlayer;
        self.person = personOf(userId, installId);
        const u64 person = self.person;
        members.push_back(std::move(self));
        for (size_t i = 0; i < guests.size(); ++i) {
            if (guests[i].player >= kMaxPlayers) continue;
            LobbyMember entry;
            entry.player = guests[i].player;
            entry.name = displayName(session::guestName(guests[i].name, localName, static_cast<u32>(i + 1)), entry.player);
            entry.ready = entry.guest = true;
            entry.input = InputKind::Gamepad;
            entry.loadout = guestLoadout(guests[i]);
            entry.owner = localPlayer;
            entry.person = person;
            members.push_back(std::move(entry));
        }
    }
    for (const Peer& p : peers) {
        LobbyMember entry;
        entry.player = p.playerId;
        entry.name = displayName(p.name, p.playerId);
        entry.ready = p.ready;
        entry.input = p.input;
        entry.pingMs = static_cast<u32>(p.rttMs + 0.5f);
        entry.loadout = p.loadout;
        entry.owner = p.playerId;
        entry.person = p.person;
        const u32 ping = entry.pingMs;
        members.push_back(std::move(entry));
        for (const Guest& g : p.guests) {
            LobbyMember guest;
            guest.player = g.player;
            guest.name = displayName(g.name, g.player);
            guest.ready = p.ready;
            guest.input = InputKind::Gamepad;
            guest.pingMs = ping;
            guest.loadout = g.loadout;
            guest.guest = true;
            guest.owner = p.playerId;
            guest.person = p.person;
            members.push_back(std::move(guest));
        }
    }
    std::sort(members.begin(), members.end(), [](const LobbyMember& a, const LobbyMember& b) { return a.player < b.player; });
}

void LockstepSession::Impl::sendAccept(const Peer& p) {
    Writer w;
    header(w, Packet::ConnectAccept);
    w.put(p.playerId);
    w.put(static_cast<u8>(maxPlayers));
    w.put(static_cast<u8>(state == SessionState::Running ? 1 : 0)); // mid-match: don't go to the lobby, wait for the snapshot
    writeGuestSeats(w, p);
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
    std::vector<u8> owners;   // of the guests written
    std::vector<u64> persons; // of everyone written
    for (u32 k = 0; k < members.size(); ++k) {
        const LobbyMember& entry = members[(memberCursor + k) % members.size()];
        const u32 need = 6 + static_cast<u32>(entry.name.size()) + static_cast<u32>(entry.loadout.size()) + 1 + static_cast<u32>(sizeof(u64));
        if (w.size + need + owners.size() + persons.size() * sizeof(u64) + (entry.guest ? 1 : 0) > kMaxPacket) break;
        w.put(entry.player);
        w.put(static_cast<u16>(std::min<u32>(entry.pingMs, 0xFFFF)));
        w.put(static_cast<u8>((entry.ready ? kMemberReady : 0) | (entry.host ? kMemberHost : 0) | (seated ? kMemberSeated : 0) | (entry.guest ? kMemberGuest : 0) | inputBits(entry.input)));
        w.text(entry.name);
        w.put(static_cast<u8>(entry.loadout.size()));
        w.bytes(entry.loadout.data(), static_cast<u32>(entry.loadout.size()));
        if (entry.guest) owners.push_back(entry.owner);
        persons.push_back(entry.person);
        ++written;
    }
    w.data[countAt] = written;
    w.bytes(owners.data(), static_cast<u32>(owners.size()));
    for (const u64 person : persons) w.put(person);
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
    writeGuestSeats(w, p);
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

Peer* LockstepSession::Impl::acceptLate(const Address& from, u64 token, u64 install, const std::string& name, const std::vector<u8>& loadout, const std::vector<Guest>& wanted) {
    // The same person from a new address (network changed, or quit without announcing and restarted): treated as the old connection disconnecting.
    // Same token, or same name with a quiet old connection. A name is no secret, so it only counts from the same install
    const auto sameInstall = [&](u64 known) { return known == 0 || known == install; };
    for (size_t i = 0; i < peers.size(); ++i)
        if ((token != 0 && peers[i].token == token) ||
            (!name.empty() && peers[i].name == name && sameInstall(peers[i].install) && now - peers[i].lastRecv > kStaleConnection)) {
            dropPeer(i, "reconnected");
            break;
        }
    size_t found = departed.size();
    for (size_t i = 0; i < departed.size() && found == departed.size(); ++i)
        if (token != 0 && departed[i].token == token && departed[i].guest == 0) found = i;
    for (size_t i = 0; i < departed.size() && found == departed.size(); ++i)
        if (!name.empty() && departed[i].name == name && departed[i].guest == 0 && sameInstall(departed[i].install)) found = i;
    u8 id = 0;
    u64 seatToken = token; // what their guests' places are kept under
    if (found < departed.size()) {
        id = departed[found].playerId;
        seatToken = departed[found].token;
        departed.erase(departed.begin() + static_cast<std::ptrdiff_t>(found));
    } else {
        if (seatCount() + departed.size() + wanted.size() >= maxPlayers) {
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
    width = std::max(width, id + 1u);
    queuePresence(id, true, loadout);
    for (size_t i = 0; i < wanted.size(); ++i) { // the others on their PC: the places they had, else empty ones
        const auto kept = std::find_if(departed.begin(), departed.end(),
                                       [&](const Departed& d) { return seatToken != 0 && d.token == seatToken && d.guest == i + 1; });
        Guest g = wanted[i];
        if (kept != departed.end()) {
            g.player = kept->playerId;
            departed.erase(kept);
        } else if (seatCount() + departed.size() < maxPlayers) {
            g.player = freePlayerId();
        } else {
            break;
        }
        width = std::max(width, g.player + 1u);
        queuePresence(g.player, true, g.loadout);
        peers.back().guests.push_back(std::move(g));
    }
    sortPeers();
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
    if (!peer && (type == Packet::Bundle || type == Packet::Lobby || type == Packet::Roster || type == Packet::Succession)) { // the host before me, back from the background
        sendMoved(from);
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
        const u64 token = seatKey(r.get<u64>());
        const std::string platform = r.text(16);
        const bool peerCrossplay = r.get<u8>() != 0;
        if (!r.ok) return;
        const u64 install = r.remaining() >= sizeof(u64) ? r.get<u64>() : 0; // an older game sends none: it still hears why it can't join
        std::vector<Guest> wanted(r.remaining() > 0 ? std::min<u32>(r.get<u8>(), session::kMaxLocalPlayers - 1) : 0u); // the others on that PC
        for (Guest& g : wanted) {
            g.name = r.text(kMaxNameBytes);
            g.loadout.resize(std::min<u32>(r.get<u8>(), kMaxLoadoutBytes));
            r.bytes(g.loadout.data(), static_cast<u32>(g.loadout.size()));
        }
        const u8 rejoin = r.remaining() > 0 ? r.get<u8>() : u8{0};
        if (!r.ok) return;
        // Was away and starts over, but I still have the old connection: as if it had left before
        if (peer && state == SessionState::Running && static_cast<i8>(static_cast<u8>(rejoin - peer->rejoins)) > 0) {
            dropPeer(static_cast<size_t>(peer - peers.data()), "comes in again");
            peer = nullptr;
        }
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
        if (!peer && sameInputOnly && (inputOf(flags) != localInput || (!wanted.empty() && localInput != InputKind::Gamepad))) { // new joiners only: switching devices in the room doesn't kick
            sendReject(from, Reject::Input);
            return;
        }
        if (!peer && state == SessionState::Running) {
            peer = acceptLate(from, token, install, name, loadout, wanted);
            if (!peer) return;
            peer->input = inputOf(flags);
        }
        if (!peer) {
            if (state != SessionState::Lobby) {
                sendReject(from, Reject::InProgress);
                return;
            }
            if (seatCount() + wanted.size() >= maxPlayers) {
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
            seatGuests(peers.back(), wanted);
            sortPeers();
            peer = findPeer(from);
            MEALKIT_INFO("Player joined from %s (%u/%u)", from.toString().c_str(), seatCount(), maxPlayers);
        }
        peer->install = install;
        peer->rejoins = rejoin;
        peer->person = personOf(from.userId, install);
        rttSample(*peer, hostEcho);
        if (state == SessionState::Lobby) { // new values every lobby signal
            peer->loadout = std::move(loadout);
            peer->name = std::move(name);
            peer->ready = (flags & kMemberReady) != 0;
            peer->input = inputOf(flags);
            seatGuests(*peer, wanted);
        }
        sendAccept(*peer);
        break;
    }
    case Packet::Input: {
        if (!peer) { // was away for longer than the match waited
            r.get<u8>();
            r.get<u32>();
            const u32 echo = r.get<u32>();
            if (r.ok && (state == SessionState::Running || state == SessionState::Lobby)) sendDropped(from, echo);
            return;
        }
        if (state != SessionState::Running) return;
        if (r.get<u8>() != matchByte()) return; // late packet from the previous match
        peer->started = true;
        const u32 bundleNext = r.get<u32>();
        const u32 echo = r.get<u32>();
        if (r.ok) heardFrom(*peer, echo);
        const u32 hashTick = r.get<u32>();
        const u64 hash = r.get<u64>();
        const u32 hostEcho = r.get<u32>();
        const u32 first = r.get<u32>();
        const u8 count = r.get<u8>();
        if (!r.ok) return;
        // A client is never far past the confirmed end (the tick window): anything else is damaged, and would end the wait for it
        if (static_cast<u64>(first) > static_cast<u64>(finalNext) + kTickWindow) return;
        rttSample(*peer, hostEcho);
        if (!peer->heard) peer->bundleNext = std::min(bundleNext, finalNext); // first time after host migration: send from the end this peer has
        peer->heard = true;
        peer->clientFinal = bundleNext;
        // Everything is read before any of it counts: the guests' inputs and the commands' senders come last in the packet
        PlayerInput received[kMaxTicksPerPacket][session::kMaxLocalPlayers] = {};
        if (count > kMaxTicksPerPacket) return;
        for (u32 i = 0; i < count; ++i) r.bytes(received[i][0].bytes, kInputBytes);
        const u32 commandFirst = r.get<u32>();
        const u8 commandCount = r.get<u8>();
        std::vector<Command> commands;
        for (u32 i = 0; r.ok && i < commandCount; ++i) {
            Command c;
            c.size = r.get<u8>();
            if (c.size == 0 || c.size > kMaxCommandBytes) return;
            r.bytes(c.data, c.size);
            commands.push_back(c);
        }
        const u32 guestCount = r.remaining() > 0 ? r.get<u8>() : 0u;
        if (!r.ok || guestCount != peer->guests.size()) return; // a tick is only taken with the input of everyone on that PC
        for (u32 i = 0; i < count; ++i)
            for (u32 g = 0; g < guestCount; ++g) r.bytes(received[i][g + 1].bytes, kInputBytes);
        for (Command& c : commands) {
            const u32 sender = guestCount > 0 ? r.get<u8>() : 0u;
            c.player = sender == 0 || sender > guestCount ? peer->playerId : peer->guests[sender - 1].player;
        }
        if (!r.ok) return;
        const u32 mask = peer->mask();
        auto seat = [&](u32 index) { return index == 0 ? peer->playerId : peer->guests[index - 1].player; };

        if (requiredFrom[peer->playerId] == kNoTick && count > 0) { // late join/reconnect: wait from the first input sent after catching up
            peer->inputNext = std::max(first, finalNext);
            for (u32 g = 0; g <= guestCount; ++g) requiredFrom[seat(g)] = peer->inputNext;
            MEALKIT_INFO("Player %u is caught up: inputs from tick %u", peer->playerId, peer->inputNext);
            lastSuccession = -1.0; // can take over from now: send the list right away
        }

        peer->bundleNext = std::max(peer->bundleNext, std::min(bundleNext, finalNext));
        peer->echoTime = echo;
        for (u32 i = 0; i < count; ++i) {
            const u32 t = first + i;
            if (t < peer->inputNext || !inWindow(t)) continue;
            Slot& s = claim(t);
            if ((s.mask & mask) == mask) continue;
            for (u32 g = 0; g <= guestCount; ++g) s.inputs.players[seat(g)] = received[i][g];
            s.mask |= mask;
        }
        for (;;) {
            const Slot& s = slot(peer->inputNext);
            if (s.tick != peer->inputNext || (s.mask & mask) != mask) break;
            ++peer->inputNext;
        }
        if (peer->commandNext == kUnknownSeq) peer->commandNext = commandFirst; // first time after host migration
        for (u32 i = 0; i < commands.size(); ++i) {
            const u32 seq = commandFirst + i;
            if (seq < peer->commandNext) continue; // already received (re-sent)
            if (seq > peer->commandNext || pendingCommands.size() >= kMaxPendingCommands) break;
            // The engine's own commands (input delay, who is connected) are only the host's: from a client they are dropped
            if (!isEngineCommand(commands[i])) pendingCommands.push_back(commands[i]);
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
            // As many as an honest client can have waiting, then one per kChatInterval: the rest are taken and dropped
            peer->chatCredit = std::min<f64>(kMaxOutChat, peer->chatCredit + (now - peer->chatCreditAt) / kChatInterval);
            peer->chatCreditAt = now;
            if (peer->chatCredit < 1.0) continue;
            peer->chatCredit -= 1.0;
            if (!text.empty()) relayChat(peer->playerId, displayName(peer->name, peer->playerId), text);
        }
        break;
    }
    case Packet::TickFill: { // host migration: ticks the old host confirmed but I didn't receive
        // Only while a new host waits for them: a client decides nobody else's inputs
        if (!peer || state != SessionState::Running || migrateHold == 0.0 || now >= migrateHold || r.get<u8>() != matchByte()) return;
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
    case Packet::Away:
        if (peer) awayReceive(*peer, r);
        break;
    case Packet::Moved: { // only a host that was away believes it: anyone in the room can say so
        const u8 player = r.get<u8>();
        if (!r.ok || !peer || absentUntil == 0.0) return;
        Address to = from;
        for (const Peer& p : peers)
            if (p.playerId == player) to = p.address;
        MEALKIT_WARN("Player %u is the host since I was away: coming in again", player);
        wantRejoin(to);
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
    auto entry = [&](u8 player, bool isConnected, u64 token, const std::string& name, const Address& a, u32 guest) {
        if (w.size + 1 + 1 + 8 + 1 + name.size() + 4 + 2 + 8 > kMaxPacket) return;
        w.put(player);
        w.put(static_cast<u8>((isConnected ? 1u : 0u) | (guest << 1)));
        w.put(token);
        w.text(name);
        w.put(a.ip);
        w.put(a.port);
        w.put(a.userId);
        ++count;
    };
    const u64 mine = seatKey(localToken);
    entry(localPlayer, true, mine, localName, Address{}, 0);
    if (!dedicated) { // nobody takes over a dedicated server: a list of only the host leaves clients with no successor (the match ends)
        for (const Peer& p : peers) entry(p.playerId, !joining(p), p.token, p.name, p.address, 0);
        for (const Departed& d : departed)
            if (d.guest == 0) entry(d.playerId, false, d.token, d.name, Address{}, 0);
        // Guests after all first players
        for (u32 i = 0; i < guests.size(); ++i)
            if (guests[i].player < kMaxPlayers) entry(guests[i].player, true, mine, guests[i].name, Address{}, i + 1);
        for (const Peer& p : peers)
            for (u32 i = 0; i < p.guests.size(); ++i) entry(p.guests[i].player, !joining(p), p.token, p.guests[i].name, p.address, i + 1);
        for (const Departed& d : departed)
            if (d.guest != 0) entry(d.playerId, false, d.token, d.name, Address{}, d.guest);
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
    for (u32 i = 0; i < localSeats(); ++i) playerPing[localSeat(i)] = 0;
    for (const Peer& p : peers)
        for (u32 player = 0; player < kMaxPlayers; ++player)
            if (p.mask() & (1u << player)) playerPing[player] = static_cast<u32>(p.rttMs + 0.5f);
    waitMask = 0;
    if (now - lastFinalize > kStallReport) { // confirmation stalled: players whose input for this tick hasn't arrived
        const Slot& s = slot(finalNext);
        waitMask = needMask(finalNext) & ~(s.tick == finalNext ? s.mask : 0u);
    }
    for (size_t i = 0; i < peers.size();) {
        if (peers[i].awayUntil > 0.0 ? now > peers[i].awayUntil : now - peers[i].lastRecv > kTimeout) dropPeer(i, peers[i].awayUntil > 0.0 ? "left the app" : "timed out");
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
