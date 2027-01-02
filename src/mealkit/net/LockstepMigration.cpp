// LockstepSession::Impl, part of module-net Lockstep (LockstepImpl.h). Host migration: choosing the successor, handing over, filling missing ticks.
// And players who are away for a while.
#include "LockstepImpl.h"

namespace mealkit::net {

const Successor* LockstepSession::Impl::nextHost() const {
    for (const Successor& e : successors)
        if (e.connected && e.guest == 0 && e.player != hostPlayer) return &e;
    return nullptr;
}

bool LockstepSession::Impl::canMigrate() const {
    return !offline && !replay && !late && !catchingUp &&
           (state == SessionState::Lobby || state == SessionState::Running) && nextHost() != nullptr;
}

void LockstepSession::Impl::migrate(const char* why) {
    if (!canMigrate()) {
        end("Connection to the host was lost");
        return;
    }
    if (absentUntil > 0.0) // I was away: if there are others, they have a host by now, and it isn't me
        for (const Successor& e : successors)
            if (e.connected && e.guest == 0 && e.player != hostPlayer && e.player != localPlayer) {
                wantRejoin(e.address);
                return;
            }
    if (state == SessionState::Lobby) takeSeat();
    u64 oldToken = 0;
    for (const Successor& e : successors)
        if (e.player == hostPlayer) oldToken = e.token;
    for (Successor& e : successors)
        if (e.player == hostPlayer || e.token == oldToken) e.connected = false; // old host: a disconnected player, with everyone on that PC (gets that slot if rejoining with the same token)
    const Successor* successor = nextHost();
    if (!successor) { // everyone left on the list shares the old host's token: only a damaged list does that
        end("Connection to the host was lost");
        return;
    }
    const Successor next = *successor;
    ++migrations;
    MEALKIT_WARN("Host player %u %s - player %u takes over the session (tick %u)", hostPlayer, why, next.player, finalNext);
    const u8 oldHost = hostPlayer;
    hostPlayer = next.player;
    relayStarted = false; // the new host's relay numbers start from 0
    if (next.player == localPlayer) {
        becomeHost(oldHost);
        return;
    }
    Peer& h = peers[0];
    h = Peer{};
    h.address = next.address;
    h.lastRecv = now;
    lastBundle = now;
    matchFlowing = false; // long timeout until the new host starts sending ticks
    if (state == SessionState::Running) {
        hostInputAckNext = std::min(hostInputAckNext, finalNext); // my inputs the old host received but didn't confirm are resent
        sendInput();
    } else {
        sendConnect();
    }
}

void LockstepSession::Impl::takeSeat() {
    if (state != SessionState::Lobby) return;
    const u64 mine = seatKey(localToken);
    for (const Successor& e : successors)
        if (e.token == mine) {
            if (e.guest == 0) localPlayer = e.player;
            else if (e.guest <= guests.size()) guests[e.guest - 1].player = e.player;
        }
}

void LockstepSession::Impl::followPass() {
    takeSeat();
    const Successor next = successors[0];
    const u8 oldHost = successors[1].player;
    ++migrations;
    MEALKIT_INFO("Host player %u passed the room to player %u", oldHost, next.player);
    hostPlayer = next.player;
    relayStarted = false;
    seated = true;
    if (next.token == seatKey(localToken)) {
        becomeHost(oldHost);
        return;
    }
    peers[0] = Peer{};
    peers[0].address = next.address;
    peers[0].lastRecv = lastBundle = now;
    sendConnect();
}

void LockstepSession::Impl::passTo(size_t index) {
    Writer w;
    header(w, Packet::HostPass);
    const u32 countAt = w.size;
    w.put(static_cast<u8>(0));
    u8 count = 0;
    successors.clear();
    auto entry = [&](u8 player, u64 token, const std::string& name, const Address& a, u8 guest) {
        w.put(player);
        w.put(static_cast<u8>(1u | (static_cast<u32>(guest) << 1)));
        w.put(token);
        w.text(name);
        w.put(a.ip);
        w.put(a.port);
        w.put(a.userId);
        ++count;
        successors.push_back({player, true, token, name, a, guest});
    };
    entry(peers[index].playerId, peers[index].token, peers[index].name, peers[index].address, 0);
    const u64 mine = seatKey(localToken);
    entry(localPlayer, mine, localName, Address{}, 0); // they know my address
    for (size_t i = 0; i < peers.size(); ++i)
        if (i != index) entry(peers[i].playerId, peers[i].token, peers[i].name, peers[i].address, 0);
    for (u32 i = 0; i < guests.size(); ++i) // guests after all first players
        if (guests[i].player < kMaxPlayers) entry(guests[i].player, mine, guests[i].name, Address{}, static_cast<u8>(i + 1));
    for (const Peer& p : peers)
        for (u32 i = 0; i < p.guests.size(); ++i) entry(p.guests[i].player, p.token, p.guests[i].name, p.address, static_cast<u8>(i + 1));
    w.data[countAt] = count;
    passPacket.assign(w.data, w.data + w.size);
    passTargets.clear();
    for (const Peer& p : peers) {
        send(p.address, w);
        passTargets.push_back(p.address);
    }
    passStart = passSent = now;
    host = false;
    localReady = false;
    hostPlayer = successors[0].player;
    ++migrations;
    seated = true;
    relayStarted = false;
    relayLog.clear();
    departed.clear();
    kicked.clear();
    memberSeen.assign(members.size(), now);
    for (LobbyMember& member : members) member.host = member.player == hostPlayer;
    lobbyCount = static_cast<u32>(members.size());
    peers.assign(1, Peer{});
    peers[0].address = successors[0].address;
    peers[0].lastRecv = lastBundle = lastUpdate = now;
    MEALKIT_INFO("Passed the room to player %u", hostPlayer);
}

void LockstepSession::Impl::repeatPass() {
    if (passPacket.empty() || now - passStart > kPassRepeat || now - passSent < kPassInterval) return;
    Writer w;
    w.bytes(passPacket.data(), static_cast<u32>(passPacket.size()));
    for (const Address& to : passTargets) send(to, w);
    passSent = now;
}

void LockstepSession::Impl::becomeHost(u8 oldHost) {
    host = true;
    passPacket.clear();
    kicked.clear();
    if (state == SessionState::Lobby) seated = true; // the room keeps its order: a host who came in second stays second
    const u64 mine = seatKey(localToken);
    std::vector<Peer> next;
    departed.clear();
    for (const Successor& e : successors) {
        if (e.player == localPlayer || e.token == mine) continue; // me and the others on this PC
        if (!e.connected) {
            departed.push_back({e.player, e.token, e.name, e.guest});
            continue;
        }
        if (e.guest != 0) { // listed after the first players
            const auto owner = std::find_if(next.begin(), next.end(), [&](const Peer& p) { return p.token == e.token; });
            if (owner == next.end()) continue;
            Guest g;
            g.player = e.player;
            g.name = e.name;
            for (const LobbyMember& member : members)
                if (member.player == e.player) g.loadout = member.loadout;
            owner->guests.push_back(std::move(g));
            continue;
        }
        Peer p;
        p.address = e.address;
        p.playerId = e.player;
        p.token = e.token;
        p.name = e.name;
        p.lastRecv = now;
        p.started = state == SessionState::Running;
        p.inputNext = p.bundleNext = finalNext;
        p.commandNext = p.chatNext = kUnknownSeq;
        p.heard = false;
        for (const LobbyMember& member : members)
            if (member.player == e.player) {
                p.loadout = member.loadout;
                p.input = member.input;
                p.person = member.person;
            }
        next.push_back(std::move(p));
    }
    peers = std::move(next);
    sortPeers(); // a passed list has the former host before the others
    relayLog.clear();
    relayEnd = 0;
    pendingCommands.clear();
    if (state == SessionState::Running) {
        // Inputs to wait for from now on: connected players on the list and me. Others (old host, people who joined after the list) get empty input (same slot on rejoin)
        for (u32 player = 0; player < kMaxPlayers; ++player) requiredFrom[player] = kNoTick;
        const u32 playing = seatMask();
        for (u32 player = 0; player < kMaxPlayers; ++player)
            if (playing & (1u << player)) requiredFrom[player] = finalNext;
        width = playerCount;
        for (u32 player = 0; player < kMaxPlayers; ++player)
            if (requiredFrom[player] != kNoTick) width = std::max(width, player + 1);
        // My submitted inputs not yet confirmed
        for (u32 t = finalNext; t < localSubmittedNext; ++t) {
            Slot& pending = claim(t);
            for (u32 seat = 0; seat < localSeats(); ++seat) pending.inputs.players[localSeat(seat)] = localInputs[t % kTickWindow][seat];
            pending.mask |= localMask();
        }
        for (u32 player = 0; player < kMaxPlayers; ++player)
            if (requiredFrom[player] == kNoTick && (connected & (1u << player)))
                queuePresence(static_cast<u8>(player), false, {});
        joinLog.clear();
        joinLogging = false;
        snapshotWanted = false;
        delayChangePending = false;
        migrateHold = now + kMigrateHold;
        lastTickRequest = -1.0;
        lastFinalize = now;
    }
    rebuildMembers();
    sendSuccession();
    MEALKIT_INFO("This peer is the host now (player %u, %zu client(s), old host %u)", localPlayer, peers.size(), oldHost);
}

void LockstepSession::Impl::sendTickFill(u32 from) {
    if (from >= finalNext) return;
    Writer w;
    header(w, Packet::TickFill);
    w.put(matchByte());
    w.put(from);
    const u32 countAt = w.size;
    w.put(static_cast<u8>(0));
    u8 count = 0;
    for (u32 t = from; t < finalNext && count < kMaxTicksPerPacket; ++t) {
        const Slot& s = slot(t);
        if (s.tick != t || !s.complete) break;
        if (w.size + kMaxPlayers * kInputBytes + 2 + s.inputs.commandBytes > kMaxPacket) break;
        for (u32 player = 0; player < kMaxPlayers; ++player) w.bytes(s.inputs.players[player].bytes, kInputBytes);
        w.put(s.inputs.commandBytes);
        w.bytes(s.inputs.commands, s.inputs.commandBytes);
        ++count;
    }
    w.data[countAt] = count;
    send(peers[0].address, w);
}

// ---------------- Away and back: a phone app in the background, and coming into the match again when it went on meanwhile ----------------

void LockstepSession::Impl::noteAbsence() {
    const f64 gap = lastUpdate >= 0.0 ? now - lastUpdate : 0.0;
    lastUpdate = now;
    if (gap > kUpdateGap) {
        for (Peer& p : peers) {
            p.lastRecv += gap;
            if (p.awayUntil > 0.0) p.awayUntil += gap;
        }
        lastBundle += gap;
        lastFinalize += gap;
    }
    if ((gap > kAbsence || returned) && (state == SessionState::Running || state == SessionState::Lobby)) {
        absentUntil = now + kTimeout + 2.0;
        absentAt = toMs(now);
    }
    returned = false;
    if (absentUntil > 0.0 && now > absentUntil) absentUntil = 0.0;
}

void LockstepSession::Impl::sendAway() {
    if (offline || replay || dedicated || state != SessionState::Running) return;
    Writer w;
    if (host && awayPause <= 0.0) { // nobody waits: the next one takes over at once
        sendSuccession();
        header(w, Packet::Handoff);
    } else {
        header(w, Packet::Away);
        w.put(matchByte());
        w.put(toMs(now));
        w.put(static_cast<f32>(awayPause));
    }
    for (u32 i = 0; i < 3; ++i) // nothing is sent again later: the program stops now
        for (const Peer& p : peers) send(p.address, w);
}

void LockstepSession::Impl::awayReceive(Peer& p, Reader& r) {
    if (r.get<u8>() != matchByte() || state != SessionState::Running) return;
    const u32 time = r.get<u32>();
    const f32 seconds = r.get<f32>();
    if (!r.ok || time <= p.awayTime || !(seconds >= 0.0f)) return; // the same notice again
    p.awayTime = time;
    const f64 pause = host ? awayPause : std::min<f64>(seconds, kMaxAwayPause); // the host's setting counts
    MEALKIT_INFO("Player %u left the app: waiting up to %.1f s", host ? p.playerId : hostPlayer, pause);
    p.awayUntil = now + std::max(pause, 0.001);
}

void LockstepSession::Impl::heardFrom(Peer& p, u32 time) {
    if (p.awayUntil == 0.0 || time <= p.awayTime) return;
    p.awayUntil = 0.0;
    MEALKIT_INFO("Player %u is back", host ? p.playerId : hostPlayer);
}

void LockstepSession::Impl::wantRejoin(const Address& first) {
    rejoinTo.assign(1, first);
    const auto add = [&](const Address& a) {
        if (!(a == Address{}) && std::find(rejoinTo.begin(), rejoinTo.end(), a) == rejoinTo.end()) rejoinTo.push_back(a);
    };
    if (host) {
        for (const Peer& p : peers) add(p.address);
    } else {
        for (const Successor& e : successors)
            if (e.connected && e.guest == 0 && e.player != localPlayer) add(e.address);
    }
    rejoinWanted = true;
}

void LockstepSession::Impl::sendDropped(const Address& to, u32 echo) {
    Writer w;
    header(w, Packet::Dropped);
    w.put(echo);
    send(to, w);
}

void LockstepSession::Impl::sendMoved(const Address& to) {
    if (state != SessionState::Running && state != SessionState::Lobby) return;
    Writer w;
    header(w, Packet::Moved);
    w.put(host ? localPlayer : hostPlayer);
    send(to, w);
}

} // namespace mealkit::net
