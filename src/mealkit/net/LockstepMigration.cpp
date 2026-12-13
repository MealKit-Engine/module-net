// LockstepSession::Impl, part of module-net Lockstep (LockstepImpl.h). Host migration: choosing the successor, handing over, filling missing ticks.
#include "LockstepImpl.h"

namespace mealkit::net {

const Successor* LockstepSession::Impl::nextHost() const {
    for (const Successor& e : successors)
        if (e.connected && e.player != hostPlayer) return &e;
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
    for (Successor& e : successors)
        if (e.player == hostPlayer) e.connected = false; // old host: a disconnected player (gets that slot if rejoining with the same token)
    const Successor next = *nextHost();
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

void LockstepSession::Impl::becomeHost(u8 oldHost) {
    host = true;
    std::vector<Peer> next;
    departed.clear();
    for (const Successor& e : successors) {
        if (e.player == localPlayer) continue;
        if (!e.connected) {
            departed.push_back({e.player, e.token, e.name});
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
            }
        next.push_back(std::move(p));
    }
    peers = std::move(next);
    relayLog.clear();
    relayEnd = 0;
    pendingCommands.clear();
    if (state == SessionState::Running) {
        // Inputs to wait for from now on: connected players on the list and me. Others (old host, people who joined after the list) get empty input (same slot on rejoin)
        for (u32 player = 0; player < kMaxPlayers; ++player) requiredFrom[player] = kNoTick;
        requiredFrom[localPlayer] = finalNext;
        for (const Peer& p : peers) requiredFrom[p.playerId] = finalNext;
        width = playerCount;
        for (u32 player = 0; player < kMaxPlayers; ++player)
            if (requiredFrom[player] != kNoTick) width = std::max(width, player + 1);
        // My submitted inputs not yet confirmed
        for (u32 t = finalNext; t < localSubmittedNext; ++t) {
            Slot& pending = claim(t);
            pending.inputs.players[localPlayer] = localInputs[t % kTickWindow];
            pending.mask |= 1u << localPlayer;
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

} // namespace mealkit::net
