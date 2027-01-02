// LockstepSession::Impl, part of module-net Lockstep (LockstepImpl.h). Client side: connecting, sending inputs and chat, receiving bundles, late start.
#include "LockstepImpl.h"

#include <algorithm>

namespace mealkit::net {

void LockstepSession::Impl::requestTicks() {
    if (migrateHold == 0.0 || now - lastTickRequest < kTickRequestInterval) return;
    const Peer* best = nullptr;
    for (const Peer& p : peers)
        if (p.heard && p.clientFinal > finalNext && (!best || p.clientFinal > best->clientFinal)) best = &p;
    if (!best) return;
    Writer w;
    header(w, Packet::TickRequest);
    w.put(matchByte());
    w.put(finalNext);
    send(best->address, w);
    lastTickRequest = now;
}

void LockstepSession::Impl::sendConnect() {
    Writer w;
    header(w, Packet::ConnectRequest);
    w.put(mySimVersion());
    w.text(determinismGroup());
    w.text(gameVersion);
    w.put(contentHash);
    for (u64 part : contentParts) w.put(part);
    w.put(static_cast<u8>(localLoadout.size()));
    w.bytes(localLoadout.data(), static_cast<u32>(localLoadout.size()));
    w.put(static_cast<u8>((localReady ? kMemberReady : 0) | inputBits(localInput)));
    w.text(localName);
    w.put(peers[0].hostEcho);
    w.put(localToken);
    w.text(platformName());
    w.put(static_cast<u8>(crossplay ? 1 : 0));
    w.put(installId);
    w.put(static_cast<u8>(guests.size())); // the other players on this PC
    for (u32 i = 0; i < guests.size(); ++i) {
        const std::vector<u8> loadout = guestLoadout(guests[i]);
        w.text(session::guestName(guests[i].name, localName, i + 1));
        w.put(static_cast<u8>(loadout.size()));
        w.bytes(loadout.data(), static_cast<u32>(loadout.size()));
    }
    w.put(rejoins);
    send(peers[0].address, w);
}

void LockstepSession::Impl::sendInput() {
    Peer& h = peers[0];
    Writer w;
    header(w, Packet::Input);
    w.put(matchByte());
    w.put(finalNext);
    w.put(toMs(now));
    w.put(latestHashTick);
    w.put(latestHash);
    w.put(h.hostEcho);
    const u32 first = hostInputAckNext;
    u32 count = localSubmittedNext > first ? localSubmittedNext - first : 0;
    const u32 seats = localSeats();
    constexpr u32 kFixed = 4 + 1 + 4 + 1 + 1;                                                     // first tick, count, command number, count, guest count
    const u32 command = outCommands.empty() ? 0u : 2u + outCommands.front().size;                  // the oldest one always gets room
    count = std::min({count, kMaxTicksPerPacket, (kMaxPacket - w.size - kFixed - command) / (seats * kInputBytes)});
    w.put(first);
    w.put(static_cast<u8>(count));
    for (u32 i = 0; i < count; ++i) w.bytes(localInputs[(first + i) % kTickWindow][0].bytes, kInputBytes);
    u32 commands = 0, bytes = w.size + 4 + 1 + 1 + count * (seats - 1) * kInputBytes;
    while (commands < outCommands.size() && commands < 255 && bytes + 2 + outCommands[commands].size <= kMaxPacket)
        bytes += 2 + outCommands[commands++].size;
    w.put(outCommands.empty() ? nextCommandSeq : outCommands.front().seq);
    w.put(static_cast<u8>(commands));
    for (u32 i = 0; i < commands; ++i) {
        w.put(outCommands[i].size);
        w.bytes(outCommands[i].data, outCommands[i].size);
    }
    w.put(static_cast<u8>(seats - 1)); // the other players on this PC: their inputs per tick, then who sent which command
    for (u32 i = 0; i < count; ++i)
        for (u32 seat = 1; seat < seats; ++seat) w.bytes(localInputs[(first + i) % kTickWindow][seat].bytes, kInputBytes);
    if (seats > 1)
        for (u32 i = 0; i < commands; ++i) w.put(outCommands[i].player);
    send(h.address, w);
    h.lastSend = now;
}

void LockstepSession::Impl::clientChat() {
    if ((outChat.empty() && !relayAckDirty) || now - lastChatSend < kChatResendInterval) return;
    Writer w;
    header(w, Packet::Chat);
    w.put(relayExpected);
    w.put(outChat.empty() ? nextChatSeq : outChat.front().seq);
    const u32 countAt = w.size;
    w.put(static_cast<u8>(0));
    u8 count = 0;
    for (const OutChat& c : outChat) {
        if (w.size + 1 + c.text.size() > kMaxPacket) break;
        w.text(c.text);
        ++count;
    }
    w.data[countAt] = count;
    send(peers[0].address, w);
    lastChatSend = now;
    relayAckDirty = false;
}

void LockstepSession::Impl::enterLobbyFromMatch() {
    state = SessionState::Lobby;
    localReady = false;
    if (!peers.empty()) peers[0].lastControlSend = -1.0; // send the lobby signal right away
    MEALKIT_INFO("Back to the lobby (match %u ended)", matchIndex);
}

void LockstepSession::Impl::clientReceive(const Address& from, Reader& r, Packet type) {
    if (!(from == peers[0].address)) {
        if (type == Packet::ConnectRequest && !passPacket.empty()) { // I passed the host on and they missed it
            Writer w;
            w.bytes(passPacket.data(), static_cast<u32>(passPacket.size()));
            send(from, w);
            return;
        }
        // The successor became host first and is sending (I missed the Handoff): switch over immediately
        const Successor* next = nextHost();
        const bool fromHost = type == Packet::Bundle || type == Packet::Succession || type == Packet::TickRequest ||
                              type == Packet::Lobby || type == Packet::Roster;
        if (fromHost && !(next && next->address == from)) sendMoved(from); // a former host that was away
        if (!fromHost || !next || next->player == localPlayer || !(next->address == from) || !canMigrate()) return;
        migrate("was replaced");
        if (host || !(from == peers[0].address)) return;
    }
    Peer& h = peers[0];
    h.lastRecv = now;

    switch (type) {
    case Packet::Voice:
        voiceReceive(from, r, false);
        break;
    case Packet::VoiceMute:
        voiceMuteSeen = now;
        break;
    case Packet::ConnectAccept: {
        const u8 id = r.get<u8>();
        const u8 maxP = r.get<u8>();
        const u8 inMatch = r.get<u8>();
        if (!r.ok || id >= kMaxPlayers || maxP == 0 || maxP > kMaxPlayers) return;
        if (state == SessionState::Connecting && inMatch) { // mid-match: stays connecting until the snapshot is received
            if (!late) MEALKIT_INFO("Connected to %s - the match is running, waiting for its snapshot", from.toString().c_str());
            late = true;
            localPlayer = id;
            maxPlayers = maxP;
            readGuestSeats(r);
            break;
        }
        if (state == SessionState::Connecting) {
            state = SessionState::Lobby;
            MEALKIT_INFO("Connected to %s - waiting for the host to start", from.toString().c_str());
        }
        if (state == SessionState::Lobby) {
            localPlayer = id;
            readGuestSeats(r);
        }
        maxPlayers = maxP;
        break;
    }
    case Packet::ConnectReject: {
        rejectInfo.reason = static_cast<Reject>(std::min<u8>(r.get<u8>(), static_cast<u8>(Reject::Kicked)));
        rejectInfo.contentMask = r.get<u32>();
        rejectInfo.hostVersion = r.text(64);
        rejectInfo.hostGroup = r.text(32);
        rejectInfo.hostPlatform = r.text(16);
        rejectInfo.hostInput = static_cast<InputKind>(std::min<u8>(r.get<u8>(), static_cast<u8>(InputKind::Touch)));
        rejectInfo.hostPacks.clear();
        const u8 packCount = r.ok ? r.get<u8>() : 0; // a host from before the pack list ends the packet here
        for (u8 i = 0; i < packCount && i < session::kMaxPacks && r.ok; ++i) {
            PackInfo p;
            p.id = r.text(48);
            p.version = r.text(24);
            if (r.ok) rejectInfo.hostPacks.push_back(std::move(p));
        }
        std::string reason = rejectText(rejectInfo.reason);
        if (rejectInfo.reason == Reject::Content) { // which packs differ: the host's that we lack (or have in another version), ours it lacks
            const auto has = [](const std::vector<PackInfo>& list, const PackInfo& p) {
                return std::any_of(list.begin(), list.end(), [&](const PackInfo& q) { return q.id == p.id && q.version == p.version; });
            };
            std::string needs, extra;
            for (const PackInfo& p : rejectInfo.hostPacks)
                if (!has(packs, p)) needs += (needs.empty() ? "" : ", ") + p.id + (p.version.empty() ? "" : " " + p.version);
            for (const PackInfo& p : packs)
                if (!has(rejectInfo.hostPacks, p)) extra += (extra.empty() ? "" : ", ") + p.id + (p.version.empty() ? "" : " " + p.version);
            if (!needs.empty()) reason += " (needs pack " + needs + ")";
            if (!extra.empty()) reason += " (host lacks your pack " + extra + ")";
        }
        if (rejectInfo.reason == Reject::Version) reason += " (yours " + gameVersion + ", host " + rejectInfo.hostVersion + ")";
        if (rejectInfo.reason == Reject::Platform) reason += " (yours " + std::string(determinismGroup()) + ", host " + rejectInfo.hostGroup + ")";
        end(reason.c_str());
        break;
    }
    case Packet::Lobby:
    case Packet::Roster: {
        const u8 count = r.get<u8>();
        const u8 maxP = r.get<u8>();
        const u32 hostMatch = r.get<u32>();
        const u32 hostTime = r.get<u32>();
        const u8 entries = r.get<u8>();
        if (!r.ok || count > kMaxPlayers || maxP == 0 || maxP > kMaxPlayers) return;
        h.hostEcho = hostTime;
        if (type == Packet::Roster) { // roster during the match: only this match's
            if (state != SessionState::Running || hostMatch != matchIndex) return;
        } else {
            if (state == SessionState::Running) {
                if (hostMatch < matchIndex) return; // late signal sent before the match started
                enterLobbyFromMatch();
            }
            if (state != SessionState::Lobby) return;
            late = catchingUp = false; // a match joined late is over: an ordinary member again
            matchIndex = std::max(matchIndex, hostMatch);
        }
        lobbyCount = count;
        maxPlayers = maxP;
        std::vector<u8> guestPlayers; // their owners come after all entries
        std::vector<u8> entryPlayers; // and then who everyone is
        for (u32 i = 0; i < entries; ++i) {
            LobbyMember entry;
            entry.player = r.get<u8>();
            entry.pingMs = r.get<u16>();
            const u8 flags = r.get<u8>();
            entry.name = r.text(kMaxNameBytes);
            const u8 size = r.get<u8>();
            entry.loadout.resize(std::min<u32>(size, kMaxLoadoutBytes));
            r.bytes(entry.loadout.data(), static_cast<u32>(entry.loadout.size()));
            if (!r.ok) break;
            if (entry.player >= kMaxPlayers) return; // damaged: games index by the player
            entry.ready = (flags & kMemberReady) != 0;
            entry.host = (flags & kMemberHost) != 0;
            entry.guest = (flags & kMemberGuest) != 0;
            entry.owner = entry.player;
            if (entry.guest) guestPlayers.push_back(entry.player);
            entryPlayers.push_back(entry.player);
            entry.input = inputOf(flags);
            seated = (flags & kMemberSeated) != 0;
            size_t at = 0;
            while (at < members.size() && members[at].player != entry.player) ++at;
            if (at == members.size()) {
                members.push_back({});
                memberSeen.push_back(0.0);
            }
            members[at] = std::move(entry);
            memberSeen[at] = now;
        }
        for (const u8 player : guestPlayers) {
            const u8 owner = r.get<u8>();
            for (LobbyMember& member : members)
                if (r.ok && owner < kMaxPlayers && member.player == player) member.owner = owner;
        }
        for (const u8 player : entryPlayers) {
            if (!r.ok || r.remaining() < sizeof(u64)) break;
            const u64 person = r.get<u64>();
            for (LobbyMember& member : members)
                if (member.player == player) member.person = person;
        }
        // People who left or moved: gone at once when the signal carried everyone, else after a few signals without them
        const bool everyone = r.ok && entries == count;
        for (size_t i = 0; i < members.size();) {
            if (everyone ? memberSeen[i] < now : now - memberSeen[i] > kLobbyInterval * 4.0) {
                members.erase(members.begin() + static_cast<std::ptrdiff_t>(i));
                memberSeen.erase(memberSeen.begin() + static_cast<std::ptrdiff_t>(i));
            } else {
                ++i;
            }
        }
        for (size_t i = 1; i < members.size(); ++i) // in player index order (insertion sort, moved together)
            for (size_t j = i; j > 0 && members[j - 1].player > members[j].player; --j) {
                std::swap(members[j - 1], members[j]);
                std::swap(memberSeen[j - 1], memberSeen[j]);
            }
        break;
    }
    case Packet::Start: {
        const u8 id = r.get<u8>();
        const u8 count = r.get<u8>();
        const u8 delay = r.get<u8>();
        const u64 matchSeed = r.get<u64>();
        const u32 data = r.get<u32>();
        const u32 index = r.get<u32>();
        if (!r.ok || state == SessionState::Running || state == SessionState::Ended) return;
        if (index <= matchIndex && matchIndex != 0) return; // late start packet from a previous match
        if (count == 0 || count > kMaxPlayers || id >= kMaxPlayers || delay == 0 || delay > kMaxDelayTicks) return;
        std::vector<u8> startLoadouts[kMaxPlayers];
        for (u32 i = 0; i < count; ++i) {
            const u8 size = r.get<u8>();
            startLoadouts[i].resize(std::min<u32>(size, kMaxLoadoutBytes));
            r.bytes(startLoadouts[i].data(), static_cast<u32>(startLoadouts[i].size()));
        }
        const u8 lateStart = r.get<u8>();
        if (!r.ok || (!lateStart && id >= count)) return;
        for (u32 i = 0; i < kMaxPlayers; ++i) loadouts[i] = std::move(startLoadouts[i]);
        if (lateStart) { // late join: wait for snapshot chunks (startLate once all are received)
            const u32 snapshotTick = r.get<u32>();
            const u32 raw = r.get<u32>();
            const u32 compressed = r.get<u32>();
            const u32 connectedAt = r.get<u32>();
            if (!r.ok || joinCompressed != 0 || compressed == 0) return;
            if (state == SessionState::Lobby) { // I was away when the match started, and the host took me out of the room meanwhile
                state = SessionState::Connecting;
                late = true;
            }
            if (raw == 0 || raw > kMaxSnapshotBytes || compressed > raw + raw / 255 + 64) return; // more than LZ4 ever makes of it
            localPlayer = id;
            playerCount = count;
            inputDelay = delay;
            seed = matchSeed;
            matchData = data;
            matchIndex = index;
            readGuestSeats(r);
            joinTick = snapshotTick;
            joinRaw = raw;
            joinCompressed = compressed;
            joinBuffer.assign(compressed, 0);
            joinChunks.assign((compressed + kSnapshotChunk - 1) / kSnapshotChunk, false);
            joinPrefix = 0;
            connected = connectedAt;
            MEALKIT_INFO("Joining the running match at tick %u: snapshot %u bytes (%u compressed)", snapshotTick, raw,
                         compressed);
            break;
        }
        localPlayer = id;
        readGuestSeats(r);
        playerCount = count;
        inputDelay = delay;
        seed = matchSeed;
        matchData = data;
        matchIndex = index;
        { // no gaps in indices, like the host (a dedicated host's slot 0 isn't in the list)
            bool listsHost = false;
            for (const LobbyMember& member : members) listsHost = listsHost || member.host;
            const std::vector<LobbyMember> before = members;
            for (size_t i = 0; i < members.size(); ++i) {
                members[i].player = static_cast<u8>(i + (listsHost ? 0 : 1));
                for (LobbyMember& member : members)
                    if (before[static_cast<size_t>(&member - members.data())].owner == before[i].player) member.owner = members[i].player;
            }
        }
        beginRunning();
        MEALKIT_INFO("Match started: player %u of %u, input delay %u ticks", id, count, delay);
        sendInput(); // acknowledge the start
        break;
    }
    case Packet::Bundle: {
        if (state != SessionState::Running) return;
        if (r.get<u8>() != matchByte()) return; // late packet from the previous match
        const u32 inputAckNext = r.get<u32>();
        const u32 echo = r.get<u32>();
        const u8 flags = r.get<u8>();
        const u32 hostDesyncTick = r.get<u32>();
        const u32 commandAck = r.get<u32>();
        const u32 hostTime = r.get<u32>();
        const u8 hostWait = r.get<u8>();
        const u8 players = r.get<u8>(); // number of players the host carries (can grow with late joins)
        if (!r.ok || players == 0 || players > kMaxPlayers) return;
        u32 pings[kMaxPlayers] = {};
        for (u32 player = 0; player < players; ++player) pings[player] = r.get<u16>();
        const u32 first = r.get<u32>();
        const u8 count = r.get<u8>();
        if (!r.ok) return;
        heardFrom(h, hostTime);
        if (echo > absentAt) absentUntil = 0.0; // the answer to something I sent after I came back
        h.hostEcho = hostTime;
        waitMask = hostWait;
        lastBundle = now;
        if (count > 0) matchFlowing = true;
        for (u32 player = 0; player < players; ++player) playerPing[player] = pings[player];

        hostInputAckNext = std::max(hostInputAckNext, std::min(inputAckNext, localSubmittedNext));
        while (!outCommands.empty() && outCommands.front().seq < commandAck) outCommands.pop_front();
        if (echo) {
            const f32 sample = static_cast<f32>(toMs(now) - echo);
            stats.rttMs = stats.rttMs == 0.0f ? sample : stats.rttMs * 0.9f + sample * 0.1f;
        }
        if ((flags & 1) && !desynced) {
            desynced = true;
            desyncTick = hostDesyncTick;
            MEALKIT_ERROR("DESYNC reported by host at tick %u", hostDesyncTick);
        }
        for (u32 i = 0; i < count; ++i) {
            TickInputs in{};
            for (u32 player = 0; player < players; ++player) r.bytes(in.players[player].bytes, kInputBytes);
            in.commandBytes = r.get<u16>();
            if (in.commandBytes > kCommandBytesPerTick) break;
            r.bytes(in.commands, in.commandBytes);
            if (!r.ok) break;
            const u32 t = first + i;
            if (t < finalNext || !inWindow(t)) continue;
            Slot& s = claim(t);
            if (!s.complete) {
                s.inputs = in;
                s.mask = allMask();
                s.complete = true;
            }
        }
        finalize();
        break;
    }
    case Packet::ChatRelay: {
        const u32 chatAck = r.get<u32>();
        const u32 first = r.get<u32>();
        const u8 count = r.get<u8>();
        if (!r.ok) return;
        while (!outChat.empty() && outChat.front().seq < chatAck) outChat.pop_front();
        if (!relayStarted) { // from the first bundle received (no chat from before joining)
            relayStarted = true;
            relayExpected = first;
        }
        for (u32 i = 0; i < count; ++i) {
            const u8 player = r.get<u8>();
            const std::string name = r.text(kMaxNameBytes);
            const std::string text = r.text(kMaxChatBytes);
            if (!r.ok) break;
            const u32 index = first + i;
            if (index < relayExpected) continue;
            if (index > relayExpected) break; // something is missing: wait until it comes again
            ++relayExpected;
            if (player < kMaxPlayers) addChat(player, name, text);
        }
        relayAckDirty = true;
        break;
    }
    case Packet::Snapshot: {
        const u8 match = r.get<u8>();
        const u32 offset = r.get<u32>();
        const u16 size = r.get<u16>();
        if (!r.ok || state != SessionState::Connecting || joinCompressed == 0 || match != matchByte()) return;
        const u32 chunk = offset / kSnapshotChunk; // kept even if out of order (the host resends missing ones)
        if (offset % kSnapshotChunk != 0 || chunk >= joinChunks.size() ||
            size != std::min(kSnapshotChunk, joinCompressed - offset))
            return;
        if (!joinChunks[chunk]) {
            r.bytes(joinBuffer.data() + offset, size);
            if (!r.ok) return;
            joinChunks[chunk] = true;
            while (joinPrefix < joinCompressed && joinChunks[joinPrefix / kSnapshotChunk])
                joinPrefix = std::min(joinPrefix + kSnapshotChunk, joinCompressed);
        }
        Writer w;
        header(w, Packet::SnapshotAck);
        w.put(joinPrefix);
        send(h.address, w);
        if (joinPrefix == joinCompressed) startLate();
        break;
    }
    case Packet::Away: awayReceive(h, r); break;
    case Packet::Dropped: {
        const u32 echo = r.get<u32>();
        if (!r.ok || state != SessionState::Running || (rejoins > 0 && echo <= toMs(rejoinStart))) return; // about an input from before I came in again
        MEALKIT_WARN("The match went on without me: coming in again");
        wantRejoin(h.address);
        break;
    }
    case Packet::Disconnect: end("Host closed the session"); break;
    case Packet::Handoff: migrate("left"); break;
    case Packet::HostPass:
    case Packet::Succession: {
        if (type == Packet::HostPass && state != SessionState::Lobby) return;
        const u8 count = r.get<u8>();
        std::vector<Successor> list;
        for (u32 i = 0; r.ok && i < count; ++i) {
            Successor e;
            e.player = r.get<u8>();
            const u8 flags = r.get<u8>();
            e.connected = (flags & 1) != 0;
            e.guest = static_cast<u8>(flags >> 1);
            e.token = r.get<u64>();
            e.name = r.text(kMaxNameBytes);
            e.address.ip = r.get<u32>();
            e.address.port = r.get<u16>();
            e.address.userId = r.get<u64>();
            if (r.ok && e.player < kMaxPlayers && e.guest < session::kMaxLocalPlayers) list.push_back(std::move(e));
        }
        if (!r.ok || list.empty()) return;
        if (type == Packet::HostPass) {
            if (list.size() < 2) return;
            list[1].address = h.address;
            successors = std::move(list);
            followPass();
            break;
        }
        hostPlayer = list[0].player; // the host itself first
        list[0].address = h.address;
        successors = std::move(list);
        takeSeat();
        break;
    }
    case Packet::TickRequest: {
        if (state != SessionState::Running || r.get<u8>() != matchByte()) return;
        const u32 fromTick = r.get<u32>();
        if (r.ok) sendTickFill(fromTick);
        break;
    }
    default: break;
    }
}

void LockstepSession::Impl::startLate() {
    if (!decompressBytes(joinBuffer.data(), static_cast<u32>(joinBuffer.size()), joinRaw, joinSnapshot)) {
        end("The match snapshot from the host was damaged");
        return;
    }
    joinBuffer = {};
    joinChunks = {};
    const u32 connectedAt = connected;
    const u32 count = playerCount;
    beginRunning();
    for (Slot& s : slots) s = Slot{};
    connected = connectedAt;
    playerCount = count;
    finalNext = executedNext = joinTick;
    localSubmittedNext = hostInputAckNext = joinTick;
    catchingUp = true;
    MEALKIT_INFO("Match snapshot received: catching up from tick %u as player %u", joinTick, localPlayer);
    sendInput(); // acknowledge the start (the host starts sending bundles)
}

void LockstepSession::Impl::clientUpdate() {
    Peer& h = peers[0];
    if (h.lastRecv < 0.0) h.lastRecv = now;
    if (state == SessionState::Connecting) {
        if (rejoinTo.size() > 1 && !late && now - rejoinTried > kRejoinTry) { // not the host, or gone: the next one
            rejoinAt = (rejoinAt + 1) % static_cast<u32>(rejoinTo.size());
            rejoinTried = now;
            h.address = rejoinTo[rejoinAt];
            h.lastControlSend = -1.0;
        }
        if (now - h.lastControlSend >= kConnectInterval) {
            sendConnect();
            h.lastControlSend = now;
        }
        if (now - h.lastRecv > (rejoinTo.empty() ? kTimeout : kRejoinGiveUp)) end(rejoinTo.empty() ? "Could not reach the host" : "Connection to the host was lost");
        return;
    }
    // The host is silent: short timeout while the match flows, long in lobby/loading (the host may stall for seconds). Hand over to the next person on the succession list
    const f64 lost = state == SessionState::Running && matchFlowing ? kHostLost : kTimeout;
    if (h.awayUntil > 0.0 ? now > h.awayUntil : now - h.lastRecv > lost) {
        migrate(h.awayUntil > 0.0 ? "left the app" : "timed out");
        if (rejoinWanted) return;
        if (host || state == SessionState::Ended) return;
    }
    repeatPass();
    if (state == SessionState::Lobby) {
        if (now - h.lastControlSend >= 1.0) { // lobby keepalive signal (loadout/name/ready)
            sendConnect();
            h.lastControlSend = now;
        }
        clientChat();
        return;
    }
    if (state == SessionState::Running && now - lastBundle > kHostSilence) waitMask |= 1u << hostPlayer; // nothing is coming from the host
    if (state == SessionState::Running && (sendPending || now - h.lastSend >= kKeepAliveInterval)) {
        sendInput();
        sendPending = false;
    }
    clientChat();
}

} // namespace mealkit::net
