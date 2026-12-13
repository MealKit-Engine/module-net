// LockstepSession::Impl, part of module-net Lockstep (LockstepImpl.h). Voice channel: packets queued after the match traffic, muting and groups.
#include "LockstepImpl.h"

namespace mealkit::net {

void LockstepSession::Impl::queueVoice(const Address& to, const u8* packet, u32 size, u8 slot) {
    if (voiceOut.size() >= 64) voiceOut.pop_front(); // old voice is worth less than new voice
    OutVoice o;
    o.to = to;
    o.size = size;
    std::memcpy(o.data, packet, size);
    o.data[0] = slot;
    voiceOut.push_back(o);
}

void LockstepSession::Impl::flushVoice() {
    if (host) { // tell muted clients every second (they treat a silent host as "not muted", so nothing sticks if packets are lost)
        for (Peer& p : peers) {
            if (!p.voiceMuted || now - p.voiceMuteSent < 1.0) continue;
            Writer w;
            header(w, Packet::VoiceMute);
            send(p.address, w);
            p.voiceMuteSent = now;
        }
    }
    while (!voiceOut.empty()) {
        const OutVoice& o = voiceOut.front();
        Writer w;
        header(w, Packet::Voice);
        w.bytes(o.data, o.size);
        if (transport && w.ok) {
            transport->send(o.to, w.data, w.size);
            voiceSent += w.size;
        }
        voiceOut.pop_front();
    }
}

void LockstepSession::Impl::voiceReceive(const Address& from, Reader& r, bool hostSide) {
    const u32 size = r.remaining();
    if (size < 4 || size > kMaxVoicePacket) return;
    u8 packet[kMaxVoicePacket];
    r.bytes(packet, size);
    if (!r.ok) return;
    voiceRecv += size;
    if (hostSide) {
        const Peer* sender = findPeer(from);
        if (!sender || sender->voiceMuted || (state != SessionState::Lobby && state != SessionState::Running)) return;
        packet[0] = sender->playerId; // the speaker's slot is decided here, never by the client
        const bool group = packet[kVoiceChannelIndex] == 1;
        const u8 senderGroup = sender->playerId < kMaxPlayers ? voiceGroup[sender->playerId] : 0;
        for (const Peer& p : peers)
            if (p.playerId != sender->playerId && (!group || (p.playerId < kMaxPlayers && voiceGroup[p.playerId] == senderGroup)))
                queueVoice(p.address, packet, size, packet[0]);
        if (group && (localPlayer >= kMaxPlayers || voiceGroup[localPlayer] != senderGroup)) return; // the host is not on that team
    }
    if (voiceHandler) voiceHandler(packet, size);
}

void LockstepSession::setVoiceHandler(std::function<void(const u8*, u32)> handler) { m->voiceHandler = std::move(handler); }
bool LockstepSession::sendVoice(const u8* packet, u32 size) {
    if (!packet || size < 4 || size > kMaxVoicePacket || m->offline || m->dedicated) return false;
    if (!m->host && m->voiceMutedNow()) return false;
    if (m->state != SessionState::Lobby && m->state != SessionState::Running) return false;
    if (m->host) {
        const bool group = packet[Impl::kVoiceChannelIndex] == 1;
        const u8 mine = m->localPlayer < kMaxPlayers ? m->voiceGroup[m->localPlayer] : 0;
        for (const Peer& p : m->peers)
            if (!group || (p.playerId < kMaxPlayers && m->voiceGroup[p.playerId] == mine)) m->queueVoice(p.address, packet, size, m->localPlayer);
    } else {
        if (m->peers.empty()) return false;
        m->queueVoice(m->peers[0].address, packet, size, m->localPlayer);
    }
    return true;
}
void LockstepSession::setVoiceMuted(u32 player, bool muted) {
    if (!m->host) return;
    for (Peer& p : m->peers)
        if (p.playerId == player) {
            p.voiceMuted = muted;
            p.voiceMuteSent = -10.0;
        }
}
void LockstepSession::setVoiceGroup(u32 player, u8 group) {
    if (m->host && player < kMaxPlayers) m->voiceGroup[player] = group;
}
bool LockstepSession::voiceMuted(u32 player) const {
    if (!m->host) return m->voiceMutedNow();
    for (const Peer& p : m->peers)
        if (p.playerId == player) return p.voiceMuted;
    return false;
}
u64 LockstepSession::voiceBytesSent() const { return m->voiceSent; }
u64 LockstepSession::voiceBytesReceived() const { return m->voiceRecv; }

} // namespace mealkit::net
