#include "mealkit/net/Secure.h"

#include "mealkit/core/Clock.h"
#include "mealkit/core/Log.h"

#include "monocypher.h"

#include <algorithm>
#include <cstring>
#include <deque>
#include <random>
#include <vector>

namespace mealkit::net {
namespace {

constexpr u8 kHello = 0xE1; // initiator → responder: [tag][its public key 32][tag 16]
constexpr u8 kReply = 0xE2; // responder → initiator: [tag][its public key 32][initiator's public key 32][tag 16]
constexpr u8 kData = 0xE3;  // [tag][sequence u32][cipher text][MAC 16]
constexpr u32 kHelloSize = 1 + 32 + 16;
constexpr u32 kReplySize = 1 + 32 + 32 + 16;
                            // Without cipher text it is the initiator's proof that it has the keys; it is not passed on
constexpr u32 kMaxPlain = 2048;
constexpr size_t kMaxSessions = 64;
constexpr size_t kMaxUnproven = 4; // for each address
constexpr size_t kMaxPending = 32;
constexpr f64 kHelloInterval = 0.25;
constexpr f64 kHandshakeGiveUp = 10.0;
constexpr f64 kIdleExpire = 60.0;
constexpr u32 kLastSequence = 0xFFFFFFF0u; // beyond this the session is dropped and a new handshake gives fresh keys

void randomBytes(u8* out, size_t size) {
    std::random_device device;
    for (size_t i = 0; i < size; ++i) out[i] = static_cast<u8>(device());
}

void roomKeyOf(const std::string& secret, u8 out[32]) {
    static const char kLabel[] = "mealkit-net-room-v1";
    std::vector<u8> in(kLabel, kLabel + sizeof(kLabel) - 1);
    in.insert(in.end(), secret.begin(), secret.end());
    crypto_blake2b(out, 32, in.data(), in.size());
}

void handshakeTag(u8 out[16], const u8 roomKey[32], u8 kind, const u8* a, const u8* b) {
    u8 in[65];
    in[0] = kind;
    std::memcpy(in + 1, a, 32);
    size_t n = 33;
    if (b) {
        std::memcpy(in + 33, b, 32);
        n = 65;
    }
    crypto_blake2b_keyed(out, 16, roomKey, 32, in, n);
}

struct Session {
    Address peer;
    bool initiator = false;
    bool established = false;
    bool proven = false; // the other side has shown that it has the keys. Anyone can send a Hello from a forged address, so a session a Hello began
                         // carries nothing of ours and replaces nothing until then
    u8 secretKey[32] = {};
    u8 publicKey[32] = {};     // ours
    u8 peerPublic[32] = {};
    u8 sendKey[32] = {};
    u8 recvKey[32] = {};
    u32 sendSeq = 0;
    u32 recvMax = 0;
    u64 recvMask = 0;
    bool recvAny = false;
    f64 created = 0.0;
    f64 lastHello = 0.0;
    f64 lastRx = 0.0;
    std::deque<std::vector<u8>> pending; // plain packets waiting for the handshake
};

class SecureTransport final : public Transport {
public:
    SecureTransport(std::unique_ptr<Transport> inner, const std::string& secret) : m_inner(std::move(inner)) {
        roomKeyOf(secret, m_roomKey);
        MEALKIT_INFO("Packet encryption on (%s room)", secret.empty() ? "open" : "secret");
    }
    ~SecureTransport() override {
        for (Session& s : m_sessions) wipe(s);
        crypto_wipe(m_roomKey, sizeof(m_roomKey));
    }

    bool send(const Address& to, const void* data, u32 size) override {
        const f64 now = nowSeconds();
        Session* s = find(to);
        if (!s) {
            s = add(to, now, true);
            if (!s) return false;
            beginInitiator(*s);
            sendHello(*s, now);
        }
        if (!s->established) {
            s->pending.emplace_back(static_cast<const u8*>(data), static_cast<const u8*>(data) + size);
            if (s->pending.size() > kMaxPending) s->pending.pop_front();
            return true;
        }
        return sendData(*s, static_cast<const u8*>(data), size);
    }

    i32 receive(Address& from, void* buffer, u32 capacity) override {
        const f64 now = nowSeconds();
        maintain(now);
        u8 packet[kMaxPlain];
        Address source;
        i32 n;
        while ((n = m_inner->receive(source, packet, sizeof(packet))) >= 0) {
            if (n < 1) continue;
            const u32 size = static_cast<u32>(n);
            switch (packet[0]) {
            case kHello:
                if (size == kHelloSize) onHello(source, packet + 1, packet + 33, now);
                break;
            case kReply:
                if (size == kReplySize) onReply(source, packet + 1, packet + 33, packet + 65, now);
                break;
            case kData: {
                if (size < 1 + 4 + 16) break;
                const i32 plain = onData(source, packet, size, buffer, capacity, now);
                if (plain > 0) {
                    from = source;
                    return plain;
                }
                break;
            }
            default: break; // plain or foreign packet: dropped
            }
        }
        return -1;
    }

    void resumed() override { // the other side may have forgotten the keys meanwhile: new ones with the next packet
        m_inner->resumed();
        for (size_t i = m_sessions.size(); i-- > 0;) erase(i);
    }

private:
    static void wipe(Session& s) {
        crypto_wipe(s.secretKey, sizeof(s.secretKey));
        crypto_wipe(s.sendKey, sizeof(s.sendKey));
        crypto_wipe(s.recvKey, sizeof(s.recvKey));
    }

    // The session our packets go through: a proven one or the handshake we began (there is never more than one of these)
    Session* find(const Address& a) {
        for (Session& s : m_sessions)
            if (s.peer == a && (s.proven || s.initiator)) return &s;
        return nullptr;
    }

    void erase(size_t i) {
        wipe(m_sessions[i]);
        m_sessions.erase(m_sessions.begin() + static_cast<std::ptrdiff_t>(i));
    }

    // Drops the session that began first among those a Hello began and nobody proved
    bool dropUnproven(const Address* only) {
        size_t oldest = m_sessions.size();
        for (size_t i = 0; i < m_sessions.size(); ++i) {
            const Session& s = m_sessions[i];
            if (s.proven || s.initiator || (only && !(s.peer == *only))) continue;
            if (oldest == m_sessions.size() || s.created < m_sessions[oldest].created) oldest = i;
        }
        if (oldest == m_sessions.size()) return false;
        erase(oldest);
        return true;
    }

    // Null when all places are taken by sessions in use and this one isn't ours
    Session* add(const Address& a, f64 now, bool ours) {
        if (m_sessions.size() >= kMaxSessions && !dropUnproven(nullptr)) {
            if (!ours) return nullptr;
            size_t oldest = 0; // the one heard from longest ago
            for (size_t i = 1; i < m_sessions.size(); ++i)
                if (m_sessions[i].lastRx < m_sessions[oldest].lastRx) oldest = i;
            erase(oldest);
        }
        m_sessions.emplace_back();
        Session& s = m_sessions.back();
        s.peer = a;
        s.created = s.lastRx = now;
        return &s;
    }

    void remove(const Address& a) {
        for (size_t i = m_sessions.size(); i-- > 0;)
            if (m_sessions[i].peer == a) erase(i);
    }

    // The session at index i is the one with this address from now on; what waited in another one goes out through it
    Session& keepOnly(size_t i) {
        Session kept = std::move(m_sessions[i]);
        for (Session& s : m_sessions)
            if (s.peer == kept.peer && !s.pending.empty()) kept.pending = std::move(s.pending);
        remove(kept.peer);
        kept.proven = true;
        m_sessions.push_back(std::move(kept));
        wipe(kept);
        return m_sessions.back();
    }

    static void beginInitiator(Session& s) {
        s.initiator = true;
        s.established = false;
        randomBytes(s.secretKey, 32);
        crypto_x25519_public_key(s.publicKey, s.secretKey);
    }

    void sendHello(Session& s, f64 now) {
        u8 msg[kHelloSize];
        msg[0] = kHello;
        std::memcpy(msg + 1, s.publicKey, 32);
        handshakeTag(msg + 33, m_roomKey, kHello, s.publicKey, nullptr);
        m_inner->send(s.peer, msg, sizeof(msg));
        s.lastHello = now;
    }

    void sendReply(const Session& s) {
        u8 msg[kReplySize];
        msg[0] = kReply;
        std::memcpy(msg + 1, s.publicKey, 32);
        std::memcpy(msg + 33, s.peerPublic, 32);
        handshakeTag(msg + 65, m_roomKey, kReply, s.peerPublic, s.publicKey);
        m_inner->send(s.peer, msg, sizeof(msg));
    }

    // Both sides derive the same two keys: initiator → responder first, responder → initiator second
    void deriveKeys(Session& s, const u8 initiatorPublic[32], const u8 responderPublic[32]) {
        u8 shared[32];
        crypto_x25519(shared, s.secretKey, s.initiator ? responderPublic : initiatorPublic);
        u8 in[32 + 32 + 32 + 32];
        std::memcpy(in, shared, 32);
        std::memcpy(in + 32, m_roomKey, 32);
        std::memcpy(in + 64, initiatorPublic, 32);
        std::memcpy(in + 96, responderPublic, 32);
        u8 out[64];
        crypto_blake2b(out, sizeof(out), in, sizeof(in));
        std::memcpy(s.initiator ? s.sendKey : s.recvKey, out, 32);
        std::memcpy(s.initiator ? s.recvKey : s.sendKey, out + 32, 32);
        crypto_wipe(shared, sizeof(shared));
        crypto_wipe(in, sizeof(in));
        crypto_wipe(out, sizeof(out));
        s.sendSeq = 0;
        s.recvMax = 0;
        s.recvMask = 0;
        s.recvAny = false;
        s.established = true;
    }

    void onHello(const Address& from, const u8* peerPublic, const u8* tag, f64 now) {
        u8 expect[16];
        handshakeTag(expect, m_roomKey, kHello, peerPublic, nullptr);
        if (crypto_verify16(expect, tag) != 0) return; // wrong room secret
        size_t unproven = 0;
        for (const Session& s : m_sessions) {
            if (!(s.peer == from) || s.initiator) continue;
            if (std::memcmp(s.peerPublic, peerPublic, 32) == 0) { // retransmitted Hello: answer again
                sendReply(s);
                return;
            }
            if (!s.proven) ++unproven;
        }
        // Both sides started at once: the lower public key stays initiator, the other one answers
        const Session* current = find(from);
        if (current && current->initiator && !current->established && std::memcmp(current->publicKey, peerPublic, 32) < 0) return;
        // The session in use (or our own handshake) goes on beside the new one until a packet proves the new one (onData)
        if (unproven >= kMaxUnproven) dropUnproven(&from);
        Session* r = add(from, now, false);
        if (!r) return;
        std::memcpy(r->peerPublic, peerPublic, 32);
        randomBytes(r->secretKey, 32);
        crypto_x25519_public_key(r->publicKey, r->secretKey);
        deriveKeys(*r, peerPublic, r->publicKey);
        sendReply(*r);
    }

    // Size of the plain packet, 0 for one that is only a proof, -1 when no session with this address opens it
    i32 onData(const Address& from, const u8* packet, u32 size, void* buffer, u32 capacity, f64 now) {
        for (size_t i = 0; i < m_sessions.size(); ++i) {
            if (!(m_sessions[i].peer == from)) continue;
            const i32 plain = openData(m_sessions[i], packet, size, buffer, capacity);
            if (plain < 0) continue;
            m_sessions[i].lastRx = now;
            if (!m_sessions[i].proven) flushPending(keepOnly(i));
            return plain;
        }
        return -1;
    }

    void onReply(const Address& from, const u8* responderPublic, const u8* initiatorPublic, const u8* tag, f64 now) {
        Session* s = find(from);
        if (!s || !s->initiator || s->established || std::memcmp(initiatorPublic, s->publicKey, 32) != 0) return;
        u8 expect[16];
        handshakeTag(expect, m_roomKey, kReply, initiatorPublic, responderPublic);
        if (crypto_verify16(expect, tag) != 0) return;
        std::memcpy(s->peerPublic, responderPublic, 32);
        deriveKeys(*s, s->publicKey, responderPublic);
        s->lastRx = now;
        // The reply names the key we just sent, so it comes from the other side. Older sessions go, or the two sides could each settle on another one
        Session& kept = keepOnly(static_cast<size_t>(s - m_sessions.data()));
        sendData(kept, nullptr, 0);
        flushPending(kept);
    }

    void flushPending(Session& s) {
        while (!s.pending.empty()) {
            const std::vector<u8> packet = std::move(s.pending.front());
            s.pending.pop_front();
            sendData(s, packet.data(), static_cast<u32>(packet.size()));
        }
    }

    static void nonceOf(u32 seq, u8 nonce[24]) {
        std::memset(nonce, 0, 24);
        std::memcpy(nonce, &seq, 4);
    }

    bool sendData(Session& s, const u8* data, u32 size) {
        if (s.sendSeq >= kLastSequence) { // keys are used up: forget the session, the next packet starts a new handshake
            const Address peer = s.peer;
            remove(peer);
            return false;
        }
        std::vector<u8> out(1 + 4 + size + 16);
        out[0] = kData;
        const u32 seq = s.sendSeq++;
        std::memcpy(out.data() + 1, &seq, 4);
        u8 nonce[24];
        nonceOf(seq, nonce);
        crypto_aead_lock(out.data() + 5, out.data() + 5 + size, s.sendKey, nonce, out.data(), 1, data, size);
        return m_inner->send(s.peer, out.data(), static_cast<u32>(out.size()));
    }

    i32 openData(Session& s, const u8* packet, u32 size, void* buffer, u32 capacity) {
        if (!s.established) return -1;
        const u32 plainSize = size - 1 - 4 - 16;
        if (plainSize > capacity) return -1;
        u32 seq;
        std::memcpy(&seq, packet + 1, 4);
        // Replay window: 64 packets behind the newest sequence number
        if (s.recvAny) {
            if (seq <= s.recvMax) {
                const u32 behind = s.recvMax - seq;
                if (behind >= 64 || (s.recvMask >> behind) & 1u) return -1;
            }
        }
        u8 nonce[24];
        nonceOf(seq, nonce);
        if (crypto_aead_unlock(static_cast<u8*>(buffer), packet + 5 + plainSize, s.recvKey, nonce, packet, 1, packet + 5, plainSize) != 0)
            return -1;
        if (!s.recvAny) {
            s.recvAny = true;
            s.recvMax = seq;
            s.recvMask = 1;
        } else if (seq > s.recvMax) {
            const u32 shift = seq - s.recvMax;
            s.recvMask = shift >= 64 ? 1u : ((s.recvMask << shift) | 1u);
            s.recvMax = seq;
        } else {
            s.recvMask |= 1ull << (s.recvMax - seq);
        }
        return static_cast<i32>(plainSize);
    }

    void maintain(f64 now) {
        for (size_t i = 0; i < m_sessions.size();) {
            Session& s = m_sessions[i];
            if (!s.established && s.initiator) {
                if (now - s.created > kHandshakeGiveUp) { // nobody answers (or the secret differs): forget it, the next send tries again
                    MEALKIT_WARN("Encrypted handshake with %s timed out (peer without encryption, or another room secret?)",
                                 s.peer.toString().c_str());
                    erase(i);
                    continue;
                }
                if (now - s.lastHello >= kHelloInterval) sendHello(s, now);
            } else if (s.proven ? now - s.lastRx > kIdleExpire : now - s.created > kHandshakeGiveUp) {
                erase(i);
                continue;
            }
            ++i;
        }
    }

    std::unique_ptr<Transport> m_inner;
    u8 m_roomKey[32] = {};
    std::vector<Session> m_sessions;
};

} // namespace

std::unique_ptr<Transport> withEncryption(std::unique_ptr<Transport> inner, const std::string& roomSecret) {
    if (!inner) return nullptr;
    return std::make_unique<SecureTransport>(std::move(inner), roomSecret);
}

} // namespace mealkit::net
