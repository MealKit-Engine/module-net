#pragma once

#include "mealkit/net/Transport.h"

#include <memory>
#include <string>

// Packet authentication and encryption for direct UDP (ROADMAP "Deferred features" #1, docs/DECISIONS.md 2026-12-02 "Packet encryption").
// A wrapper over the transport layer like withConditions, so the lockstep session is unchanged and tick hashes don't move.
//   Handshake : X25519 with a fresh key pair per connection, started by the first packet sent to an address. The room secret (invite code or
//               password, empty for an open room) is mixed into the session keys and into the handshake tags, so someone without it can't pose
//               as the host or a player. An empty secret still gives encryption and tamper detection, but not protection from a man in the middle.
//               A handshake from an address that has a session replaces it only after a packet with the new keys: a forged address gets no keys.
//   Packets   : XChaCha20-Poly1305 (Monocypher) with the packet sequence number as nonce, one key per direction, a 64-packet replay window.
//   Cost      : kSecureOverhead bytes per packet (tag 1 + sequence 4 + MAC 16). Packets sent before the handshake finishes wait in a short queue.
// A peer that doesn't use it (or has another secret) never gets a packet through: plain packets are dropped on receipt. Steam and EOS relays
// protect the transport already and don't use this.
namespace mealkit::net {

inline constexpr u32 kSecureOverhead = 21;

std::unique_ptr<Transport> withEncryption(std::unique_ptr<Transport> inner, const std::string& roomSecret);

} // namespace mealkit::net
