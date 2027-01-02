#pragma once

#include "mealkit/core/Types.h"
#include "mealkit/net/Conditions.h"
#include "mealkit/net/Transport.h"
#include "mealkit/session/Session.h"

#include <functional>
#include <memory>
#include <string>
#include <vector>

// Deterministic lockstep session.
//
// All peers run the same simulation, and only per-tick player inputs are exchanged over the network.
// Bandwidth is independent of object count. The host is both a player and a relay:
//   1. When running tick T, each peer submits its input for tick T + inputDelay.
//   2. The host finalizes ticks for which all players' inputs have arrived and distributes them as bundles.
//   3. Only confirmed ticks can run. If input is late, the simulation pauses briefly while rendering continues.
// Packet loss is handled by redundant sending instead of retransmission (unacknowledged inputs are re-sent in every packet).
// Peers report the state hash of executed ticks, and the host compares them to detect desyncs.
// Confirmed commands (submitCommand): occasional commands of varying size (cheats, input delay changes, etc.). When a peer sends one, the host attaches it to the tick it confirms
// and distributes it with that tick's inputs (same redundant sending as inputs; client → host re-sends until acknowledged). Up to kCommandBytesPerTick per tick,
// overflow goes to the next tick. Order within a tick is player index → send order. Games use typed commands via mealkit/sim/Commands.h.
//
// One session runs multiple matches: lobby → startMatch → match (Running) → returnToLobby → lobby → ... (screen flow, game::MatchService).
// In the lobby, the host collects each person's name/ready/loadout and shows them to everyone. Chat is an out-of-tick message, so it isn't in input recordings.
//
// Late join/reconnect: if someone disconnects mid-match the match continues and that slot's input becomes empty. On rejoin (same session token or name)
// they get that slot; first-time joiners get an empty slot. The host gets a world snapshot of the current tick from the game (game::Simulation) (snapshotWanted →
// provideSnapshot), compresses it with LZ4, and sends it in pieces; the joiner fast-forwards from that tick with confirmed inputs to catch up (catchingUp). Others don't pause.
// Connects/disconnects are announced to the simulation at the same tick for everyone via the engine confirmed command (kPresenceCommand) (sim::readPresence).
//
// Host migration: the host sends the succession list (itself, clients, disconnected players: index/token/name/address) every second. When the host leaves (Handoff) or
// is silent for 3 seconds while the match flows (10 seconds in lobby/loading), the first connected one on the list excluding the old host becomes host, and the rest reconnect to its address.
// The new host spends 1 second receiving other peers' further confirmed ticks (TickRequest/TickFill), appends them, then continues confirming; the old host's slot gets a disconnect Presence.
// Away (a phone app in the background, setAway): the match waits for that player for setAwayPause seconds, then goes on without them, or with another host if
// it was the host. Whoever comes back after that, also from a longer hitch or a lost connection, joins the running match again by itself: the state is
// Connecting, then Running with a snapshot (joinTick), as for anyone who joins late.
// Direct UDP is only guaranteed on LAN since clients have never connected to each other (Steam/EOS use account ids, so anywhere).
namespace mealkit::net {

// Shared types live in the session module (mealkit/session/Session.h); these names keep engine-side net code unchanged
using session::ChatMessage;
using session::clampUtf8;
using session::ContentPart;
using session::forEachCommand;
using session::InputKind;
using session::inputKindName;
using session::kChatInterval;
using session::kChatLogSize;
using session::kCommandBytesPerTick;
using session::kInputBytes;
using session::kMaxChatBytes;
using session::kMaxCommandBytes;
using session::kMaxLoadoutBytes;
using session::kMaxNameBytes;
using session::kMaxPlayers;
using session::kPresenceCommand;
using session::kTickWindow;
using session::LobbyMember;
using session::PlayerInput;
using session::PackInfo;
using session::RejectInfo;
using session::RejectReason;
using session::SessionState;
using session::SessionStats;
using session::TickInputs;

using session::AutoDelay;
using session::buildId;
using session::delayForRtt;
using session::determinismGroup;
using session::platformName;

class LockstepSession final : public session::Session {
public:
    LockstepSession();
    ~LockstepSession();
    LockstepSession(const LockstepSession&) = delete;
    LockstepSession& operator=(const LockstepSession&) = delete;

    // Hash of game data (scene etc.). Set before host/join to reject connections from peers with different data.
    void setContentHash(u64 hash);
    u64 contentHash() const override;
    // Hash components (ContentPart order, Count items): tells what differs on rejection
    void setContentParts(const u64* parts);
    // Packs mounted here (id, version): a rejecting host sends them, and a rejected client says which ones differ from its own
    void setPacks(const std::vector<PackInfo>& packs);
    // This build's simulation version and game version (game::BuildInfo). Peers with a different simulation version are rejected (buildId if 0)
    void setBuild(u64 simVersion, const std::string& gameVersion);
    // Client: why the host rejected the connection (after Ended)
    const RejectInfo& rejectInfo() const override;
    // Host: accept peers with different executables too. Only for compiler comparison tests (mp_test -ClientExe). Desyncs may happen.
    void setAcceptOtherBuilds(bool accept);
    // Host: reject joiners whose input kind differs from the host's (project setting mixInputKinds off). Players already in the room stay
    void setSameInputOnly(bool sameOnly);
    // Player setting: false = only peers on the same OS (platformName). Either side turning it off is enough to reject
    void setCrossplay(bool allowed);
    bool crossplay() const override;
    // Network condition simulation (delay/jitter/loss, mealkit/net/Conditions.h): before host/join. For tests
    void setConditions(const NetConditions& conditions);
    // Direct UDP only (host/join; relays and other transports given to hostWith/joinWith are not wrapped), before host/join. On by default:
    // X25519 handshake, then every packet is encrypted and authenticated (mealkit/net/Secure.h). A peer with it off can't talk to one with it on.
    void setEncryption(bool enabled);
    bool encryption() const;
    // Invite code or password of the room, mixed into the encrypted handshake so only people who know it can join or pose as the host. Empty = open room
    void setRoomSecret(const std::string& secret);
    // Voice chat channel (the voice module; the session reads only two bytes of a packet: [slot u8][..][..][channel u8][...], at least 4 bytes). sendVoice queues one packet (the slot byte
    // is filled in by the host); queued packets go out after the match's own packets each update(), at most 64 wait. The handler gets every
    // packet that arrives, with packet[0] = the speaker's player index. Not sent offline, from a dedicated server, or outside lobby/match
    void setVoiceHandler(std::function<void(const u8* packet, u32 size)> handler);
    bool sendVoice(const u8* packet, u32 size);
    // Host only: stop forwarding (and hearing) one player's voice; the player is told and sendVoice refuses on their side. Not a sim command.
    // voiceMuted(): on the host, whether that player is muted; on a client, whether the host muted this client (the player argument is ignored)
    // Host only: which group (team) each player is in. Channel byte 1 ("team chat") is forwarded only to players in the sender's group; channel 0 goes to
    // everyone. The game decides the groups (from its own state) and calls this on the host; clients need not know them. All groups are 0 at the start
    void setVoiceGroup(u32 player, u8 group);
    void setVoiceMuted(u32 player, bool muted);
    bool voiceMuted(u32 player) const;
    u64 voiceBytesSent() const;     // wire bytes of voice packets sent and received so far (the voice bandwidth row)
    u64 voiceBytesReceived() const;
    // Host: automatic input delay adjustment (host's inputDelay is the initial value). The value changed mid-match is inputDelay()
    void setAutoDelay(const AutoDelay& autoDelay);
    // Host, mid-match: sends an engine command changing input delay to this value (from the same tick for everyone). For tests/game settings
    bool requestInputDelay(u32 ticks);

    // Solo play: uses the same code path without a network. startOffline goes straight to the match, openOffline starts at the lobby (start with startMatch)
    bool startOffline(u64 seed, u32 matchData);
    bool openOffline();
    // Reruns a recorded match (no network, only from Idle). Becomes Running immediately and canExecute is true only up to the recorded ticks.
    // My inputs/commands are discarded. If hashes are given, they're compared in tickExecuted and the first differing tick is reported as a desync (desynced/desyncTick)
    bool startReplay(u64 seed, u32 matchData, const std::vector<std::vector<u8>>& loadouts,
                     std::vector<TickInputs> inputs, std::vector<u64> hashes);
    bool isReplay() const override;
    u32 replayTicks() const override; // number of recorded ticks (0 if not a replay)
    // loopbackOnly: for same-PC tests (no firewall prompt)
    bool host(u16 port, u32 maxPlayers, u32 inputDelay, bool loopbackOnly = false);
    // Dedicated server: the same host, but it plays nobody. It keeps slot 0 (simulations see it as not connected from the first tick, its input isn't waited for),
    // isn't listed in the lobby, clients take slots 1..7 (maxPlayers is clamped to kMaxPlayers - 1) and there is no host migration: when it closes or dies the match ends
    // for everyone. It still runs the simulation (to confirm hashes and to snapshot for late joiners); what it submits through submitLocalInput is always empty input.
    bool hostDedicated(u16 port, u32 maxPlayers, u32 inputDelay, bool loopbackOnly = false);
    bool dedicated() const;
    bool join(const Address& hostAddress);
    // Create/join a room over another transport (Steam etc.)
    bool hostWith(std::unique_ptr<Transport> transport, u32 maxPlayers, u32 inputDelay);
    bool joinWith(std::unique_ptr<Transport> transport, const Address& hostAddress);
    // Match start data (per-player loadout, mealkit/game/Loadout.h): decided before the match. Clients send it in lobby signals (every second),
    // and the host confirms everyone's at startMatch and distributes it in the start packet. Size up to kMaxLoadoutBytes (false if over)
    bool setLocalLoadout(const void* data, u32 size) override;
    // Confirmed loadouts (after Running, per player index. Empty if not sent)
    const std::vector<u8>& loadout(u32 player) const override;
    // My name shown in the lobby (up to kMaxNameBytes) and ready. Clients send them in lobby signals (immediately when changed)
    void setLocalName(const std::string& name) override;
    const std::string& localName() const override;
    void setLocalReady(bool ready) override;
    bool localReady() const override;
    // My input device (sent in lobby signals, immediately when changed; the host's roster carries everyone's)
    void setLocalInputKind(InputKind kind) override;
    InputKind localInputKind() const override;
    // People in the lobby (player index order, including the host). During a match, the list at start
    const std::vector<LobbyMember>& lobbyMembers() const override;
    // A number this copy of the game keeps between runs (game::installId), before host/join: a player the host removed is known by it after
    // a restart, from any address. Only the host sees it; the others get LobbyMember::person, made from it. 0 = none
    void setInstallId(u64 id);
    // My platform user id (online::Service::localUserId), before an online room. The host knows everyone else's from where their packets come. 0 = none
    void setUserId(u64 id);
    // Several players on this PC (Session.h), also in a network room: they share this peer's connection. Joining needs room for all of them; a
    // dedicated server has none. Not possible while a match runs: the number is chosen in the lobby
    u32 localPlayerCount() const override;
    u8 localPlayerAt(u32 index) const override;
    bool setLocalPlayers(u32 count) override;
    void setLocalNameAt(u32 index, const std::string& name) override;
    bool setLocalLoadoutAt(u32 index, const void* data, u32 size) override;
    // Room management (Session.h). Kicked games are known by their install id, session token and address. passHost: the others are told who and where the new host
    // is, so between direct UDP peers it works where host migration does (they can reach each other)
    bool kickPlayer(u32 player) override;
    bool passHost(u32 player) override;
    bool movePlayer(u32 player, u32 to) override;
    // Direct UDP: the port my socket is on (a room that changed hosts is joined at the new host's). 0 for other transports
    u16 localPort() const;
    // Host only: lobby → running. Sends seed and matchData (match setting decided by the game) to everyone.
    void startMatch(u64 seed, u32 matchData) override;
    // Host only: running → lobby (after the results screen). Clients also return to the lobby and everyone's ready is cleared. The next startMatch is a new match
    void returnToLobby() override;
    u32 matchIndex() const override; // number of matches started (the first match is 1)
    // The program stops for a while: true right before, false right after (Window::setSuspendHandler). Tells the others, who wait for a moment
    void setAway(bool away);
    // Host: how long a match waits for a player whose app is in the background (0: not at all, up to 60 s)
    void setAwayPause(f64 seconds);
    // For transports that lose their connection for good (a relay): the match or lobby is left behind and the state is Connecting until rejoinWith
    // gives the new one. False where there is nothing to come back to
    bool connectionLost();
    void rejoinWith(std::unique_ptr<Transport> transport, const Address& hostAddress);
    // Call every frame: receive packets, confirm, send.
    void update(f64 now);
    void shutdown();
    // Closes the session (notifying peers) and returns to the start (Idle). Content hash, build settings, and name remain (leaving to the menu)
    void reset();

    SessionState state() const override;
    const char* endReason() const override;
    bool isHost() const override;
    bool isOffline() const override;
    u8 localPlayer() const override;
    u32 playerCount() const override;      // match player count (confirmed after Running)
    u32 lobbyPlayerCount() const override; // lobby player count
    u32 maxPlayers() const override;
    u64 seed() const override;
    u32 matchData() const override;
    u32 inputDelay() const override;

    bool canExecute(u32 tick) const override;
    const TickInputs& inputs(u32 tick) const override;
    // Call right after running tick T.
    void tickExecuted(u32 tick, u64 stateHash) override;
    // Players connected during the match (bit = player index, as of executed ticks: changes when connect/disconnect commands execute)
    u32 connectedMask() const override;
    // Host migration: when the host leaves (Handoff) or is silent for 3 seconds mid-match, the next person on the succession list takes over as host (isHost() changes).
    // hostAddress: the current host when a client (account id for Steam), successorAddress: the next host when host (to match the lobby owner)
    u32 hostMigrations() const override;
    Address hostAddress() const;
    Address successorAddress() const;

    // Late join (host): a snapshot is needed for the joiner. The game provides it between ticks with provideSnapshot(next tick to run, bytes)
    bool snapshotWanted() const override;
    void provideSnapshot(u32 tick, const std::vector<u8>& bytes) override;
    // Late join (client): the first tick of Running (0 if started from the beginning). The game takes the snapshot bytes once
    u32 joinTick() const override;
    bool takeJoinSnapshot(std::vector<u8>& out) override;
    // Catching up on confirmed ticks after joining: the game runs many per frame, and my input is sent only after catching up
    bool catchingUp() const override;
    // Submits local input for tick (executed tick + inputDelay).
    void submitLocalInput(u32 tick, const PlayerInput& input) override;
    void submitLocalInputs(u32 tick, const PlayerInput* inputs, u32 count) override;
    // Sends a confirmed command (only when Running, size 1..kMaxCommandBytes). It goes into the next tick the host confirms. false if the queue is full.
    bool submitCommand(const void* data, u32 size) override;
    bool submitCommandAt(u32 index, const void* data, u32 size) override;

    // Chat (lobby/mid-match, outside ticks): sends one line (cut to kMaxChatBytes). The host distributes to everyone in order, resending until acknowledged.
    // false for empty lines or sending faster than kChatInterval. Not included in input recordings/replays
    bool sendChat(const std::string& text) override;
    const std::vector<ChatMessage>& chatLog() const override; // in received order, the last kChatLogSize lines (including mine)

    bool desynced() const override;
    u32 desyncTick() const override;
    const SessionStats& stats() const override;
    // Per-player round-trip time to the host (ms, measured by the host during lobby/match and distributed to everyone. 0 for the host)
    u32 pingMs(u32 player) const override;
    // The match is stalled waiting for these players' inputs (bit = player index, only when stalled over 0.15 s).
    // Clients get the value the host reported; if the host's bundles haven't come for over 0.3 s, the host (bit 0)
    u32 waitingFor() const override;

private:
    void startRejoin(std::unique_ptr<Transport> transport, std::vector<Address> to);
    struct Impl;
    Impl* m;
};

} // namespace mealkit::net
