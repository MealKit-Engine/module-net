// Private to module-net: the session internals shared by Lockstep*.cpp (wire format, peers, tick slots, and
// LockstepSession::Impl). Lockstep.cpp has the tick/delay core and the public API; LockstepHost.cpp, LockstepClient.cpp,
// LockstepMigration.cpp and LockstepVoice.cpp have the host side, the client side, host migration and the voice channel.
#pragma once

#include "mealkit/net/Lockstep.h"

#include "mealkit/net/Secure.h"

#include "mealkit/core/Compress.h"
#include "mealkit/core/Hash.h"
#include "mealkit/core/Log.h"
#include "mealkit/core/Profile.h"

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <deque>
#include <memory>
#include <random>
#include <string>
#include <vector>

namespace mealkit::net {
namespace detail {

inline constexpr u32 kMagic = 0x52545341u; // "ASTR"
inline constexpr u32 kMaxVoicePacket = 480; // one voice packet: slot, sequence and an Opus frame (voice::kMaxPacket is 403)
inline constexpr u32 kMaxPacket = 1170;    // size that doesn't fragment on internet paths, and the EOS P2P limit (EOS_P2P_MAX_PACKET_SIZE)
inline constexpr f64 kKeepAliveInterval = 1.0 / 30.0;
inline constexpr f64 kLobbyInterval = 0.5;
inline constexpr f64 kConnectInterval = 0.25;
inline constexpr f64 kStartResendInterval = 0.1;
inline constexpr f64 kChatResendInterval = 0.1;
inline constexpr f64 kTimeout = 10.0;
inline constexpr f64 kStallReport = 0.15;     // when confirmation stalls this long, report who we're waiting for
inline constexpr f64 kHostSilence = 0.3;      // client: if no host bundle for this long, wait for the host
inline constexpr f64 kDelayCheckInterval = 1.0; // host: interval for rechecking input delay
inline constexpr f64 kDelayChangeInterval = 3.0; // host: after changing input delay, until the next change
inline const u32 kDelayCommandType = static_cast<u32>(fnv1a("mealkit.net.InputDelay")); // engine confirmed command (a name that doesn't collide with game commands)
inline const u32 kPresenceCommandType = static_cast<u32>(fnv1a(kPresenceCommand)); // connect/disconnect (Lockstep.h)
inline constexpr u32 kSnapshotChunk = 1100;      // data per snapshot packet (within kMaxPacket with the header)
inline constexpr u32 kSnapshotWindow = 32 * kSnapshotChunk; // amount sent ahead without acknowledgement
inline constexpr f64 kSnapshotResend = 0.25;     // if acknowledgement doesn't advance for this long, resend from the acknowledged point
inline constexpr u32 kCaughtUpTicks = 2;
// The largest join snapshot taken from a host: sizes in packets are not to be trusted with an allocation
inline constexpr u32 kMaxSnapshotBytes = 256u << 20;
inline constexpr u32 kMaxDelayTicks = 30;
inline constexpr f64 kStaleConnection = 1.0;     // host: a connection silent this long is replaced by a reconnect with the same name         // client: caught up when within this of the confirmed end
inline constexpr u32 kMaxTicksPerPacket = 32;
inline constexpr u32 kNoTick = 0xFFFFFFFFu;
inline constexpr u32 kMaxPendingCommands = 256; // host: commands waiting for a tick
inline constexpr u32 kMaxOutCommands = 64;      // client: commands not yet acknowledged by the host
inline constexpr u32 kMaxOutChat = 16;          // client: chat not yet acknowledged by the host
inline constexpr u32 kMaxRelayLog = 64;         // host: chat not yet acknowledged by everyone
// Host migration (docs/DECISIONS.md 2026-10-28)
inline constexpr f64 kSuccessionInterval = 1.0; // host: interval for sending the succession list
inline constexpr f64 kHostLost = 3.0;           // client: if the host is silent this long while the match is flowing, hand over to the successor (lobby/loading use kTimeout)
inline constexpr f64 kMigrateHold = 1.0;        // new host: time to wait for other peers' further confirmed ticks (doesn't confirm on its own meanwhile)
inline constexpr f64 kTickRequestInterval = 0.1;
inline constexpr f64 kPassRepeat = 3.0;         // former host: how long HostPass is repeated (those who have it ignore it)
inline constexpr f64 kPassInterval = 0.2;
inline constexpr f64 kUpdateGap = 0.5;          // client: if the gap between updates is longer than this (I was stalled), that time isn't counted as silence

// Whether a peer computes the same simulation: its determinism group, or a pair verified to give the same per-tick hashes
// (docs/CHANGELOG.md "Browser determinism check"): the browser build (wasm) and Linux x64 Clang
inline bool sameSimulationGroup(const std::string& group, const std::string& platform) {
    if (group == determinismGroup()) return true;
    const auto browser = [](const std::string& g, const std::string& p) { return g == "clang-other" && p == "web"; };
    const auto linuxClang = [](const std::string& g, const std::string& p) { return g == "clang-x64" && p == "linux"; };
    const std::string myGroup = determinismGroup(), myPlatform = platformName();
    return (browser(group, platform) && linuxClang(myGroup, myPlatform)) ||
           (linuxClang(group, platform) && browser(myGroup, myPlatform));
}
// Away and back (docs/DECISIONS.md 2027-01-02)
inline constexpr f64 kAbsence = 2.5;            // no update for this long: the others may have gone on without me
inline constexpr f64 kRejoinTry = 1.0;          // coming back: time for one address to answer before the next one is asked
inline constexpr f64 kRejoinGiveUp = 15.0;
inline constexpr f64 kMaxAwayPause = 60.0;
inline constexpr u32 kUnknownSeq = 0xFFFFFFFFu; // new host: this peer's command/chat numbers aren't known yet (start from the first received)

enum class Packet : u8 {
    ConnectRequest = 1,
    ConnectAccept,
    ConnectReject,
    Lobby,
    Start,
    Input,
    Bundle,
    Disconnect,
    Chat,      // client → host: chat to send + acknowledgement of received chat
    ChatRelay, // host → client: everyone's chat + acknowledgement of sent chat
    Roster,    // host → client: roster during the match (same shape as the lobby signal: name/ping, doesn't return to the lobby)
    Snapshot,    // host → late joiner: compressed world snapshot chunk [match][offset u32][size u16][bytes]
    SnapshotAck, // late joiner → host: number of bytes received contiguously from the start
    Succession,  // host → client: succession list [count u8]{index u8, connected u8 (bits 1..: guest number), token u64, name, ip u32, port u16, user id u64} (host itself first)
    Handoff,     // host → client: the host is leaving, hand over per the succession list (instead of Disconnect)
    TickRequest, // new host → client: [match][from this tick] send me the confirmed ticks you have
    TickFill,    // client → new host: [match][first tick u32][count u8] per tick kMaxPlayers × input + commands
    Voice,       // voice chat packet, opaque to the session: [slot u8][...]. Client → host (slot ignored), host → client (slot = speaker). Never touches the match
    VoiceMute,   // host → client: "you are muted in voice chat", repeated every second while it holds; no packet for 3.5 s means unmuted
    HostPass,    // host → client, lobby: another player is the host from now on. A succession list with the new host first and the old one second
    Away,        // client → host, host → client: my app goes to the background [match][time ms][seconds the match waits for a host, f32]. Over with the first input or bundle sent later
    Dropped,     // host → someone whose inputs arrive but who isn't in the room any more: [time ms of that input]. They come in again
    Moved,       // client or new host → a host that was away and has been replaced: [player who is the host]
};
using Reject = RejectReason;

inline constexpr u8 kMemberReady = 1;
inline constexpr u8 kMemberHost = 2;
inline constexpr u8 kMemberInputShift = 2; // bits 2..3: InputKind
inline constexpr u8 kMemberInputMask = 3;
inline constexpr u8 kMemberSeated = 16; // same in every entry: the room keeps its player order when a match starts (movePlayer, passHost)

inline constexpr u8 kMemberGuest = 32; // plays on another member's PC: the owners' indices follow at the end of the packet

inline u8 inputBits(InputKind kind) { return static_cast<u8>(static_cast<u8>(kind) << kMemberInputShift); }
inline InputKind inputOf(u8 flags) {
    const u8 v = (flags >> kMemberInputShift) & kMemberInputMask;
    return v <= static_cast<u8>(InputKind::Touch) ? static_cast<InputKind>(v) : InputKind::KeyboardMouse;
}

inline u32 toMs(f64 seconds) { return static_cast<u32>(seconds * 1000.0) + 1; } // 0 means "none"

inline const char* rejectText(Reject r) {
    switch (r) {
    case Reject::Version: return "Host runs a different game version";
    case Reject::Platform: return "Host runs a build for another platform or compiler";
    case Reject::Full: return "Session is full";
    case Reject::InProgress: return "Match already in progress";
    case Reject::Content: return "Host uses different game data";
    case Reject::Input: return "Host only takes players with its input kind";
    case Reject::Crossplay: return "Crossplay is off and the host runs another operating system";
    case Reject::Kicked: return "The host removed you from the room";
    case Reject::None: break;
    }
    return "Connection rejected";
}

// LobbyMember::person: the platform's id, else a hash of the install id (which only the host may see: it is what keeps a removed player out)
inline u64 personOf(u64 userId, u64 install) {
    if (userId != 0) return userId;
    if (install == 0) return 0;
    // One way: half of the hash's bits are thrown away, so many install ids give the same person
    Hasher h;
    h.word(0x6D6B706572736F6Eull); // "mkperson"
    h.word(install);
    Hasher folded;
    folded.word((h.value ^ (h.value >> 32)) & 0xFFFFFFFFull);
    const u64 person = folded.value;
    return person ? person : 1;
}

// What the room knows a player by. Everyone gets everyone's in the succession list (a new host has to recognize who comes back), so it is
// a one-way hash of the token, which a client shows only to the host: nobody can come back as someone else with what is in the list. 0 stays 0
u64 seatKey(u64 token);

struct Writer {
    u8 data[kMaxPacket];
    u32 size = 0;
    bool ok = true;

    template <class T>
    void put(const T& v) {
        bytes(&v, sizeof(T));
    }
    void bytes(const void* p, u32 n) {
        if (size + n > kMaxPacket) {
            ok = false;
            return;
        }
        std::memcpy(data + size, p, n);
        size += n;
    }
    void text(const std::string& s) { // u8 length + bytes (up to 255 bytes)
        const u32 n = std::min<u32>(static_cast<u32>(s.size()), 255);
        put(static_cast<u8>(n));
        bytes(s.data(), n);
    }
};

struct Reader {
    const u8* data;
    u32 size;
    u32 pos = 0;
    bool ok = true;

    Reader(const u8* d, u32 s) : data(d), size(s) {}
    u32 remaining() const { return pos <= size ? size - pos : 0; }
    template <class T>
    T get() {
        T v{};
        bytes(&v, sizeof(T));
        return v;
    }
    void bytes(void* out, u32 n) {
        if (n > remaining()) {
            ok = false;
            std::memset(out, 0, n);
            return;
        }
        std::memcpy(out, data + pos, n);
        pos += n;
    }
    std::string text(u32 maxBytes) {
        const u8 n = get<u8>();
        std::string s(n, '\0');
        bytes(s.data(), n);
        return ok ? clampUtf8(s, maxBytes) : std::string();
    }
};

inline void header(Writer& w, Packet type) {
    w.put(kMagic);
    w.put(static_cast<u8>(type));
}

struct HashEntry {
    u32 tick = kNoTick;
    u64 hash = 0;
};

struct Slot {
    u32 tick = kNoTick;
    u32 mask = 0; // bits of players whose input arrived
    bool complete = false;
    TickInputs inputs{};
};

// Another player on a peer's PC (session::Session::setLocalPlayers). Shares the peer's connection, readiness and fate
struct Guest {
    u8 player = session::kNoPlayer; // kNoPlayer: no place in the room (yet)
    std::string name;
    std::vector<u8> loadout;
    bool ownLoadout = false; // my own guests: false = a copy of my loadout
};

struct Peer {
    Address address;
    u8 playerId = 0;
    std::vector<Guest> guests; // host: the others on this client's PC, all with a place
    u32 mask() const { // host: bits of everyone on this client's PC
        u32 bits = 1u << playerId;
        for (const Guest& g : guests) bits |= 1u << g.player;
        return bits;
    }
    f64 lastRecv = -1.0;
    f64 lastSend = -1.0;
    f64 lastControlSend = -1.0; // join request / lobby / start packets
    f64 lastChatSend = -1.0;
    bool started = false;       // host: whether this client acknowledged the start
    u32 inputNext = 0;          // host: next tick of inputs received contiguously from this client
    u32 bundleNext = 0;         // host: first confirmed tick this client hasn't received yet
    u32 echoTime = 0;           // the peer's time to echo back for RTT measurement
    u32 commandNext = 0;        // host: next number of commands received from this client
    f32 rttMs = 0.0f;           // host: round-trip time with this client (exponential average)
    u32 hostEcho = 0;           // client: time sent by the host (echoed back so the host measures the round trip)
    std::vector<u8> loadout;    // host: this client's match start data received in the lobby
    std::string name;           // host: lobby name
    bool ready = false;         // host: lobby ready
    InputKind input = InputKind::KeyboardMouse; // host: input device sent in the lobby signal
    u32 chatNext = 0;           // host: next number of chat received from this client
    bool voiceMuted = false;    // host: this client's voice is not forwarded (setVoiceMuted)
    f64 voiceMuteSent = -10.0;  // host: when the mute notice last went out
    u32 relayNext = 0;          // host: next number of relayed chat this client acknowledged
    bool chatAckDirty = false;  // host: needs to acknowledge received chat
    f64 chatCredit = kMaxOutChat; // host: lines this client may still send; a well-behaved one never uses them up
    f64 chatCreditAt = 0.0;
    u64 token = 0;              // host: seatKey of this client's session token (finds the same slot on reconnect)
    u64 install = 0;            // host: this client's install id (kickPlayer)
    u8 rejoins = 0;             // host: how often this client came in again by itself (its number in ConnectRequest)
    f64 awayUntil = 0.0;        // the match waits for this peer until then (0: not away)
    u32 awayTime = 0;           // the peer's time when it left
    u64 person = 0;             // host: LobbyMember::person
    // Host, late join: receiving the snapshot (late && !started) or catching up on confirmed ticks (catchUp)
    bool late = false;
    bool catchUp = false;
    std::shared_ptr<const std::vector<u8>> snapshot; // compressed snapshot (after provideSnapshot)
    u32 snapshotTick = kNoTick;
    u32 snapshotRaw = 0;        // size before compression
    u32 snapshotCount = 0;      // player count/connections at the snapshot tick (carried in the start packet)
    u32 snapshotConnected = 0;
    u32 snapshotAcked = 0, snapshotSent = 0;
    f64 snapshotProgress = 0.0;
    HashEntry reported[kTickWindow];
    // New host: heard from this peer after host migration; the end of the confirmed ticks that peer has
    bool heard = true;
    u32 clientFinal = 0;
};

// One line of the succession list (host migration)
struct Successor {
    u8 player = 0;
    bool connected = true;
    u64 token = 0;
    std::string name;
    Address address;
    u8 guest = 0; // 0: that PC's first player, 1..: its other players (same token). Listed after the first players
};

// Host: someone who disconnected mid-match (gets the same slot on rejoin)
struct Departed {
    u8 playerId = 0;
    u64 token = 0;
    std::string name;
    u8 guest = 0; // as in Successor
    u64 install = 0; // their install id: with one, the name alone doesn't get the slot (0: unknown, e.g. after host migration)
};

// Host: someone the host removed (kickPlayer). The install id and the token keep that game out, the address answers what it still sends
struct Kicked {
    u64 install = 0;
    u64 token = 0;
    Address address;
};

struct Command {
    u32 seq = 0;   // client: send sequence number
    u8 player = 0; // host: player who sent it / client: local index (0 = me, 1.. = my guests)
    u8 size = 0;
    u8 data[kMaxCommandBytes];
};

inline bool isEngineCommand(const Command& c) {
    if (c.size < 5) return false;
    u32 type = 0;
    std::memcpy(&type, c.data, 4);
    return type == kDelayCommandType || type == kPresenceCommandType;
}

struct OutChat { // client: my chat not yet acknowledged by the host
    u32 seq = 0;
    std::string text;
};

struct RelayChat { // host: chat distributed to everyone (in number order)
    u32 index = 0;
    u8 player = 0;
    std::string name;
    std::string text;
};

} // namespace detail
using namespace detail; // these names are the vocabulary of every Lockstep*.cpp

struct LockstepSession::Impl {
    SessionState state = SessionState::Idle;
    std::string endReason;
    bool host = false;
    bool offline = false;
    bool replay = false;               // startReplay: inputs come from replayInputs
    std::vector<TickInputs> replayInputs;
    std::vector<u64> replayHashes;     // hashes after running replayInputs[t] (not compared if empty)
    bool netStarted = false;
    std::unique_ptr<Transport> transport;
    std::vector<Peer> peers; // host: clients (in player index order) / client: [0] = host

    u32 maxPlayers = 1;
    u32 playerCount = 1;
    u32 lobbyCount = 0;
    u8 localPlayer = 0;
    std::vector<Guest> guests; // the other players on this PC (setLocalPlayers); those with a place come first
    u32 localSeats() const;    // me and my guests who have a place
    u8 localSeat(u32 index) const { return index == 0 ? localPlayer : guests[index - 1].player; }
    u32 localMask() const;
    bool dedicated = false;             // host: a headless server that holds slot 0 without playing (hostDedicated)
    u64 seed = 0;
    u32 matchData = 0;
    u32 inputDelay = 3;
    u64 contentHash = 0;
    u64 contentParts[static_cast<u32>(ContentPart::Count)] = {};
    std::vector<PackInfo> packs; // mounted packs (rejection text)
    u64 simVersion = 0;      // buildId() if 0
    std::string gameVersion;
    RejectInfo rejectInfo;   // client: why we were rejected
    bool acceptOtherBuilds = false;
    NetConditions conditions;
    bool encrypt = true;      // direct UDP only (host/join); Steam, EOS and other transports given to hostWith/joinWith are left as they are
    // Voice channel (voice module): packets wait in their own queue and go out after everything the match needs this update
    struct OutVoice {
        Address to;
        u32 size = 0;
        u8 data[kMaxVoicePacket];
    };
    std::function<void(const u8*, u32)> voiceHandler;
    std::deque<OutVoice> voiceOut;
    u64 voiceSent = 0, voiceRecv = 0;
    f64 voiceMuteSeen = -10.0; // client: when the host's mute notice last arrived
    u8 voiceGroup[kMaxPlayers] = {}; // host: the group each player is in (setVoiceGroup); channel 1 goes only to the sender's group
    static constexpr u32 kVoiceChannelIndex = 3; // packet[3]: 0 = everyone, 1 = the sender's group
    bool voiceMutedNow() const { return now - voiceMuteSeen < 3.5; }
    void queueVoice(const Address& to, const u8* packet, u32 size, u8 slot);
    void flushVoice();
    void voiceReceive(const Address& from, Reader& r, bool hostSide);
    std::string roomSecret;   // mixed into the encrypted handshake; empty = open room
    AutoDelay autoDelay;
    f64 lastDelayCheck = 0.0, lastDelayChange = 0.0;
    bool delayChangePending = false; // host: the delay change command sent hasn't executed yet
    PlayerInput lastLocalInput[session::kMaxLocalPlayers]; // fills empty ticks when the delay grows
    u32 matchIndex = 0; // number of matches started (decided by the host, announced via start/lobby packets)

    Slot slots[kTickWindow];
    u32 finalNext = 0;    // end of confirmed ticks (unconfirmed from this tick)
    u32 executedNext = 0; // next tick to run

    PlayerInput localInputs[kTickWindow][session::kMaxLocalPlayers]; // by local index, client: kept until the host acknowledges
    std::deque<Command> outCommands;      // client: kept until the host acknowledges (re-sent in every input packet)
    u32 nextCommandSeq = 0;
    std::vector<Command> pendingCommands; // host: in received order, put in the next confirmed tick
    std::vector<u8> localLoadout;
    std::vector<u8> loadouts[kMaxPlayers]; // confirmed match start data
    u32 localSubmittedNext = 0;
    u32 hostInputAckNext = 0;

    // Round-trip time/stalls (network display for players, automatic input delay adjustment)
    u32 playerPing[kMaxPlayers] = {};
    u32 waitMask = 0;
    f64 lastFinalize = 0.0; // host: time finalNext last advanced
    f64 lastBundle = 0.0;   // client: last bundle received

    // Lobby
    std::string localName;
    bool localReady = false;
    InputKind localInput = InputKind::KeyboardMouse;
    bool sameInputOnly = false; // host: reject joiners with another input kind
    bool crossplay = true;      // false: peers on another OS are rejected
    std::vector<LobbyMember> members; // host: rebuilt every update / client: from lobby signals
    std::vector<f64> memberSeen;      // client: last receive time per member (removes people who left)
    u32 memberCursor = 0;             // host: if not everything fits in a lobby signal, the next signal starts here

    // Chat
    std::vector<ChatMessage> chatLog;
    u32 chatSerial = 0;
    f64 lastLocalChat = -1e9;
    std::deque<OutChat> outChat;   // client
    u32 nextChatSeq = 0;           // client
    u32 relayExpected = 0;         // client: next relay number to receive
    bool relayStarted = false;     // client: received the first relay packet
    bool relayAckDirty = false;    // client
    f64 lastChatSend = -1.0;       // client
    std::deque<RelayChat> relayLog; // host
    u32 relayEnd = 0;               // host: next relay number

    // Late join/reconnect
    u64 localToken = 0;                 // this session object's token (survives reset)
    u64 installId = 0;                  // setInstallId (survives reset)
    u64 userId = 0;                     // setUserId (survives reset)
    u32 connected = 0;                  // connection bits as of executed ticks
    u32 requiredFrom[kMaxPlayers] = {}; // host: waits for this player's input from this tick (kNoTick: doesn't wait, empty input)
    u32 width = 1;                      // host: number of players carried in bundles (highest index ever used + 1)
    std::vector<Departed> departed;     // host
    std::vector<Kicked> kicked;         // host
    bool snapshotWanted = false;        // host: asks the game for a snapshot
    std::deque<TickInputs> joinLog;     // host: confirmed ticks to send to catching-up players (including those pushed out of the ring buffer)
    u32 joinLogBase = 0;
    bool joinLogging = false;
    bool late = false;                  // client: joined mid-match and not caught up yet (can't take over as host)
    u32 joinTick = 0;                   // client: the snapshot's tick (0 if from the start)
    u32 joinRaw = 0, joinCompressed = 0;
    std::vector<u8> joinBuffer;         // client: compressed snapshot being received (full size, chunks filled out of order)
    std::vector<bool> joinChunks;       // client: received chunks
    u32 joinPrefix = 0;                 // client: bytes received without gaps from the start (acknowledged to the host)
    std::vector<u8> joinSnapshot;       // client: decompressed snapshot (taken by the game)
    bool catchingUp = false;            // client

    // Host migration
    u8 hostPlayer = 0;                  // current host's player index
    std::vector<Successor> successors;  // client: the succession list last sent by the host (including the host, in send order)
    f64 lastSuccession = -1.0;          // host
    f64 migrateHold = 0.0;              // new host: waits until this time for further confirmed ticks (0 = done)
    f64 lastTickRequest = -1.0;         // new host
    f64 lastUpdate = -1.0;              // client: time of the last update
    bool matchFlowing = false;          // client: ticks have arrived in bundles this match (use the short host timeout)
    u32 migrations = 0;
    u16 port = 0;                       // direct UDP: my socket's
    bool seated = false;                // the lobby's order holds in the match too (without it the host becomes player 0)
    std::vector<u8> passPacket;         // former host: the HostPass it sent, repeated for kPassRepeat and then to anyone who still writes to it as the host
    std::vector<Address> passTargets;
    f64 passStart = 0.0, passSent = 0.0;

    // Away and back
    f64 awayPause = 5.0;                // setAwayPause
    f64 absentUntil = 0.0;              // after an absence: until the host answers I don't take over, and may learn that I was replaced (0: no)
    u32 absentAt = 0;                   // my time when I came back
    u8 rejoins = 0;
    std::vector<Address> rejoinTo;      // who may be the host now. Not empty while coming in again (Connecting)
    u32 rejoinAt = 0;
    f64 rejoinTried = 0.0, rejoinStart = 0.0;
    bool rejoinWanted = false;          // LockstepSession::update starts over with rejoinTo
    bool returned = false;              // setAway(false), for the next update
    bool awayNow = false;               // between setAway(true) and setAway(false)

    HashEntry hashes[kTickWindow];
    u32 latestHashTick = kNoTick;
    u64 latestHash = 0;
    bool desynced = false;
    u32 desyncTick = 0;

    f64 now = 0.0;
    bool sendPending = false;
    SessionStats stats;
    f64 statsWindowStart = 0.0;
    u64 sentBytes = 0;
    u64 recvBytes = 0;

    u32 allMask() const { return (1u << playerCount) - 1u; }
    // Host: players whose input is needed to confirm this tick (disconnected or still catching up players get empty input)
    u32 needMask(u32 tick) const;
    Slot& slot(u32 tick) { return slots[tick % kTickWindow]; }
    const Slot& slot(u32 tick) const { return slots[tick % kTickWindow]; }
    u8 matchByte() const { return static_cast<u8>(matchIndex); } // input/bundle packets: drops late packets from the previous match

    Slot& claim(u32 tick);

    // Oldest tick still needed. If the ring buffer gets kTickWindow or more ahead of it, it would overwrite, so don't accept.
    u32 windowLow() const;
    bool inWindow(u32 tick) const { return static_cast<u64>(tick) + 1 < static_cast<u64>(windowLow()) + kTickWindow; } // a tick near 2^32 must not wrap

    void beginRunning();

    u32 desiredDelay() const;

    // Host: when round-trip time changes mid-match, sends an engine command that changes the delay (increase as much as needed at once, decrease by 1 tick when more than 2 ticks remain)
    void adjustDelay();

    bool queueDelay(u32 next);

    // Changed right after all peers run the same tick (the tick containing the delay command). The next submission is (tick + new delay)
    void applyDelay(u32 tick, u32 next);

    void rttSample(Peer& p, u32 echo);

    bool finalize();

    // New host: other peers may have further confirmed ticks. Done once heard from everyone and all those ticks received, or kMigrateHold elapses
    bool holding();

    // Host: puts waiting commands in this tick. Player index → received order; on overflow that player's rest go to the next tick (order kept)
    void packCommands(TickInputs& in);

    // Host: connect/disconnect engine command (sending player = that slot). Everyone processes it with applyPresence and the simulation at the same tick
    void queuePresence(u8 player, bool isConnected, const std::vector<u8>& loadout);

    void applyPresence(u8 player, bool isConnected, const u8* loadout, u32 size);

    // Inputs of a confirmed tick: ring buffer, or joinLog if already pushed out
    const TickInputs* finalized(u32 tick) const;

    // Host, mid-match: continues without disconnected players (their slot gets empty input, same slot on rejoin)
    void dropPeer(size_t index, const char* why);

    void send(const Address& to, const Writer& w);

    void end(const char* reason);

    void flagDesync(u32 tick, u32 player, u64 hostHash, u64 peerHash);

    Peer* findPeer(const Address& a);

    std::string displayName(const std::string& name, u8 player) const;

    void addChat(u8 player, const std::string& name, const std::string& text);

    // ---------------- Host ----------------

    // Smallest empty player index (reuses the index of someone who left the lobby)
    u8 freePlayerId() const;
    // Host: bits of the places someone has now (a dedicated server's own too), and how many players that is
    u32 seatMask() const;
    u32 seatCount() const;
    // Host: gives the players on this client's PC places, as far as the room has space. True if anything about the places changed
    bool seatGuests(Peer& p, const std::vector<Guest>& wanted);
    void seatOwnGuests();
    std::vector<u8> guestLoadout(const Guest& g) const { return g.ownLoadout ? g.loadout : localLoadout; }
    // Client: my guests' places as the host sent them
    void readGuestSeats(Reader& r);
    void writeGuestSeats(Writer& w, const Peer& p) const;

    // Lobby: the index for someone who comes in. Their old one if they left mid-match and it's free, else the smallest that nobody has
    u8 lobbyPlayerId(u64 token, u8 guest = 0);

    bool isKicked(const Address& from, u64 token, u64 install) const;

    void sortPeers();

    void rebuildMembers();

    void sendAccept(const Peer& p);

    u64 mySimVersion() const { return simVersion ? simVersion : buildId(); }

    void sendReject(const Address& to, Reject reason, u32 contentMask = 0);

    // Lobby signal: count + per person (index, ready, name, loadout). If not everything fits, the next signal continues
    void sendLobby(const Peer& p, Packet type = Packet::Lobby);

    void sendStart(const Peer& p);

    void sendBundle(Peer& p);

    // Host → client: relayed chat not yet acknowledged + acknowledgement of received chat
    void sendChatRelay(Peer& p);

    void relayChat(u8 player, const std::string& name, const std::string& text);

    void hostChat();

    // Mid-match join: disconnected players (same token, otherwise same name and install id) get their slot, otherwise an empty slot. Ask the game for a snapshot and send from the next update
    Peer* acceptLate(const Address& from, u64 token, u64 install, const std::string& name, const std::vector<u8>& loadout, const std::vector<Guest>& wanted);

    // Host → late joiner: unacknowledged snapshot chunks up to the window size. If acknowledgement stalls, resend from the acknowledged point
    void sendSnapshot(Peer& p);

    void hostReceive(const Address& from, Reader& r, Packet type);

    // Host: someone who came into the running match and hasn't caught up yet (no inputs from them): can't take over
    bool joining(const Peer& p) const { return state == SessionState::Running && p.late && requiredFrom[p.playerId] == kNoTick; }

    // Host → client: succession list (me, then connected clients and players disconnected mid-match, in slot order; peers
    // still joining are listed like disconnected ones, so nobody hands over to them). If not everything fits, only the front part
    void sendSuccession();

    // Host, lobby: hands the room to this client and goes on as a client in the same place
    void passTo(size_t index);

    // New host: asks the peer with the furthest confirmed tick for the missing ticks
    void requestTicks();

    void hostUpdate();

    // Ticks all catching-up players received are dropped. If nobody is catching up, stop keeping them
    void trimJoinLog(bool needed);

    // ---------------- Away and back (LockstepMigration.cpp) ----------------

    // update: time in which I didn't run isn't the others' silence
    void noteAbsence();
    void sendAway();
    Impl* renewed() const;
    void awayReceive(Peer& p, Reader& r);
    // An input or bundle the peer sent at this time: back, if it left before that
    void heardFrom(Peer& p, u32 time);
    // The others may go on without me: come in again, first asking `first`
    void wantRejoin(const Address& first);
    void sendDropped(const Address& to, u32 echo);
    void sendMoved(const Address& to);

    // ---------------- Client ----------------

    void sendConnect();

    void sendInput();

    // Client → host: my unacknowledged chat + acknowledgement of received relays
    void clientChat();

    // The host went back to the lobby (after the results screen): end the match and choose ready again
    void enterLobbyFromMatch();

    // ---------------- Host migration ----------------

    // Next host from the succession list: the first connected one excluding the current host
    const Successor* nextHost() const;

    bool canMigrate() const;

    // The host left/went silent: attach to the next person on the succession list or become the host myself
    void migrate(const char* why);

    // Client, lobby: my place as the succession list has it (the host may have moved me: the accept packet that says so can come later)
    void takeSeat();

    // Client: the host passed the room on (HostPass; successors has the new host first)
    void followPass();

    // Former host: HostPass again
    void repeatPass();

    void becomeHost(u8 oldHost);

    // Client → new host: confirmed ticks I have (from from, as many as fit in the packet)
    void sendTickFill(u32 from);

    void clientReceive(const Address& from, Reader& r, Packet type);

    // The whole snapshot is received: catch up with confirmed inputs from that tick (the game loads the world via takeJoinSnapshot)
    void startLate();

    void clientUpdate();
};

} // namespace mealkit::net
