// Unit tests of the net module, built into the engine's mealkit_tests (engine repo builds only; docs/ENGINE_MODULES.md "Tests").
//   mealkit_tests --only net
#include <limits>
#include <atomic>

#include "mealkit/core/SystemRegistry.h"
#include "mealkit/core/Composition.h"
#include "mealkit/core/DetMath.h"
#include "mealkit/core/Hash.h"
#include "mealkit/core/Log.h"
#include "mealkit/core/Memory.h"
#include "mealkit/core/Random.h"
#include "mealkit/game/Gym.h"
#include "mealkit/game/InputRecord.h"
#include "mealkit/game/Scenario.h"
#if MEALKIT_TEST_FRONT // front end (bug reports, audio): not in the Linux/macOS headless build
#include "mealkit/game/BugReport.h"
#include "mealkit/platform/ProcessPool.h"
#include <chrono>
#include <thread>
#endif
#include "mealkit/core/Zip.h"
#include "mealkit/game/Loadout.h"
#include "mealkit/game/ProjectSettings.h"
#include "mealkit/game/Save.h"
#include "mealkit/game/Simulation.h"
#include "mealkit/jobs/Jobs.h"
#include "mealkit/core/Clock.h"
#include "mealkit/net/Lockstep.h"
#include "mealkit/net/Secure.h"
#include "mealkit/net/Rooms.h"
#include "mealkit/session/LocalSession.h"
#include "mealkit/platform/Socket.h"
#include "mealkit/core/Reflect.h"
#include "mealkit/core/TextFormat.h"
#include "mealkit/platform/Input.h"
#include "mealkit/platform/Pack.h"
#include "mealkit/platform/Paths.h"
#include "mealkit/platform/System.h"
#include "mealkit/sim/Commands.h"
#include "mealkit/sim/Movement.h"
#include "mealkit/sim/NavGrid.h"
#include "mealkit/sim/Pool.h"
#include "mealkit/sim/TickEvents.h"
#include "mealkit/sim/TickTimer.h"
#if MEALKIT_TEST_UI
#include "mealkit/game/FrameStats.h"
#endif

#include "TestRegistry.h"

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <cstring>

using namespace mealkit;

namespace {

MEALKIT_STRUCT(TestCommand) {
    MEALKIT_FIELD(u32, value, 0, "값");
    MEALKIT_FIELD(Vec3, where, {}, "위치");
};

MEALKIT_STRUCT(OtherCommand) {
    MEALKIT_FIELD(u8, flag, 0, "표시");
};

// Collects commands per confirmed tick of a session: "tick player value" lines
struct CommandLog {
    std::vector<std::string> lines;
    void collect(u32 tick, const net::TickInputs& in) {
        sim::forEachCommand(in, [&](const sim::Command& c) {
            if (TestCommand t; c.read(t)) lines.push_back(std::to_string(tick) + " " + std::to_string(c.player) + " " + std::to_string(t.value));
            else if (c.is<OtherCommand>()) lines.push_back(std::to_string(tick) + " " + std::to_string(c.player) + " other");
        });
    }
};

TEST_CASE(net, command_channel) {
    { // solo: sent commands go into the next confirmed tick, in send order
        net::LockstepSession s;
        TEST_CHECK(s.startOffline(1, 0));
        TestCommand a;
        a.value = 7;
        TEST_CHECK(sim::sendCommand(s, a) && sim::sendCommand(s, OtherCommand{}));
        TEST_CHECK(!s.submitCommand("x", 0) && !s.submitCommand(std::string(net::kMaxCommandBytes + 1, 'x').data(), net::kMaxCommandBytes + 1));
        s.submitLocalInput(1, {});
        CommandLog log;
        log.collect(0, s.inputs(0));
        log.collect(1, s.inputs(1));
        TEST_CHECK(log.lines.size() == 2 && log.lines[0] == "1 0 7" && log.lines[1] == "1 0 other");

        // Beyond the per-tick size, the rest go to the next tick
        for (u32 i = 0; i < 40; ++i) {
            TestCommand c;
            c.value = 100 + i;
            sim::sendCommand(s, c);
        }
        CommandLog more; // one command is 22 bytes (header 2 + type 4 + 16) → 11 per tick
        for (u32 t = 2; t < 6; ++t) {
            s.submitLocalInput(t, {});
            more.collect(t, s.inputs(t));
            TEST_CHECK(s.inputs(t).commandBytes <= net::kCommandBytesPerTick);
        }
        TEST_CHECK(more.lines.size() == 40 && more.lines.front() == "2 0 100" && more.lines.back() == "5 0 139");
        TEST_CHECK(more.lines[10] == "2 0 110" && more.lines[11] == "3 0 111");

        // Goes into the input recording too
        const std::string path = executableDirectory() + "/test_commands.rec";
        {
            game::InputRecordWriter w;
            TEST_CHECK(w.open(path, {1, 1, 0}, 0));
            for (u32 t = 0; t < 6; ++t) w.write(s.inputs(t), t);
        }
        game::InputRecording rec;
        std::string error;
        TEST_CHECK(game::loadInputRecording(path, rec, error) && rec.inputs.size() == 6);
        CommandLog replayed;
        for (u32 t = 0; t < 6; ++t) replayed.collect(t, rec.inputs[t]);
        TEST_CHECK(replayed.lines.size() == 42 && replayed.lines[0] == log.lines[0] && replayed.lines.back() == more.lines.back());
        removeFile(path);
    }
    { // host + client (UDP loopback): both see the same commands on the same tick
        constexpr u16 kPort = 27931;
        net::LockstepSession host, client;
        TEST_CHECK(host.host(kPort, 2, 2, true));
        TestCommand hostLoadout, clientLoadout; // match start data: sent in the lobby and confirmed by the start packet
        hostLoadout.value = 11;
        clientLoadout.value = 22;
        TEST_CHECK(game::setLoadout(host, hostLoadout) && game::setLoadout(client, clientLoadout));
        net::Address address;
        net::startup();
        TEST_CHECK(net::resolveAddress("127.0.0.1", kPort, address));
        net::cleanup();
        TEST_CHECK(client.join(address));
        const f64 deadline = nowSeconds() + 5.0;
        while (nowSeconds() < deadline && host.lobbyPlayerCount() < 2) {
            host.update(nowSeconds());
            client.update(nowSeconds());
        }
        host.startMatch(5, 0);
        constexpr u32 kTicks = 60;
        u32 next[2] = {0, 0};
        CommandLog logs[2];
        net::LockstepSession* sessions[2] = {&host, &client};
        while (nowSeconds() < deadline && (next[0] < kTicks || next[1] < kTicks)) {
            for (u32 i = 0; i < 2; ++i) {
                net::LockstepSession& s = *sessions[i];
                s.update(nowSeconds());
                while (next[i] < kTicks && s.canExecute(next[i])) {
                    const u32 t = next[i]++;
                    logs[i].collect(t, s.inputs(t));
                    s.tickExecuted(t, 0);
                    if (t == 5 || t == 9) { // client twice, host once
                        TestCommand c;
                        c.value = t * 10 + i;
                        if (i == 1 || t == 5) sim::sendCommand(s, c);
                    }
                    s.submitLocalInput(t + s.inputDelay(), {});
                }
            }
        }
        TEST_CHECK(next[0] == kTicks && next[1] == kTicks && !host.desynced());
        for (net::LockstepSession* s : sessions) {
            const game::MatchInfo match = game::matchInfo(*s);
            TestCommand a, b;
            TEST_CHECK(game::readLoadout(match, 0, a) && a.value == 11 && game::readLoadout(match, 1, b) && b.value == 22);
            OtherCommand wrong;
            TEST_CHECK(!game::readLoadout(match, 0, wrong)); // not read if the type differs
        }
        { // goes into the input recording header (version 3)
            const std::string path = executableDirectory() + "/test_loadouts.rec";
            {
                game::InputRecordWriter w;
                TEST_CHECK(w.open(path, game::matchInfo(host), 0));
                w.write(host.inputs(0), 0);
            }
            game::InputRecording rec;
            std::string error;
            TestCommand b;
            TEST_CHECK(game::loadInputRecording(path, rec, error) && rec.inputs.size() == 1 && game::readLoadout(rec.match, 1, b) &&
                       b.value == 22);
            removeFile(path);
        }
        TEST_CHECK(logs[0].lines.size() == 3 && logs[0].lines == logs[1].lines);
        client.shutdown();
        host.shutdown();
    }
}

// Screen flow session: lobby names/ready/loadouts, chat relay, match → lobby → second match, LAN room announcements (UDP loopback)
TEST_CASE(net, lobby_chat_rematch) {
    TEST_CHECK(net::clampUtf8("abc", 2) == "ab");
    TEST_CHECK(net::clampUtf8("\xEA\xB0\x80\xEA\xB0\x80", 4) == "\xEA\xB0\x80"); // doesn't cut in the middle of a Korean character (3 bytes)

    constexpr u16 kPort = 27933;
    net::LockstepSession host, client;
    host.setLocalName("Host");
    client.setLocalName("Guest");
    host.setInstallId(11);
    client.setInstallId(22);
    TEST_CHECK(host.host(kPort, 4, 2, true));
    TestCommand pick;
    pick.value = 7;
    TEST_CHECK(game::setLoadout(client, pick));
    net::Address address;
    net::startup();
    TEST_CHECK(net::resolveAddress("127.0.0.1", kPort, address));
    net::cleanup();
    TEST_CHECK(client.join(address));
    net::LockstepSession* sessions[2] = {&host, &client};
    auto pump = [&](auto&& done, f64 seconds) {
        const f64 until = nowSeconds() + seconds;
        while (nowSeconds() < until && !done()) {
            for (net::LockstepSession* s : sessions) s->update(nowSeconds());
            sleepSeconds(0.001);
        }
        return done();
    };
    // Lobby: the client sees its own name/ready/loadout in the host's list
    client.setLocalReady(true);
    TEST_CHECK(pump([&] {
        const auto& m = client.lobbyMembers();
        return m.size() == 2 && m[0].host && m[0].name == "Host" && m[1].name == "Guest" && m[1].ready;
    }, 5.0));
    TestCommand seen;
    TEST_CHECK(game::readLobbyLoadout(client.lobbyMembers()[1], seen) && seen.value == 7);
    // Who they are: the same for everyone, two people differ, and not the install id itself
    for (u32 i = 0; i < 2; ++i) {
        const u64 person = host.lobbyMembers()[i].person;
        TEST_CHECK(person != 0 && person != 11 && person != 22 && person == client.lobbyMembers()[i].person);
    }
    TEST_CHECK(host.lobbyMembers()[0].person != host.lobbyMembers()[1].person);
    // Chat: both receive in the same order (the client's own comes back via the host)
    TEST_CHECK(client.sendChat("hi") && host.sendChat("hello"));
    TEST_CHECK(!host.sendChat("too fast")); // kChatInterval
    TEST_CHECK(pump([&] { return host.chatLog().size() == 2 && client.chatLog().size() == 2; }, 5.0));
    for (net::LockstepSession* s : sessions) {
        TEST_CHECK(s->chatLog()[0].text == host.chatLog()[0].text && s->chatLog()[1].text == host.chatLog()[1].text);
        TEST_CHECK(s->chatLog()[0].text == "hello" || s->chatLog()[1].text == "hello");
    }
    TEST_CHECK(host.chatLog()[0].name == (host.chatLog()[0].text == "hi" ? "Guest" : "Host"));
    for (net::LockstepSession* s : sessions)
        for (const session::ChatMessage& line : s->chatLog()) TEST_CHECK(line.person == host.lobbyMembers()[line.text == "hi" ? 1 : 0].person);
    // Two matches: start → a few ticks → to the lobby (the client returns too and ready is cleared) → start again
    for (u32 match = 1; match <= 2; ++match) {
        host.startMatch(match, 0);
        TEST_CHECK(pump([&] { return client.state() == net::SessionState::Running; }, 5.0));
        TEST_CHECK(host.matchIndex() == match && client.matchIndex() == match);
        u32 next[2] = {0, 0};
        TEST_CHECK(pump([&] {
            for (u32 i = 0; i < 2; ++i)
                while (next[i] < 20 && sessions[i]->canExecute(next[i])) {
                    const u32 t = next[i]++;
                    sessions[i]->tickExecuted(t, t);
                    sessions[i]->submitLocalInput(t + sessions[i]->inputDelay(), {});
                }
            return next[0] == 20 && next[1] == 20;
        }, 5.0));
        TEST_CHECK(!host.desynced());
        host.returnToLobby();
        TEST_CHECK(pump([&] { return client.state() == net::SessionState::Lobby; }, 5.0));
        TEST_CHECK(!client.localReady());
        client.setLocalReady(true);
        TEST_CHECK(pump([&] { return host.lobbyMembers().size() == 2 && host.lobbyMembers()[1].ready; }, 5.0));
    }
    client.reset();
    TEST_CHECK(client.state() == net::SessionState::Idle && client.localName() == "Guest");
    TEST_CHECK(pump([&] { return host.lobbyPlayerCount() == 1; }, 5.0)); // people who left drop out of the lobby
    host.shutdown();

    // LAN room announcements: found even when sent only to 127.0.0.1, other game names are ignored
    net::RoomFinder finder, other;
    TEST_CHECK(finder.open("TestGame") && other.open("OtherGame"));
    net::RoomAnnouncer announcer;
    TEST_CHECK(announcer.open(false));
    net::RoomAnnouncement room;
    room.game = "TestGame";
    room.hostName = "Host";
    room.port = 12345;
    room.players = 1;
    room.maxPlayers = 4;
    room.tag = "versus";
    const f64 until = nowSeconds() + 3.0;
    while (nowSeconds() < until && finder.rooms().empty()) {
        announcer.update(nowSeconds(), room);
        finder.update(nowSeconds());
        other.update(nowSeconds());
        sleepSeconds(0.01);
    }
    TEST_CHECK(finder.rooms().size() == 1 && finder.rooms()[0].hostName == "Host" && finder.rooms()[0].tag == "versus" &&
               finder.rooms()[0].address.port == 12345 && other.rooms().empty());
}

// Room management: moving and removing players, passing the host on, and the order the match starts in (UDP loopback)
TEST_CASE(net, room_management) {
    constexpr u16 kPort = 27937;
    net::LockstepSession a, b, c;
    a.setLocalName("A");
    b.setLocalName("B");
    c.setLocalName("C");
    std::vector<net::LockstepSession*> all = {&a, &b, &c};
    auto pump = [&](auto&& done, f64 seconds = 5.0) {
        const f64 until = nowSeconds() + seconds;
        while (nowSeconds() < until && !done()) {
            for (net::LockstepSession* s : all) s->update(nowSeconds());
            sleepSeconds(0.001);
        }
        return done();
    };
    auto loopback = [](u16 port) {
        net::Address address;
        net::startup();
        TEST_CHECK(net::resolveAddress("127.0.0.1", port, address));
        net::cleanup();
        return address;
    };
    // Everyone in the room, in order: place, name, "*" for the host
    auto places = [](const net::LockstepSession& s) {
        std::string out;
        for (const net::LobbyMember& m : s.lobbyMembers()) out += std::to_string(m.player) + m.name + (m.host ? "*" : "");
        return out;
    };
    auto agree = [&](const std::string& want) {
        return pump([&] { return std::all_of(all.begin(), all.end(), [&](net::LockstepSession* s) { return places(*s) == want; }); });
    };
    TEST_CHECK(a.host(kPort, 4, 2, true) && b.join(loopback(kPort)));
    TEST_CHECK(pump([&] { return a.lobbyPlayerCount() == 2; }));
    TEST_CHECK(c.join(loopback(kPort)));
    TEST_CHECK(agree("0A*1B2C"));

    // Only the host, only players who are there and places the room has
    TEST_CHECK(!b.kickPlayer(2) && !b.passHost(2) && !b.movePlayer(1, 0));
    TEST_CHECK(!a.kickPlayer(0) && !a.kickPlayer(3) && !a.passHost(0) && !a.passHost(3) && !a.movePlayer(3, 0) && !a.movePlayer(1, 4));

    // Swapping with the host, then to an empty place: a place someone left is gone from everyone's list at once
    TEST_CHECK(a.movePlayer(1, 0));
    TEST_CHECK(agree("0B1A*2C"));
    TEST_CHECK(pump([&] { return a.localPlayer() == 1 && b.localPlayer() == 0 && c.localPlayer() == 2; }));
    TEST_CHECK(a.movePlayer(2, 3));
    TEST_CHECK(pump([&] { return places(c).find("3C") != std::string::npos && c.lobbyMembers().size() == 3 && c.localPlayer() == 3; }, 1.0));

    // The host goes to C, who only now learns it moved; A stays in its place as a player and chat goes on
    TEST_CHECK(a.passHost(3) && !a.isHost());
    TEST_CHECK(pump([&] { return c.isHost(); }));
    TEST_CHECK(pump([&] { return c.lobbyMembers().size() == 3 && places(a) == places(c) && places(b) == places(c); }));
    TEST_CHECK(places(c).find("0B1A") != std::string::npos && places(c).find("3C*") != std::string::npos);
    TEST_CHECK(a.state() == net::SessionState::Lobby && b.state() == net::SessionState::Lobby && !a.passHost(0));
    TEST_CHECK(a.sendChat("still here"));
    TEST_CHECK(pump([&] { return !c.chatLog().empty() && !b.chatLog().empty() && b.chatLog().back().text == "still here"; }));

    // The match keeps the order without gaps: B 0, A 1, C (the host) 2, each with its own loadout and input
    TestCommand mine;
    for (u32 i = 0; i < 3; ++i) {
        mine.value = static_cast<i32>(10 + i);
        TEST_CHECK(game::setLoadout(*all[i], mine));
    }
    TEST_CHECK(pump([&] {
        TestCommand seen;
        u32 right = 0;
        for (const net::LobbyMember& m : c.lobbyMembers())
            right += game::readLobbyLoadout(m, seen) && seen.value == (m.name == "A" ? 10 : m.name == "B" ? 11 : 12);
        return right == 3;
    }));
    c.startMatch(5, 0);
    TEST_CHECK(pump([&] { return a.state() == net::SessionState::Running && b.state() == net::SessionState::Running; }));
    TEST_CHECK(b.localPlayer() == 0 && a.localPlayer() == 1 && c.localPlayer() == 2 && c.isHost());
    for (net::LockstepSession* s : all) {
        TEST_CHECK(s->playerCount() == 3);
        TEST_CHECK(places(*s) == places(c));
        for (u32 p = 0; p < 3; ++p) TEST_CHECK(s->loadout(p) == c.loadout(p) && !s->loadout(p).empty());
    }
    u32 next[3] = {};
    u64 sum[3] = {};
    auto play = [&](u32 ticks) {
        return pump([&] {
            bool done = true;
            for (u32 i = 0; i < 3; ++i) {
                while (all.size() > i && next[i] < ticks && all[i]->canExecute(next[i])) {
                    const u32 t = next[i]++;
                    for (u32 p = 0; p < 3; ++p) sum[i] = sum[i] * 31 + all[i]->inputs(t).players[p].bytes[0];
                    all[i]->tickExecuted(t, sum[i]);
                    net::PlayerInput in;
                    in.bytes[0] = static_cast<u8>(100 + all[i]->localPlayer());
                    all[i]->submitLocalInput(t + all[i]->inputDelay(), in);
                }
                done = done && (all.size() <= i || next[i] == ticks);
            }
            return done;
        });
    };
    TEST_CHECK(play(30) && sum[0] == sum[1] && sum[1] == sum[2] && !c.desynced());
    for (u32 p = 0; p < 3; ++p) TEST_CHECK(c.inputs(29).players[p].bytes[0] == 100 + p);

    // Removed mid-match: the reason arrives, the others go on
    TEST_CHECK(c.kickPlayer(0));
    TEST_CHECK(pump([&] { return b.state() == net::SessionState::Ended; }));
    TEST_CHECK(b.rejectInfo().reason == net::RejectReason::Kicked);
    TEST_CHECK(pump([&] {
        for (u32 i : {0u, 2u})
            while (next[i] < 60 && all[i]->canExecute(next[i])) {
                const u32 t = next[i]++;
                all[i]->tickExecuted(t, t);
                all[i]->submitLocalInput(t + all[i]->inputDelay(), {});
            }
        return next[0] == 60 && next[2] == 60;
    }));
    TEST_CHECK(!c.desynced() && !(c.connectedMask() & 1u) && !(a.connectedMask() & 1u));
    c.returnToLobby();
    TEST_CHECK(pump([&] { return a.state() == net::SessionState::Lobby; }));

    // The same game can't come back; a new one can
    b.reset();
    TEST_CHECK(b.join(loopback(c.localPort())));
    TEST_CHECK(pump([&] { return b.state() == net::SessionState::Ended; }));
    TEST_CHECK(b.rejectInfo().reason == net::RejectReason::Kicked && c.lobbyPlayerCount() == 2);
    net::LockstepSession d;
    d.setLocalName("D");
    all = {&a, &c, &d};
    TEST_CHECK(d.join(loopback(c.localPort())));
    TEST_CHECK(pump([&] { return c.lobbyPlayerCount() == 3 && d.state() == net::SessionState::Lobby; }));
    TEST_CHECK(c.kickPlayer(d.localPlayer()));
    TEST_CHECK(pump([&] { return d.state() == net::SessionState::Ended && a.lobbyMembers().size() == 2; }));

    // A game with an install id is known by it after a restart (another session, another port); one with another id isn't
    net::LockstepSession e, again, other;
    e.setInstallId(77), again.setInstallId(77), other.setInstallId(78);
    all = {&a, &c, &e};
    TEST_CHECK(e.join(loopback(c.localPort())));
    TEST_CHECK(pump([&] { return c.lobbyPlayerCount() == 3 && e.state() == net::SessionState::Lobby; }));
    TEST_CHECK(c.kickPlayer(e.localPlayer()));
    TEST_CHECK(pump([&] { return e.state() == net::SessionState::Ended; }));
    again.reset(); // keeps the id
    all = {&a, &c, &again};
    TEST_CHECK(again.join(loopback(c.localPort())));
    TEST_CHECK(pump([&] { return again.state() == net::SessionState::Ended; }));
    TEST_CHECK(again.rejectInfo().reason == net::RejectReason::Kicked && c.lobbyPlayerCount() == 2);
    all = {&a, &c, &other};
    TEST_CHECK(other.join(loopback(c.localPort())));
    TEST_CHECK(pump([&] { return c.lobbyPlayerCount() == 3 && other.state() == net::SessionState::Lobby; }));
}

// The packets that pass the host on get lost: whoever still writes to the former host is told again, and everyone ends up with the same host
TEST_CASE(net, room_pass_host_loss) {
    constexpr u16 kPort = 27939;
    net::NetConditions bad;
    bad.lossPercent = 45.0f;
    for (u32 round = 0; round < 3; ++round) {
        net::LockstepSession a, b, c;
        net::LockstepSession* all[3] = {&a, &b, &c};
        a.setConditions(bad);
        net::Address address;
        net::startup();
        TEST_CHECK(net::resolveAddress("127.0.0.1", kPort, address));
        net::cleanup();
        auto pump = [&](auto&& done) {
            const f64 until = nowSeconds() + 9.0; // under the lobby timeout: not the ordinary migration
            while (nowSeconds() < until && !done()) {
                for (net::LockstepSession* s : all) s->update(nowSeconds());
                sleepSeconds(0.001);
            }
            return done();
        };
        TEST_CHECK(a.host(kPort, 3, 2, true) && b.join(address) && c.join(address));
        TEST_CHECK(pump([&] { return b.lobbyMembers().size() == 3 && c.lobbyMembers().size() == 3; }));
        const u32 to = c.localPlayer();
        TEST_CHECK(a.passHost(to));
        TEST_CHECK(pump([&] { return c.isHost() && c.lobbyPlayerCount() == 3 && b.hostAddress().port == c.localPort() && a.hostAddress().port == c.localPort(); }));
        TEST_CHECK(!a.isHost() && !b.isHost());
    }
}

// Packet encryption (net/Secure.h): the handshake and packets pass with the same room secret; another secret, a plain peer and a tampered or
// forged packet get nothing through; a session with it on and a session with it off don't connect
namespace {
struct SecurePair {
    std::unique_ptr<net::Transport> a, b;
    net::Address toB, toA;
    net::UdpTransport* rawA = nullptr; // not owned: plain access to the sockets under the wrappers
    net::UdpTransport* rawB = nullptr;
};

// Sends from a to b and returns the number of packets b receives within the time (also lets the handshake finish)
u32 pump(net::Transport& from, net::Transport& to, const net::Address& dest, const std::vector<std::vector<u8>>& packets, f64 seconds,
         std::vector<std::vector<u8>>* out = nullptr) {
    for (const std::vector<u8>& p : packets) from.send(dest, p.data(), static_cast<u32>(p.size()));
    u32 got = 0;
    const f64 until = nowSeconds() + seconds;
    u8 buffer[1500];
    net::Address source, back;
    while (nowSeconds() < until) {
        i32 n;
        while ((n = to.receive(source, buffer, sizeof(buffer))) >= 0) {
            ++got;
            if (out) out->emplace_back(buffer, buffer + n);
        }
        from.receive(back, buffer, sizeof(buffer)); // the sender answers the handshake
        sleepSeconds(0.002);
    }
    return got;
}
} // namespace

TEST_CASE(net, net_encryption) {
    net::startup();
    net::Address addrA, addrB;
    auto makePair = [&](const std::string& secretA, const std::string& secretB, bool encryptA, bool encryptB, u16 portA, u16 portB,
                        net::UdpTransport** rawA, net::UdpTransport** rawB, std::unique_ptr<net::Transport>& a,
                        std::unique_ptr<net::Transport>& b) {
        auto ua = std::make_unique<net::UdpTransport>();
        auto ub = std::make_unique<net::UdpTransport>();
        TEST_CHECK(ua->open(portA, true) && ub->open(portB, true));
        *rawA = ua.get();
        *rawB = ub.get();
        a = encryptA ? net::withEncryption(std::move(ua), secretA) : std::unique_ptr<net::Transport>(std::move(ua));
        b = encryptB ? net::withEncryption(std::move(ub), secretB) : std::unique_ptr<net::Transport>(std::move(ub));
    };
    TEST_CHECK(net::resolveAddress("127.0.0.1", 27941, addrA) && net::resolveAddress("127.0.0.1", 27942, addrB));
    std::vector<std::vector<u8>> msgs;
    for (u32 i = 0; i < 20; ++i) msgs.push_back(std::vector<u8>(40 + i, static_cast<u8>(i + 1)));

    { // same secret: everything arrives intact and in order, and only encrypted bytes cross the wire
        net::UdpTransport *ra, *rb;
        std::unique_ptr<net::Transport> a, b;
        makePair("room-7", "room-7", true, true, 27941, 27942, &ra, &rb, a, b);
        std::vector<std::vector<u8>> got;
        TEST_CHECK(pump(*a, *b, addrB, msgs, 1.0, &got) == msgs.size());
        TEST_CHECK(got == msgs);
    }
    { // another secret: nothing gets through, either way
        net::UdpTransport *ra, *rb;
        std::unique_ptr<net::Transport> a, b;
        makePair("room-7", "room-8", true, true, 27941, 27942, &ra, &rb, a, b);
        TEST_CHECK(pump(*a, *b, addrB, msgs, 0.8) == 0);
        TEST_CHECK(pump(*b, *a, addrA, msgs, 0.8) == 0);
    }
    { // one side without encryption: its plain packets are dropped by the other, and the encrypted side's packets are noise to it
        net::UdpTransport *ra, *rb;
        std::unique_ptr<net::Transport> a, b;
        makePair("", "", false, true, 27941, 27942, &ra, &rb, a, b);
        TEST_CHECK(pump(*a, *b, addrB, msgs, 0.5) == 0);
        std::vector<std::vector<u8>> seen;
        pump(*b, *a, addrA, msgs, 0.5, &seen);
        for (const std::vector<u8>& packet : seen) TEST_CHECK(std::find(msgs.begin(), msgs.end(), packet) == msgs.end()); // only handshake bytes, never our payload
    }
    { // a forged data packet (no valid MAC) is rejected, genuine ones keep arriving
        net::UdpTransport *ra, *rb;
        std::unique_ptr<net::Transport> a, b;
        makePair("", "", true, true, 27941, 27942, &ra, &rb, a, b);
        std::vector<std::vector<u8>> first(1, std::vector<u8>(64, 0x5A));
        TEST_CHECK(pump(*a, *b, addrB, first, 0.6) == 1);
        // The same plain bytes sent again are a new packet (new sequence number) and arrive
        TEST_CHECK(pump(*a, *b, addrB, first, 0.3) == 1);
        // Raw bytes written straight to b's socket that look like a data packet but carry no valid MAC are dropped
        std::vector<u8> forged(1 + 4 + 16 + 8, 0x11);
        forged[0] = 0xE3;
        ra->send(addrB, forged.data(), static_cast<u32>(forged.size()));
        u8 buffer[1500];
        net::Address source;
        const f64 until = nowSeconds() + 0.3;
        u32 got = 0;
        while (nowSeconds() < until) {
            while (b->receive(source, buffer, sizeof(buffer)) >= 0) ++got;
            sleepSeconds(0.002);
        }
        TEST_CHECK(got == 0);
    }
    { // Hellos forged from a's address (an open room: anyone can make one) don't replace the connection; a real restart of a does
        net::UdpTransport *ra, *rb;
        std::unique_ptr<net::Transport> a, b;
        makePair("", "", true, true, 27941, 27942, &ra, &rb, a, b);
        const std::vector<std::vector<u8>> one(1, std::vector<u8>(64, 0x5A));
        TEST_CHECK(pump(*a, *b, addrB, one, 0.4) == 1);
        for (u32 i = 0; i < 100; ++i) { // a handshake begun by a throwaway transport, sent on from a's socket
            net::UdpTransport catcher;
            auto uc = std::make_unique<net::UdpTransport>();
            net::Address toCatcher;
            TEST_CHECK(catcher.open(27943, true) && uc->open(0, true) && net::resolveAddress("127.0.0.1", 27943, toCatcher));
            auto forger = net::withEncryption(std::move(uc), "");
            forger->send(toCatcher, one[0].data(), static_cast<u32>(one[0].size()));
            u8 hello[1500];
            net::Address source;
            i32 size = -1;
            for (const f64 until = nowSeconds() + 1.0; size < 0 && nowSeconds() < until;) size = catcher.receive(source, hello, sizeof(hello));
            TEST_CHECK(size > 0 && hello[0] == 0xE1);
            if (size > 0) ra->send(addrB, hello, static_cast<u32>(size));
            b->receive(source, hello, sizeof(hello));
        }
        TEST_CHECK(pump(*b, *a, addrA, one, 0.3) == 1);
        TEST_CHECK(pump(*a, *b, addrB, one, 0.3) == 1);
        a.reset();
        auto again = std::make_unique<net::UdpTransport>();
        TEST_CHECK(again->open(27941, true));
        a = net::withEncryption(std::move(again), "");
        TEST_CHECK(pump(*a, *b, addrB, one, 0.6) == 1);
        TEST_CHECK(pump(*b, *a, addrA, one, 0.3) == 1);
    }
    for (u32 round = 0; round < 20; ++round) { // both begin at once: one connection comes out of it, and nothing that waited is lost
        net::UdpTransport *ra, *rb;
        std::unique_ptr<net::Transport> a, b;
        makePair("", "", true, true, 27941, 27942, &ra, &rb, a, b);
        const std::vector<u8> p(64, 0x5A);
        u32 gotA = 0, gotB = 0;
        a->send(addrB, p.data(), 64);
        b->send(addrA, p.data(), 64);
        u8 buffer[1500];
        net::Address source;
        for (const f64 until = nowSeconds() + 1.0; (gotA < 1 || gotB < 1) && nowSeconds() < until; sleepSeconds(0.001)) {
            while (a->receive(source, buffer, sizeof(buffer)) >= 0) ++gotA;
            while (b->receive(source, buffer, sizeof(buffer)) >= 0) ++gotB;
        }
        TEST_CHECK(gotA == 1 && gotB == 1);
    }
    { // lockstep sessions: both with encryption (same secret) connect and see each other; with different secrets they never do
        net::LockstepSession host, client;
        host.setRoomSecret("abc");
        client.setRoomSecret("abc");
        TEST_CHECK(host.encryption() && host.host(27944, 2, 3, true));
        net::Address address;
        TEST_CHECK(net::resolveAddress("127.0.0.1", 27944, address) && client.join(address));
        const f64 deadline = nowSeconds() + 5.0;
        while (nowSeconds() < deadline && host.lobbyPlayerCount() < 2) {
            host.update(nowSeconds());
            client.update(nowSeconds());
            sleepSeconds(0.001);
        }
        TEST_CHECK(host.lobbyPlayerCount() == 2);
    }
    {
        net::LockstepSession host, client;
        host.setRoomSecret("abc");
        client.setRoomSecret("xyz");
        TEST_CHECK(host.host(27945, 2, 3, true));
        net::Address address;
        TEST_CHECK(net::resolveAddress("127.0.0.1", 27945, address) && client.join(address));
        const f64 until = nowSeconds() + 1.5;
        while (nowSeconds() < until) {
            host.update(nowSeconds());
            client.update(nowSeconds());
            sleepSeconds(0.001);
        }
        TEST_CHECK(host.lobbyPlayerCount() == 1);
    }
    {
        net::LockstepSession host, client;
        client.setEncryption(false);
        TEST_CHECK(host.host(27946, 2, 3, true));
        net::Address address;
        TEST_CHECK(net::resolveAddress("127.0.0.1", 27946, address) && client.join(address));
        const f64 until = nowSeconds() + 1.5;
        while (nowSeconds() < until) {
            host.update(nowSeconds());
            client.update(nowSeconds());
            sleepSeconds(0.001);
        }
        TEST_CHECK(host.lobbyPlayerCount() == 1);
    }
    net::cleanup();
}

// Network condition simulation: even with delay/jitter/loss, lockstep reaches the end with the same inputs (retransmit/redundant send paths)
TEST_CASE(net, net_conditions) {
    constexpr u16 kPort = 27935;
    net::LockstepSession host, client;
    const net::NetConditions bad{60.0f, 30.0f, 15.0f};
    host.setConditions(bad);
    client.setConditions(bad);
    TEST_CHECK(host.host(kPort, 2, 3, true));
    net::Address address;
    net::startup();
    TEST_CHECK(net::resolveAddress("127.0.0.1", kPort, address));
    net::cleanup();
    TEST_CHECK(client.join(address));
    net::LockstepSession* sessions[2] = {&host, &client};
    const f64 deadline = nowSeconds() + 15.0;
    while (nowSeconds() < deadline && host.lobbyPlayerCount() < 2) {
        for (net::LockstepSession* s : sessions) s->update(nowSeconds());
        sleepSeconds(0.001);
    }
    host.startMatch(9, 0);
    constexpr u32 kTicks = 90;
    u32 next[2] = {0, 0};
    u64 sum[2] = {0, 0};
    while (nowSeconds() < deadline && (next[0] < kTicks || next[1] < kTicks)) {
        for (u32 i = 0; i < 2; ++i) {
            net::LockstepSession& s = *sessions[i];
            s.update(nowSeconds());
            while (next[i] < kTicks && s.canExecute(next[i])) {
                const u32 t = next[i]++;
                for (u32 p = 0; p < s.playerCount(); ++p) sum[i] = sum[i] * 31 + s.inputs(t).players[p].bytes[0];
                s.tickExecuted(t, sum[i]);
                net::PlayerInput in;
                in.bytes[0] = static_cast<u8>(t * 7 + i);
                s.submitLocalInput(t + s.inputDelay(), in);
            }
        }
        sleepSeconds(0.001);
    }
    TEST_CHECK(next[0] == kTicks && next[1] == kTicks && sum[0] == sum[1] && !host.desynced());
    TEST_CHECK(host.stats().rttMs == 0.0f && client.stats().rttMs > 40.0f); // the delay shows in the round trip the client measures
    TEST_CHECK(host.pingMs(1) > 40 && host.pingMs(0) == 0); // per-player round-trip time measured by the host
    // When the client stops sending input the match stalls, and both sides report waiting for player 1
    const f64 stallUntil = nowSeconds() + 3.0;
    while (nowSeconds() < stallUntil && !((host.waitingFor() & 2u) && (client.waitingFor() & 2u))) {
        for (net::LockstepSession* s : sessions) s->update(nowSeconds());
        while (host.canExecute(next[0])) {
            host.tickExecuted(next[0], 0);
            host.submitLocalInput(next[0] + host.inputDelay(), {});
            ++next[0];
        }
        sleepSeconds(0.001);
    }
    TEST_CHECK((host.waitingFor() & 2u) && !(host.waitingFor() & 1u) && (client.waitingFor() & 2u));
    client.shutdown();
    host.shutdown();
}

// Replay session: provides only recorded inputs and stops at the end of the recording. My inputs/commands are discarded, and hashes differing from the recording are reported as desyncs
TEST_CASE(net, replay_session) {
    std::vector<net::TickInputs> inputs(4);
    for (u32 t = 0; t < inputs.size(); ++t) inputs[t].players[1].bytes[0] = static_cast<u8>(10 + t);
    net::LockstepSession s;
    TEST_CHECK(s.startReplay(42, 5, {{1, 2}, {3}}, inputs, {100, 101, 102, 103}));
    TEST_CHECK(s.isReplay() && s.state() == net::SessionState::Running && s.replayTicks() == 4);
    TEST_CHECK(s.seed() == 42 && s.matchData() == 5 && s.playerCount() == 2 && s.loadout(1).size() == 1);
    TEST_CHECK(!s.submitCommand("x", 1));
    u32 t = 0;
    while (s.canExecute(t)) {
        TEST_CHECK(s.inputs(t).players[1].bytes[0] == 10 + t);
        s.submitLocalInput(t + s.inputDelay(), {});
        s.tickExecuted(t, t == 2 ? 999 : 100 + t);
        ++t;
    }
    TEST_CHECK(t == 4 && s.desynced() && s.desyncTick() == 2);
    TEST_CHECK(!s.startReplay(1, 0, {{}}, {}, {})); // can't open while Running
}

// Changing input delay: even when increased and decreased mid-match, both peers change from the same tick and reach the end with the same inputs (filling empty ticks, skipping overlapping ticks)
TEST_CASE(net, input_delay_change) {
    net::AutoDelay a;
    a.tickMs = 1000.0f / 30.0f;
    a.minTicks = 2;
    a.maxTicks = 8;
    TEST_CHECK(net::delayForRtt(0.0f, a) == 2 && net::delayForRtt(100.0f, a) == 5 && net::delayForRtt(2000.0f, a) == 8);

    constexpr u16 kPort = 27937;
    net::LockstepSession host, client;
    TEST_CHECK(host.host(kPort, 2, 3, true));
    net::Address address;
    net::startup();
    TEST_CHECK(net::resolveAddress("127.0.0.1", kPort, address));
    net::cleanup();
    TEST_CHECK(client.join(address));
    net::LockstepSession* sessions[2] = {&host, &client};
    const f64 deadline = nowSeconds() + 15.0;
    while (nowSeconds() < deadline && host.lobbyPlayerCount() < 2) {
        for (net::LockstepSession* s : sessions) s->update(nowSeconds());
        sleepSeconds(0.001);
    }
    host.startMatch(3, 0);
    constexpr u32 kTicks = 150;
    u32 next[2] = {0, 0};
    u64 sum[2] = {0, 0};
    u32 delayAt[2][kTicks] = {};
    bool raised = false, lowered = false;
    while (nowSeconds() < deadline && (next[0] < kTicks || next[1] < kTicks)) {
        for (u32 i = 0; i < 2; ++i) {
            net::LockstepSession& s = *sessions[i];
            s.update(nowSeconds());
            while (next[i] < kTicks && s.canExecute(next[i])) {
                const u32 t = next[i]++;
                for (u32 p = 0; p < s.playerCount(); ++p) sum[i] = sum[i] * 31 + s.inputs(t).players[p].bytes[0] + 1;
                s.tickExecuted(t, sum[i]);
                delayAt[i][t] = s.inputDelay();
                net::PlayerInput in;
                in.bytes[0] = static_cast<u8>(t * 3 + i * 101);
                s.submitLocalInput(t + s.inputDelay(), in);
            }
        }
        if (!raised && next[0] >= 30) raised = host.requestInputDelay(7);
        if (!lowered && next[0] >= 80) lowered = host.requestInputDelay(2);
        sleepSeconds(0.001);
    }
    TEST_CHECK(raised && lowered && next[0] == kTicks && next[1] == kTicks && sum[0] == sum[1] && !host.desynced());
    TEST_CHECK(host.inputDelay() == 2 && client.inputDelay() == 2);
    bool sameSwitch = true, sawSeven = false;
    for (u32 t = 0; t < kTicks; ++t) {
        sameSwitch = sameSwitch && delayAt[0][t] == delayAt[1][t];
        sawSeven = sawSeven || delayAt[0][t] == 7;
    }
    TEST_CHECK(sameSwitch && sawSeven); // everyone changed on the same tick
    client.shutdown();
    host.shutdown();
}

// Host migration with peers that joined a running match: once caught up they take over as host; while still catching up they are
// passed over for a peer that can (UDP loopback)
TEST_CASE(net, late_joiner_host_migration) {
    struct Node {
        net::LockstepSession s;
        u32 next = 0;
        u64 sum = 0;          // the "world": what the join snapshot carries
        bool simulate = true; // false: receives the snapshot but never catches up
        void step() {
            s.update(nowSeconds());
            if (s.state() != net::SessionState::Running || !simulate) return;
            std::vector<u8> bytes;
            if (s.takeJoinSnapshot(bytes) && bytes.size() == sizeof(sum)) {
                std::memcpy(&sum, bytes.data(), sizeof(sum));
                next = s.joinTick();
            }
            for (u32 i = 0, n = s.catchingUp() ? 8 : 1; i < n; ++i) {
                if (s.snapshotWanted()) {
                    bytes.resize(sizeof(sum));
                    std::memcpy(bytes.data(), &sum, sizeof(sum));
                    s.provideSnapshot(next, bytes);
                }
                if (!s.canExecute(next)) return;
                const u32 t = next++;
                for (u32 p = 0; p < s.playerCount(); ++p) sum = sum * 31 + s.inputs(t).players[p].bytes[0] + 1;
                s.tickExecuted(t, sum);
                net::PlayerInput in;
                in.bytes[0] = static_cast<u8>(t * 3 + s.localPlayer());
                s.submitLocalInput(t + s.inputDelay(), in);
            }
        }
    };
    auto runUntil = [](std::initializer_list<Node*> nodes, auto done) {
        const f64 deadline = nowSeconds() + 10.0;
        while (nowSeconds() < deadline && !done()) {
            for (Node* n : nodes) n->step();
            sleepSeconds(0.001);
        }
        return done();
    };
    auto runFor = [&](std::initializer_list<Node*> nodes, f64 seconds) {
        const f64 end = nowSeconds() + seconds;
        runUntil(nodes, [&] { return nowSeconds() >= end; });
    };
    auto loopback = [](u16 port) {
        net::Address address;
        net::startup();
        TEST_CHECK(net::resolveAddress("127.0.0.1", port, address));
        net::cleanup();
        return address;
    };
    { // the only other peer joined late: it takes over
        constexpr u16 kPort = 27951;
        Node host, late;
        TEST_CHECK(host.s.host(kPort, 2, 3, true));
        host.s.startMatch(1, 0);
        TEST_CHECK(runUntil({&host}, [&] { return host.next >= 30; }));
        TEST_CHECK(late.s.join(loopback(kPort)));
        TEST_CHECK(runUntil({&host, &late}, [&] { return late.next > 0 && !late.s.catchingUp(); }));
        runFor({&host, &late}, 1.5); // the host hears its inputs and sends the succession list
        host.s.shutdown();
        const u32 from = late.next;
        TEST_CHECK(runUntil({&late}, [&] { return late.s.isHost() && late.next >= from + 30; }));
        TEST_CHECK(late.s.state() == net::SessionState::Running && late.s.hostMigrations() == 1 && !late.s.desynced());
        late.s.shutdown();
    }
    { // a peer still catching up sits before a caught-up one in slot order: the caught-up one takes over
        constexpr u16 kPort = 27953;
        Node host, first, second, joining;
        first.s.setLocalName("first");
        second.s.setLocalName("second");
        joining.s.setLocalName("first"); // the first player coming back: takes slot 1 again
        joining.simulate = false;
        TEST_CHECK(host.s.host(kPort, 3, 3, true) && first.s.join(loopback(kPort)));
        TEST_CHECK(runUntil({&host, &first}, [&] { return host.s.lobbyPlayerCount() == 2; }));
        TEST_CHECK(second.s.join(loopback(kPort)));
        TEST_CHECK(runUntil({&host, &first, &second}, [&] { return host.s.lobbyPlayerCount() == 3; }));
        host.s.startMatch(2, 0);
        TEST_CHECK(runUntil({&host, &first, &second}, [&] { return second.next >= 30 && second.s.localPlayer() == 2; }));
        first.s.shutdown();
        runFor({&host, &second}, 0.5);
        TEST_CHECK(joining.s.join(loopback(kPort)));
        TEST_CHECK(runUntil({&host, &second, &joining}, [&] { return joining.s.catchingUp(); }));
        TEST_CHECK(joining.s.localPlayer() == 1);
        runFor({&host, &second, &joining}, 1.5);
        host.s.shutdown();
        const u32 from = second.next;
        TEST_CHECK(runUntil({&second, &joining}, [&] { return second.s.isHost() && second.next >= from + 30; }));
        TEST_CHECK(second.s.state() == net::SessionState::Running && !second.s.desynced());
        joining.s.shutdown();
        second.s.shutdown();
    }
}

// Several players on one PC (setLocalPlayers): offline on both sessions, and in a network room with places, inputs, commands, loadouts and delay
// changes of their own; leaving, coming back, host migration and removal take the whole PC
TEST_CASE(net, local_players) {
    auto solo = [](auto& s) {
        TEST_CHECK(s.localPlayerCount() == 1 && !s.setLocalPlayers(0) && !s.setLocalPlayers(session::kMaxLocalPlayers + 1));
        s.setLocalName("Mina");
        TEST_CHECK(s.setLocalPlayers(3) && s.openOffline());
        s.setLocalNameAt(2, "Jo");
        const u8 mine[] = {7}, jo[] = {9};
        TEST_CHECK(s.setLocalLoadout(mine, 1) && s.setLocalLoadoutAt(2, jo, 1) && !s.setLocalLoadoutAt(3, jo, 1));
        s.update(1.0);
        TEST_CHECK(s.lobbyMembers().size() == 3 && s.lobbyMembers()[1].name == "Mina (2)" && s.lobbyMembers()[2].name == "Jo");
        TEST_CHECK(!s.lobbyMembers()[0].guest && s.lobbyMembers()[2].guest && s.lobbyMembers()[2].owner == 0);
        s.startMatch(1, 0);
        TEST_CHECK(s.playerCount() == 3 && s.localPlayerMask() == 7u && !s.setLocalPlayers(2));
        TEST_CHECK(s.loadout(0)[0] == 7 && s.loadout(1)[0] == 7 && s.loadout(2)[0] == 9);
        TestCommand c;
        c.value = 5;
        u8 bytes[64];
        const u32 size = 4 + static_cast<u32>(sizeof(c.value)); // any bytes: read back below
        std::memset(bytes, 0xAB, sizeof(bytes));
        TEST_CHECK(s.submitCommandAt(2, bytes, size) && s.submitCommand(bytes, 1) && !s.submitCommandAt(3, bytes, 1));
        s.tickExecuted(0, 0);
        net::PlayerInput in[3];
        for (u8 i = 0; i < 3; ++i) in[i].bytes[0] = static_cast<u8>(20 + i);
        s.submitLocalInputs(1, in, 3);
        TEST_CHECK(s.canExecute(1));
        for (u32 i = 0; i < 3; ++i) TEST_CHECK(s.inputs(1).players[i].bytes[0] == 20 + i);
        std::string senders;
        net::forEachCommand(s.inputs(1), [&](u8 player, const u8*, u32 n) { senders += std::to_string(player) + ":" + std::to_string(n) + " "; });
        TEST_CHECK(senders == "0:1 2:8 ");
        s.submitLocalInput(2, in[0]); // one input: the others stand still
        TEST_CHECK(s.canExecute(2) && s.inputs(2).players[0].bytes[0] == 20 && s.inputs(2).players[1].bytes[0] == 0);
        TEST_CHECK(s.requestInputDelay(4)); // the ticks in between get everyone's last input
        s.submitLocalInputs(3, in, 3);
        s.tickExecuted(3, 0);
        TEST_CHECK(s.inputDelay() == 4 && s.canExecute(6) && s.inputs(6).players[2].bytes[0] == 22);
        s.returnToLobby();
        TEST_CHECK(s.setLocalPlayers(1));
        s.startMatch(2, 0);
        TEST_CHECK(s.playerCount() == 1 && s.localPlayerCount() == 1);
    };
    {
        session::LocalSession local;
        solo(local);
        net::LockstepSession lockstep;
        solo(lockstep);
    }

    // Everyone's input says who and when, the "world" sums what each peer saw
    struct Node {
        net::LockstepSession s;
        u32 next = 0;
        u64 sum = 0;
        u32 wrong = 0;          // inputs of connected players that aren't what they sent
        std::string commands;   // who sent commands, in tick order
        static u8 value(u32 tick, u32 player) { return static_cast<u8>(1 + (tick * 5 + player * 31) % 250); }
        void step() {
            s.update(nowSeconds());
            if (s.state() != net::SessionState::Running) return;
            std::vector<u8> bytes;
            if (s.takeJoinSnapshot(bytes) && bytes.size() == sizeof(sum)) {
                std::memcpy(&sum, bytes.data(), sizeof(sum));
                next = s.joinTick();
            }
            for (u32 i = 0, n = s.catchingUp() ? 8 : 1; i < n; ++i) {
                if (s.snapshotWanted()) {
                    bytes.resize(sizeof(sum));
                    std::memcpy(bytes.data(), &sum, sizeof(sum));
                    s.provideSnapshot(next, bytes);
                }
                if (!s.canExecute(next)) return;
                const u32 t = next++;
                const net::TickInputs& in = s.inputs(t);
                for (u32 p = 0; p < s.playerCount(); ++p) {
                    const u8 b = in.players[p].bytes[0];
                    sum = sum * 31 + b + 1;
                    wrong += t > 160 && b != 0 && b != value(t, p); // earlier: the delay grew, those ticks repeat the last input
                }
                net::forEachCommand(in, [&](u8 player, const u8* data, u32 size) {
                    if (size == 200) commands += std::to_string(player) + "/" + std::to_string(data[0]) + " ";
                });
                s.tickExecuted(t, sum);
                net::PlayerInput mine[session::kMaxLocalPlayers];
                for (u32 k = 0; k < s.localPlayerCount(); ++k) mine[k].bytes[0] = value(t + s.inputDelay(), s.localPlayerAt(k));
                s.submitLocalInputs(t + s.inputDelay(), mine, s.localPlayerCount());
            }
        }
    };
    auto runUntil = [](std::initializer_list<Node*> nodes, auto done) {
        const f64 deadline = nowSeconds() + 10.0;
        while (nowSeconds() < deadline && !done()) {
            for (Node* n : nodes) n->step();
            sleepSeconds(0.001);
        }
        return done();
    };
    auto loopback = [](u16 port) {
        net::Address address;
        net::startup();
        TEST_CHECK(net::resolveAddress("127.0.0.1", port, address));
        net::cleanup();
        return address;
    };
    auto places = [](const net::LockstepSession& s) {
        std::string out;
        for (const net::LobbyMember& m : s.lobbyMembers()) out += std::to_string(m.player) + m.name + (m.guest ? "<" + std::to_string(m.owner) : std::string()) + (m.host ? "* " : " ");
        return out;
    };
    constexpr u16 kPort = 27961;
    Node a, b, c;
    a.s.setLocalName("A"), b.s.setLocalName("B"), c.s.setLocalName("C");
    TEST_CHECK(a.s.setLocalPlayers(2) && b.s.setLocalPlayers(3)); // before the session
    TEST_CHECK(a.s.host(kPort, 7, 3, true) && b.s.join(loopback(kPort)));
    TEST_CHECK(runUntil({&a, &b}, [&] { return places(b.s) == "0A* 1A (2)<0 2B 3B (2)<2 4B (3)<2 "; }));
    TEST_CHECK(a.s.lobbyPlayerCount() == 5 && b.s.localPlayerMask() == 0b11100u && a.s.localPlayerMask() == 3u);
    { // no room for all of them: the whole PC waits outside
        Node full;
        TEST_CHECK(full.s.setLocalPlayers(3) && full.s.join(loopback(kPort)));
        TEST_CHECK(runUntil({&a, &b, &full}, [&] { return full.s.state() == net::SessionState::Ended; }));
        TEST_CHECK(full.s.rejectInfo().reason == net::RejectReason::Full);
    }
    TEST_CHECK(c.s.join(loopback(kPort)));
    TEST_CHECK(runUntil({&a, &b, &c}, [&] { return c.s.lobbyMembers().size() == 6 && b.s.lobbyPlayerCount() == 6; }));
    TEST_CHECK(!b.s.setLocalPlayers(5) && b.s.setLocalPlayers(2)); // one stops playing: the place is free again
    TEST_CHECK(runUntil({&a, &b, &c}, [&] { return a.s.lobbyPlayerCount() == 5 && c.s.lobbyMembers().size() == 5; }));
    TEST_CHECK(c.s.setLocalPlayers(3));
    TEST_CHECK(runUntil({&a, &b, &c}, [&] { return places(b.s) == "0A* 1A (2)<0 2B 3B (2)<2 4C (2)<5 5C 6C (3)<5 "; }));
    TEST_CHECK(!a.s.setLocalPlayers(3)); // the room is full
    const u8 special[] = {42};
    TEST_CHECK(b.s.setLocalLoadoutAt(1, special, 1));
    TEST_CHECK(a.s.movePlayer(3, 0)); // places move one by one, also between PCs
    TEST_CHECK(runUntil({&a, &b, &c}, [&] { return places(c.s) == "0B (2)<2 1A (2)<3 2B 3A* 4C (2)<5 5C 6C (3)<5 " && b.s.localPlayerAt(1) == 0; }));
    TEST_CHECK(runUntil({&a, &b, &c}, [&] { return a.s.lobbyMembers()[0].loadout.size() == 1; }));

    a.s.startMatch(3, 0);
    TEST_CHECK(runUntil({&a, &b, &c}, [&] { return a.next >= 40 && b.next >= 40 && c.next >= 40; }));
    TEST_CHECK(c.s.playerCount() == 7 && c.s.localPlayer() == 5 && c.s.localPlayerAt(1) == 4 && c.s.localPlayerAt(2) == 6);
    TEST_CHECK(c.s.loadout(0).size() == 1 && c.s.loadout(0)[0] == 42 && c.s.loadout(2).empty());
    for (Node* n : {&a, &b, &c}) { // big commands from first players and guests; the delay grows to far more than one packet of inputs
        u8 bytes[200] = {};
        for (u32 k = 0; k < 6; ++k) {
            bytes[0] = static_cast<u8>(k);
            TEST_CHECK(n->s.submitCommandAt(k % n->s.localPlayerCount(), bytes, 200));
        }
    }
    TEST_CHECK(a.s.requestInputDelay(30));
    TEST_CHECK(runUntil({&a, &b, &c}, [&] { return a.next >= 160 && b.next >= 160 && c.next >= 160; }));
    TEST_CHECK(a.commands.size() == 18 * 4 && b.commands == a.commands && c.commands == a.commands);
    TEST_CHECK(a.commands.find("4/1 ") != std::string::npos && a.commands.find("4/4 ") > a.commands.find("4/1 ") && a.commands.find("6/2 ") != std::string::npos);
    TEST_CHECK(a.s.requestInputDelay(3) && !a.s.desynced());

    // One PC disconnects and comes back: all its players leave, and get their places again
    b.s.reset();
    TEST_CHECK(runUntil({&a, &c}, [&] { return c.s.connectedMask() == 0b1111010u; }));
    TEST_CHECK(b.s.localPlayerCount() == 2 && b.s.join(loopback(kPort)));
    TEST_CHECK(runUntil({&a, &b, &c}, [&] { return b.next > 160 && !b.s.catchingUp() && c.s.connectedMask() == 0b1111111u; }));
    TEST_CHECK(b.s.localPlayer() == 2 && b.s.localPlayerAt(1) == 0);
    const u32 back = a.next;
    TEST_CHECK(runUntil({&a, &b, &c}, [&] { return b.next >= back + 60 && c.next >= back + 60; }));
    TEST_CHECK(a.s.inputs(back + 40).players[0].bytes[0] == Node::value(back + 40, 0) && a.s.inputs(back + 40).players[2].bytes[0] != 0);

    // The host leaves: the next PC takes over with its own players, the old host's players are disconnected
    const f64 list = nowSeconds() + 1.3; // the succession list names the players who came back
    runUntil({&a, &b, &c}, [&] { return nowSeconds() >= list; });
    a.s.shutdown();
    TEST_CHECK(runUntil({&b, &c}, [&] { return (b.s.isHost() || c.s.isHost()) && c.s.connectedMask() == 0b1110101u && b.s.connectedMask() == 0b1110101u; }));
    const u32 from = c.next;
    TEST_CHECK(runUntil({&b, &c}, [&] { return b.next >= from + 60 && c.next >= from + 60; }));
    Node& host = b.s.isHost() ? b : c;
    Node& client = b.s.isHost() ? c : b;
    for (u32 p : {0u, 2u, 4u, 5u, 6u}) TEST_CHECK(client.s.inputs(from + 40).players[p].bytes[0] == Node::value(from + 40, p));
    TEST_CHECK(!host.s.desynced() && !client.s.desynced() && a.wrong + b.wrong + c.wrong == 0);
    host.s.returnToLobby();
    TEST_CHECK(runUntil({&b, &c}, [&] { return client.s.state() == net::SessionState::Lobby; }));

    // Passing the room on and removing someone: by any of that PC's players
    TEST_CHECK(host.s.passHost(client.s.localPlayer()));
    TEST_CHECK(runUntil({&b, &c}, [&] { return client.s.isHost() && client.s.lobbyMembers().size() == 5 && host.s.lobbyMembers().size() == 5; }));
    client.next = host.next = 0;
    client.sum = host.sum = 0;
    client.s.startMatch(4, 0);
    TEST_CHECK(runUntil({&b, &c}, [&] { return host.next >= 30 && client.next >= 30; }));
    TEST_CHECK(client.s.playerCount() == 5 && !client.s.desynced() && (client.s.localPlayerMask() ^ host.s.localPlayerMask()) == 0b11111u);
    TEST_CHECK(!client.s.kickPlayer(client.s.localPlayerAt(1)) && client.s.kickPlayer(host.s.localPlayerAt(1)));
    TEST_CHECK(runUntil({&b, &c}, [&] { return host.s.state() == net::SessionState::Ended && client.s.connectedMask() == client.s.localPlayerMask(); }));
    TEST_CHECK(host.s.rejectInfo().reason == net::RejectReason::Kicked);
}

// Connection rejection reasons: version if the simulation version differs (with the host's game version), differing components if game data differs
TEST_CASE(net, join_reject_reasons) {
    constexpr u16 kPort = 27939;
    net::Address address;
    net::startup();
    TEST_CHECK(net::resolveAddress("127.0.0.1", kPort, address));
    net::cleanup();
    auto tryJoin = [&](u64 clientSim, const u64* clientParts, u64 clientContent) {
        net::LockstepSession host, client;
        const u64 hostParts[static_cast<u32>(net::ContentPart::Count)] = {1, 2, 3, 4, 5, 6};
        host.setBuild(0xABCull, "1.3");
        host.setContentParts(hostParts);
        host.setContentHash(100);
        client.setBuild(clientSim, "1.2");
        client.setContentParts(clientParts);
        client.setContentHash(clientContent);
        TEST_CHECK(host.host(kPort, 2, 3, true) && client.join(address));
        const f64 until = nowSeconds() + 5.0;
        while (nowSeconds() < until && client.state() == net::SessionState::Connecting) {
            host.update(nowSeconds());
            client.update(nowSeconds());
            sleepSeconds(0.001);
        }
        net::RejectInfo info = client.rejectInfo();
        client.shutdown();
        host.shutdown();
        return info;
    };
    static_assert(static_cast<u32>(net::ContentPart::Count) == 6);
    const u64 same[6] = {1, 2, 3, 4, 5, 6};
    const u64 otherTuning[6] = {1, 2, 9, 4, 8, 6};
    const u64 otherDialogue[6] = {1, 2, 3, 4, 5, 7};
    net::RejectInfo r = tryJoin(0xDEFull, same, 100);
    TEST_CHECK(r.reason == net::RejectReason::Version && r.hostVersion == "1.3");
    r = tryJoin(0xABCull, otherTuning, 101);
    TEST_CHECK(r.reason == net::RejectReason::Content &&
               r.contentMask == ((1u << static_cast<u32>(net::ContentPart::Tuning)) | (1u << static_cast<u32>(net::ContentPart::Tables))));
    r = tryJoin(0xABCull, otherDialogue, 102);
    TEST_CHECK(r.reason == net::RejectReason::Content && r.contentMask == (1u << static_cast<u32>(net::ContentPart::Dialogue)));
    r = tryJoin(0xABCull, same, 100);
    TEST_CHECK(r.reason == net::RejectReason::None); // joins if identical
}

// A Content rejection carries the host's packs (id, version): the client lists the ones it lacks or has in another version, and its own the host lacks
TEST_CASE(net, join_reject_packs) {
    constexpr u16 kPort = 27961;
    net::Address address;
    net::startup();
    TEST_CHECK(net::resolveAddress("127.0.0.1", kPort, address));
    net::cleanup();
    const u64 parts[static_cast<u32>(net::ContentPart::Count)] = {1, 2, 3, 4, 5, 6};
    const auto tryJoin = [&](const std::vector<net::PackInfo>& hostPacks, const std::vector<net::PackInfo>& clientPacks, u64 clientContent,
                             std::string& text) {
        net::LockstepSession host, client;
        host.setBuild(0xABCull, "1.3");
        host.setContentParts(parts);
        host.setContentHash(100);
        host.setPacks(hostPacks);
        client.setBuild(0xABCull, "1.3");
        client.setContentParts(parts);
        client.setContentHash(clientContent);
        client.setPacks(clientPacks);
        TEST_CHECK(host.host(kPort, 2, 3, true) && client.join(address));
        const f64 until = nowSeconds() + 5.0;
        while (nowSeconds() < until && client.state() == net::SessionState::Connecting) {
            host.update(nowSeconds());
            client.update(nowSeconds());
            sleepSeconds(0.001);
        }
        net::RejectInfo info = client.rejectInfo();
        text = client.endReason() ? client.endReason() : "";
        client.shutdown();
        host.shutdown();
        return info;
    };
    const std::vector<net::PackInfo> base = {{"game", ""}};
    const std::vector<net::PackInfo> withDlc = {{"game", ""}, {"dlc", "1.2"}};
    std::string text;
    net::RejectInfo r = tryJoin(withDlc, base, 101, text); // the client lacks the DLC
    TEST_CHECK(r.reason == net::RejectReason::Content && r.hostPacks.size() == 2 && r.hostPacks[1].id == "dlc" && r.hostPacks[1].version == "1.2");
    TEST_CHECK(text.find("needs pack dlc 1.2") != std::string::npos && text.find("lacks your") == std::string::npos);
    r = tryJoin(base, withDlc, 101, text); // the host lacks the client's pack
    TEST_CHECK(r.reason == net::RejectReason::Content && text.find("host lacks your pack dlc 1.2") != std::string::npos && text.find("needs pack") == std::string::npos);
    r = tryJoin({{"game", ""}, {"dlc", "1.3"}}, withDlc, 101, text); // another version counts as missing, on both sides
    TEST_CHECK(text.find("needs pack dlc 1.3") != std::string::npos && text.find("lacks your pack dlc 1.2") != std::string::npos);
    r = tryJoin(withDlc, withDlc, 100, text);
    TEST_CHECK(r.reason == net::RejectReason::None); // the same packs and data join
}

// Crossplay: input kinds travel in lobby signals, a same-input-only host rejects other kinds, and crossplay off still meets the same OS
TEST_CASE(net, join_input_kind_crossplay) {
    constexpr u16 kPort = 27941;
    net::Address address;
    net::startup();
    TEST_CHECK(net::resolveAddress("127.0.0.1", kPort, address));
    net::cleanup();
    auto run = [&](bool sameInputOnly, net::InputKind clientInput, bool clientCrossplay, net::InputKind& seenByClient,
                   net::InputKind& seenByHost) {
        net::LockstepSession host, client;
        host.setSameInputOnly(sameInputOnly);
        host.setLocalInputKind(net::InputKind::Gamepad);
        client.setLocalInputKind(clientInput);
        client.setCrossplay(clientCrossplay);
        TEST_CHECK(host.host(kPort, 2, 3, true) && client.join(address));
        const f64 until = nowSeconds() + 5.0;
        while (nowSeconds() < until && client.state() != net::SessionState::Ended &&
               !(client.lobbyMembers().size() == 2 && host.lobbyMembers().size() == 2)) {
            host.update(nowSeconds());
            client.update(nowSeconds());
            sleepSeconds(0.001);
        }
        if (client.lobbyMembers().size() == 2) seenByClient = client.lobbyMembers()[0].input;
        if (host.lobbyMembers().size() == 2) seenByHost = host.lobbyMembers()[1].input;
        net::RejectInfo info = client.rejectInfo();
        client.shutdown();
        host.shutdown();
        return info;
    };
    net::InputKind byClient = net::InputKind::KeyboardMouse, byHost = net::InputKind::KeyboardMouse;
    net::RejectInfo r = run(false, net::InputKind::Touch, false, byClient, byHost);
    TEST_CHECK(r.reason == net::RejectReason::None); // crossplay off, same OS: joins
    TEST_CHECK(byClient == net::InputKind::Gamepad && byHost == net::InputKind::Touch);
    r = run(true, net::InputKind::KeyboardMouse, true, byClient, byHost);
    TEST_CHECK(r.reason == net::RejectReason::Input && r.hostInput == net::InputKind::Gamepad);
    r = run(true, net::InputKind::Gamepad, true, byClient, byHost);
    TEST_CHECK(r.reason == net::RejectReason::None);
}

// Dedicated server: the host keeps slot 0 without playing, clients get 1 and 2, nobody takes over when it dies
TEST_CASE(net, dedicated_server) {
    constexpr u16 kPort = 27942;
    net::Address address;
    net::startup();
    TEST_CHECK(net::resolveAddress("127.0.0.1", kPort, address));
    net::cleanup();
    net::LockstepSession server, a, b;
    TEST_CHECK(server.hostDedicated(kPort, 8, 2, true) && server.dedicated());
    TEST_CHECK(server.maxPlayers() == 7); // slot 0 is the server's
    TEST_CHECK(a.join(address) && b.join(address));
    auto pump = [&] {
        server.update(nowSeconds());
        a.update(nowSeconds());
        b.update(nowSeconds());
        sleepSeconds(0.001);
    };
    f64 until = nowSeconds() + 5.0;
    while (nowSeconds() < until && !(a.lobbyPlayerCount() == 2 && b.lobbyPlayerCount() == 2 && server.lobbyPlayerCount() == 2)) pump();
    TEST_CHECK(server.lobbyPlayerCount() == 2 && server.lobbyMembers().size() == 2);
    for (const net::LobbyMember& member : server.lobbyMembers()) TEST_CHECK(!member.host && member.player >= 1);
    server.startMatch(5, 0);
    until = nowSeconds() + 5.0;
    while (nowSeconds() < until && !(a.state() == net::SessionState::Running && b.state() == net::SessionState::Running)) pump();
    TEST_CHECK(a.state() == net::SessionState::Running && b.state() == net::SessionState::Running);
    TEST_CHECK(server.playerCount() == 3 && a.playerCount() == 3);
    TEST_CHECK(a.localPlayer() + b.localPlayer() == 3 && a.localPlayer() >= 1 && b.localPlayer() >= 1);
    // 60 ticks with only the clients (and the server's empty input) playing: the slot-0 disconnect arrives for everyone
    u32 tickA = 0, tickB = 0, tickS = 0;
    until = nowSeconds() + 5.0;
    while (nowSeconds() < until && (tickA < 60 || tickB < 60 || tickS < 60)) {
        pump();
        auto step = [&](net::LockstepSession& s, u32& tick, bool plays) {
            while (s.canExecute(tick) && tick < 60) {
                s.tickExecuted(tick, 1);
                ++tick;
                s.submitLocalInput(tick + s.inputDelay() - 1, net::PlayerInput{});
                (void)plays;
            }
        };
        step(server, tickS, false);
        step(a, tickA, true);
        step(b, tickB, true);
    }
    TEST_CHECK(tickA >= 60 && tickB >= 60 && tickS >= 60);
    TEST_CHECK((a.connectedMask() & 1u) == 0 && (b.connectedMask() & 1u) == 0 && (a.connectedMask() & 6u) == 6u);
    // The server closes: it never sent a succession list, so the clients end instead of migrating
    server.shutdown();
    until = nowSeconds() + 5.0;
    while (nowSeconds() < until && a.state() != net::SessionState::Ended) pump();
    TEST_CHECK(a.state() == net::SessionState::Ended && a.hostMigrations() == 0);
    a.shutdown();
    b.shutdown();
}

} // namespace

namespace {

// Sessions in one process on made-up time, with packets that arrive damaged. Addresses are just numbers (userId).
struct Wire {
    struct Packet {
        net::Address from;
        std::vector<u8> data;
    };
    std::vector<std::vector<Packet>> inbox; // by receiver
    std::vector<Packet> seen;               // for replays
    Pcg32 rng{1};
    u32 damage = 0; // of 1000 packets
    bool noise = false;

    u32 pick(u32 n) { return n ? rng.next() % n : 0; }

    void mangle(std::vector<u8>& d) {
        static const u32 kEdges[] = {0u, 1u, 7u, 8u, 9u, 31u, 64u, 255u, 0x7FFFFFFFu, 0xFFFFFFFEu, 0xFFFFFFFFu};
        const u32 keep = d.size() > 5 ? 5u : 0u; // mostly leave the magic and the type, so the damage gets past them
        for (u32 n = 1 + pick(4); n > 0 && d.size() > keep; --n) {
            const u32 at = keep + pick(static_cast<u32>(d.size()) - keep);
            switch (pick(7)) {
            case 0: d[at] ^= static_cast<u8>(1u << pick(8)); break;
            case 1: d[at] = static_cast<u8>(rng.next()); break;
            case 2: d[at] = static_cast<u8>(kEdges[pick(static_cast<u32>(std::size(kEdges)))]); break;
            case 3: {
                const u32 v = kEdges[pick(static_cast<u32>(std::size(kEdges)))];
                std::memcpy(d.data() + at, &v, std::min<size_t>(4, d.size() - at));
                break;
            }
            case 4: d.resize(at); break;
            case 5:
                for (u32 i = pick(64); i > 0 && d.size() < 1400; --i) d.push_back(static_cast<u8>(rng.next()));
                break;
            default: d[4] = static_cast<u8>(pick(30)); break; // another packet type
            }
        }
    }

    void deliver(u32 from, u32 to, const void* data, u32 size) {
        if (to >= inbox.size()) return;
        Packet p;
        p.from.userId = from + 1;
        p.data.assign(static_cast<const u8*>(data), static_cast<const u8*>(data) + size);
        if (damage && pick(1000) < damage) mangle(p.data);
        if (damage && pick(1000) < damage / 4 && !seen.empty()) inbox[to].push_back(seen[pick(static_cast<u32>(seen.size()))]); // an old one again
        if (seen.size() < 256) seen.push_back(p);
        else seen[pick(256)] = p;
        inbox[to].push_back(std::move(p));
    }
};

class WireTransport final : public net::Transport {
public:
    WireTransport(Wire& wire, u32 self) : m_wire(wire), m_self(self) {}
    bool send(const net::Address& to, const void* data, u32 size) override {
        if (to.userId) m_wire.deliver(m_self, static_cast<u32>(to.userId - 1), data, size);
        return true;
    }
    i32 receive(net::Address& from, void* buffer, u32 capacity) override {
        std::vector<Wire::Packet>& box = m_wire.inbox[m_self];
        while (!box.empty()) {
            const Wire::Packet p = std::move(box.front());
            box.erase(box.begin());
            if (p.data.size() > capacity) continue;
            from = p.from;
            if (!p.data.empty()) std::memcpy(buffer, p.data.data(), p.data.size());
            return static_cast<i32>(p.data.size());
        }
        return -1;
    }

private:
    Wire& m_wire;
    u32 m_self;
};

// Whatever arrived, what a game reads from a session stays in range
bool inRange(const net::LockstepSession& s) {
    bool ok = s.playerCount() <= net::kMaxPlayers && s.maxPlayers() <= net::kMaxPlayers && s.localPlayer() < net::kMaxPlayers &&
              s.inputDelay() <= 30 && s.lobbyPlayerCount() <= net::kMaxPlayers;
    for (const net::LobbyMember& m : s.lobbyMembers()) ok = ok && m.player < net::kMaxPlayers && m.owner < net::kMaxPlayers;
    for (const net::ChatMessage& m : s.chatLog()) ok = ok && m.player < net::kMaxPlayers;
    for (u32 i = 0; i < s.localPlayerCount(); ++i) ok = ok && (s.localPlayerAt(i) < net::kMaxPlayers || s.localPlayerAt(i) == session::kNoPlayer);
    return ok;
}

// One room: two clients (one with a second player on its PC), a match with commands and chat, someone joining late, the host
// leaving, and a second match. False if a session ever showed a value out of range
bool damagedRoom(u64 seed, u32 damage) {
    Wire wire;
    wire.rng = Pcg32(seed);
    wire.inbox.resize(4);
    net::LockstepSession sessions[4];
    u32 next[4] = {};
    bool gone[4] = {};
    bool ok = true;
    f64 now = 100.0;
    for (u32 i = 0; i < 4; ++i) sessions[i].setLocalName("P" + std::to_string(i));
    sessions[2].setLocalPlayers(2);
    ok = sessions[0].hostWith(std::make_unique<WireTransport>(wire, 0), 8, 2);
    net::Address host;
    host.userId = 1;
    for (u32 i = 1; i < 3; ++i) ok = sessions[i].joinWith(std::make_unique<WireTransport>(wire, i), host) && ok;
    wire.damage = damage;
    for (u32 step = 0; step < 900 && ok; ++step) {
        now += 1.0 / 30.0;
        if (step == 90) sessions[0].startMatch(step, 3);
        if (step == 700)
            for (u32 i = 1; i < 4; ++i)
                if (sessions[i].isHost()) sessions[i].startMatch(step, 3);
        if (step == 250) sessions[3].joinWith(std::make_unique<WireTransport>(wire, 3), host);
        if (step == 450) {
            sessions[0].shutdown();
            gone[0] = true;
        }
        if (step == 600) // whoever is the host now takes the room back to the lobby
            for (u32 i = 1; i < 4; ++i)
                if (sessions[i].isHost()) sessions[i].returnToLobby();
        for (u32 i = 0; i < 4; ++i) {
            if (gone[i]) {
                wire.inbox[i].clear();
                continue;
            }
            net::LockstepSession& s = sessions[i];
            s.update(now);
            if (s.snapshotWanted()) s.provideSnapshot(next[i], std::vector<u8>(5000, static_cast<u8>(i)));
            std::vector<u8> snapshot;
            if (s.takeJoinSnapshot(snapshot)) next[i] = s.joinTick();
            if (s.state() != net::SessionState::Running) next[i] = 0;
            for (u32 n = 0; n < 4 && s.canExecute(next[i]); ++n) {
                const u32 t = next[i]++;
                net::forEachCommand(s.inputs(t), [&](u8 player, const u8*, u32 size) { ok = ok && player < net::kMaxPlayers && size <= net::kMaxCommandBytes; });
                s.tickExecuted(t, t);
                if (t % 20 == 7) s.submitCommand("command", 7);
                s.submitLocalInput(t + s.inputDelay(), {});
            }
            if (step % 40 == i) s.sendChat("hello");
            ok = ok && inRange(s);
        }
        if (damage && wire.pick(1000) < damage) { // something made up from nothing
            u8 packet[200];
            const u32 size = 5 + wire.pick(195);
            for (u32 i = 0; i < size; ++i) packet[i] = static_cast<u8>(wire.rng.next());
            const u32 magic = 0x52545341u;
            std::memcpy(packet, &magic, 4);
            packet[4] = static_cast<u8>(1 + wire.pick(27));
            const u32 to = wire.pick(4);
            wire.deliver(wire.pick(4), to, packet, size);
        }
    }
    return ok;
}

} // namespace

// Damaged, repeated, cut and made-up packets: nothing may crash, hang or hand the game a value out of range.
// MEALKIT_NET_FUZZ=<rooms> runs more of them (with the Sanitize build for a long run)
TEST_CASE(net, damaged_packets) {
    TEST_CHECK(damagedRoom(1, 0));
    const std::string more = environmentVariable("MEALKIT_NET_FUZZ");
    const u32 rooms = more.empty() ? 12u : static_cast<u32>(std::strtoul(more.c_str(), nullptr, 10));
    for (u32 i = 0; i < rooms; ++i) TEST_CHECK(damagedRoom(1000 + i, i % 5 == 0 ? 2 : 10 + (i % 4) * 60));
}

// The engine's own commands come from the host alone: a client that sends one changes nothing
TEST_CASE(net, client_engine_commands) {
    Wire wire;
    wire.inbox.resize(2);
    net::LockstepSession sessions[2];
    TEST_CHECK(sessions[0].hostWith(std::make_unique<WireTransport>(wire, 0), 2, 2));
    net::Address host;
    host.userId = 1;
    TEST_CHECK(sessions[1].joinWith(std::make_unique<WireTransport>(wire, 1), host));
    u32 next[2] = {};
    f64 now = 100.0;
    for (u32 step = 0; step < 200; ++step) {
        now += 1.0 / 30.0;
        if (step == 30) sessions[0].startMatch(1, 0);
        for (u32 i = 0; i < 2; ++i) {
            net::LockstepSession& s = sessions[i];
            s.update(now);
            while (s.canExecute(next[i])) {
                const u32 t = next[i]++;
                s.tickExecuted(t, 0);
                if (i == 1 && t == 10) {
                    const u32 type = static_cast<u32>(fnv1a("mealkit.net.InputDelay"));
                    u8 command[5] = {0, 0, 0, 0, 25};
                    std::memcpy(command, &type, 4);
                    TEST_CHECK(s.submitCommand(command, sizeof(command)));
                }
                s.submitLocalInput(t + s.inputDelay(), {});
            }
        }
    }
    TEST_CHECK(next[0] > 100 && next[1] > 100 && sessions[0].inputDelay() == 2 && sessions[1].inputDelay() == 2);
}

// A place kept for someone who left goes to the same install, not to whoever uses the name; a flood of chat is cut on the host
TEST_CASE(net, seat_by_install) {
    Wire wire;
    wire.inbox.resize(4);
    net::LockstepSession sessions[4]; // host, player, someone else with the player's name, the player again after a restart
    u32 next[4] = {};
    const u64 installs[4] = {10, 11, 12, 11};
    for (u32 i = 0; i < 4; ++i) {
        sessions[i].setInstallId(installs[i]);
        sessions[i].setLocalName(i == 0 ? "Host" : "Same");
    }
    TEST_CHECK(sessions[0].hostWith(std::make_unique<WireTransport>(wire, 0), 4, 2));
    net::Address host;
    host.userId = 1;
    f64 now = 100.0;
    for (u32 step = 0; step < 500; ++step) {
        now += 1.0 / 30.0;
        if (step == 0) TEST_CHECK(sessions[1].joinWith(std::make_unique<WireTransport>(wire, 1), host));
        if (step == 40) sessions[0].startMatch(1, 0);
        if (step == 100) sessions[1].shutdown();
        if (step == 150) TEST_CHECK(sessions[2].joinWith(std::make_unique<WireTransport>(wire, 2), host));
        if (step == 300) TEST_CHECK(sessions[3].joinWith(std::make_unique<WireTransport>(wire, 3), host));
        for (u32 i = 0; i < 4; ++i) {
            net::LockstepSession& s = sessions[i];
            s.update(now);
            if (s.snapshotWanted()) s.provideSnapshot(next[i], std::vector<u8>(100, 1));
            std::vector<u8> snapshot;
            if (s.takeJoinSnapshot(snapshot)) next[i] = s.joinTick();
            for (u32 n = 0; n < 8 && s.canExecute(next[i]); ++n) {
                const u32 t = next[i]++;
                s.tickExecuted(t, 0);
                s.submitLocalInput(t + s.inputDelay(), {});
            }
        }
    }
    TEST_CHECK(sessions[2].state() == net::SessionState::Running && sessions[2].localPlayer() == 2);
    TEST_CHECK(sessions[3].state() == net::SessionState::Running && sessions[3].localPlayer() == 1);

    // 200 lines at once in packets a real client never sends: no more than it could have had waiting get through
    const size_t before = sessions[0].chatLog().size();
    std::vector<u8> packet = {0x41, 0x53, 0x54, 0x52, 9, 0, 0, 0, 0, 0, 0, 0, 0, 200};
    const u32 magic = 0x52545341u;
    std::memcpy(packet.data(), &magic, 4);
    packet[4] = 9; // Packet::Chat
    for (u32 i = 0; i < 200; ++i) packet.push_back(1), packet.push_back('x');
    wire.deliver(3, 0, packet.data(), static_cast<u32>(packet.size()));
    sessions[0].update(now);
    TEST_CHECK(sessions[0].chatLog().size() == before + 16);
}

// A phone app in the background: the match waits for a moment (setAwayPause), goes on without that player or with another host, and whoever
// comes back is in the same match again, in their own place
TEST_CASE(net, away_and_back) {
    struct Room {
        Wire wire;
        f64 now = 1.0;
        u32 count;
        bool stopped[4] = {};
        u32 next[4] = {};
        u64 sum[4] = {};
        std::vector<u64> log[4]; // the world after each tick, to compare
        net::LockstepSession s[4];

        explicit Room(u32 players, f64 pause) : count(players) {
            wire.inbox.resize(8);
            for (u32 i = 0; i < count; ++i) {
                s[i].setAwayPause(pause);
                s[i].setLocalName("p" + std::to_string(i));
            }
            TEST_CHECK(s[0].hostWith(std::make_unique<WireTransport>(wire, 0), count, 3));
            for (u32 i = 1; i < count; ++i) {
                net::Address host;
                host.userId = 1;
                TEST_CHECK(s[i].joinWith(std::make_unique<WireTransport>(wire, i), host));
                run(0.6);
            }
            TEST_CHECK(s[0].lobbyPlayerCount() == count);
            start(0);
        }
        void start(u32 host) {
            s[host].startMatch(5, 0);
            run(2.5); // the succession list goes round every second
            for (u32 i = 0; i < count; ++i) TEST_CHECK(s[i].state() == net::SessionState::Running && next[i] > 50);
        }
        void step(u32 i) {
            s[i].update(now);
            if (s[i].state() != net::SessionState::Running) {
                next[i] = 0;
                sum[i] = 0;
                log[i].clear();
                return;
            }
            std::vector<u8> bytes;
            if (s[i].takeJoinSnapshot(bytes) && bytes.size() == sizeof(u64)) {
                std::memcpy(&sum[i], bytes.data(), sizeof(u64));
                next[i] = s[i].joinTick();
                log[i].assign(next[i], 0);
            }
            for (u32 n = 0; n < (s[i].catchingUp() ? 200u : 1u); ++n) {
                if (s[i].snapshotWanted()) {
                    bytes.resize(sizeof(u64));
                    std::memcpy(bytes.data(), &sum[i], sizeof(u64));
                    s[i].provideSnapshot(next[i], bytes);
                }
                if (!s[i].canExecute(next[i])) break;
                const u32 t = next[i]++;
                for (u32 p = 0; p < s[i].playerCount(); ++p) sum[i] = sum[i] * 31 + s[i].inputs(t).players[p].bytes[0] + 1;
                s[i].tickExecuted(t, sum[i]);
                log[i].push_back(sum[i]);
                net::PlayerInput in;
                in.bytes[0] = static_cast<u8>(t * 3 + s[i].localPlayer());
                s[i].submitLocalInput(t + s[i].inputDelay(), in);
            }
        }
        void run(f64 seconds) {
            for (const f64 end = now + seconds; now < end; now += 1.0 / 30.0)
                for (u32 i = 0; i < count; ++i)
                    if (!stopped[i]) step(i);
        }
        void leave(u32 i, bool notice = true) {
            if (notice) s[i].setAway(true);
            stopped[i] = true;
        }
        void back(u32 i, bool notice = true) {
            stopped[i] = false;
            if (notice) s[i].setAway(false);
        }
        // Everyone plays one and the same match, each in the place they had, with one host
        void together(u32 host, bool sameMatch = true) {
            const u32 before = next[host];
            run(1.0);
            TEST_CHECK(next[host] >= before + 20);
            for (u32 i = 0; i < count; ++i) {
                TEST_CHECK(s[i].state() == net::SessionState::Running && s[i].isHost() == (i == host));
                TEST_CHECK(s[i].localPlayer() == i && !s[i].desynced() && s[i].connectedMask() == (1u << count) - 1u);
                const u32 both = std::min(next[i], next[host]);
                TEST_CHECK(both + 10 > next[host] && both > 0 && log[i][both - 1] == log[host][both - 1]);
                TEST_CHECK(!sameMatch || !s[i].catchingUp());
            }
        }
    };
    { // a glance at a message: the match waits, and goes on where it was
        Room r(3, 5.0);
        r.leave(1);
        r.run(0.5);
        const u32 at = r.next[2];
        r.run(2.5);
        TEST_CHECK(r.next[2] == at && (r.s[2].waitingFor() & 2u) && (r.s[0].waitingFor() & 2u));
        r.back(1);
        r.run(0.3);
        TEST_CHECK(r.next[2] > at && r.s[1].joinTick() == 0);
        r.together(0);
    }
    for (const f64 away : {7.0, 30.0, 200.0}) { // longer: the others go on after the pause, and the player comes in again
        Room r(3, 5.0);
        r.leave(1);
        r.run(4.5);
        const u32 at = r.next[2];
        r.run(1.0);
        TEST_CHECK(r.next[2] > at && r.s[0].connectedMask() == 5u);
        r.run(away - 5.5);
        r.back(1);
        r.run(1.0);
        TEST_CHECK(r.s[1].joinTick() > at);
        r.together(0);
        r.leave(1); // and once more
        r.run(away);
        r.back(1);
        r.run(1.0);
        r.together(0);
    }
    { // the host, for a moment: nobody takes over
        Room r(3, 5.0);
        r.leave(0);
        r.run(4.0);
        TEST_CHECK(r.s[1].waitingFor() & 1u);
        r.back(0);
        r.run(0.3);
        r.together(0);
        TEST_CHECK(r.s[1].hostMigrations() == 0);
    }
    for (const f64 away : {5.5, 30.0, 200.0}) { // the host, for longer: the next one takes over, and the old host comes back as a player
        for (const f64 pause : {5.0, 0.0}) {
            Room r(3, pause);
            const u32 at = r.next[1];
            r.leave(0);
            r.run(away);
            TEST_CHECK(pause > 0.0 ? r.next[1] >= at : r.next[1] > at + 100);
            r.back(0);
            r.run(3.0);
            r.together(1);
            TEST_CHECK(r.s[1].hostMigrations() == 1 && r.s[2].hostMigrations() == 1);
        }
    }
    { // two players: the one who stays plays on alone, and the host comes back to them
        Room r(2, 5.0);
        r.leave(0);
        r.run(20.0);
        TEST_CHECK(r.s[1].isHost());
        r.back(0);
        r.run(3.0);
        r.together(1);
    }
    { // no pause at all
        Room r(2, 0.0);
        r.leave(1);
        r.run(0.5);
        const u32 at = r.next[0];
        r.run(1.0);
        TEST_CHECK(r.next[0] > at + 20);
        r.back(1);
        r.run(1.0);
        r.together(0);
    }
    for (const u32 who : {0u, 1u}) { // nobody said anything (a hidden browser tab, a program that hung)
        Room r(3, 5.0);
        r.leave(who, false);
        r.run(20.0);
        r.back(who, false);
        r.run(3.0);
        r.together(who == 0 ? 1 : 0);
    }
    { // the host leaves while another player is away: that player finds the new host, and doesn't play on alone
        Room r(4, 5.0);
        r.leave(1);
        r.run(8.0);
        r.leave(0);
        r.run(12.0);
        TEST_CHECK(r.s[2].isHost() && r.s[3].state() == net::SessionState::Running);
        r.back(1);
        r.run(8.0);
        TEST_CHECK(r.s[1].state() == net::SessionState::Running && !r.s[1].isHost());
        r.back(0);
        r.run(4.0);
        r.together(2);
    }
    { // the match ends and the next one starts meanwhile
        Room r(3, 5.0);
        r.leave(1);
        r.run(8.0);
        r.s[0].returnToLobby();
        r.run(1.0);
        TEST_CHECK(r.s[0].lobbyPlayerCount() == 2);
        r.back(1);
        r.run(2.0);
        TEST_CHECK(r.s[1].state() == net::SessionState::Lobby && r.s[0].lobbyPlayerCount() == 3);
        r.start(0);
        r.together(0);
        // away in the lobby: in again although the match has started
        r.s[0].returnToLobby();
        r.run(1.0);
        r.leave(2);
        r.run(15.0);
        TEST_CHECK(r.s[0].lobbyPlayerCount() == 2);
        r.s[0].startMatch(6, 0);
        r.run(3.0);
        r.back(2);
        r.run(2.0);
        r.together(0);
    }
    { // a relay connection that is gone: in again under another address
        Room r(3, 5.0);
        r.leave(1);
        r.run(8.0);
        r.back(1);
        TEST_CHECK(r.s[1].connectionLost() && r.s[1].state() == net::SessionState::Connecting);
        r.run(2.0);
        net::Address old; // the relay still names an owner nobody is behind
        old.userId = 7;
        r.s[1].rejoinWith(std::make_unique<WireTransport>(r.wire, 5), old);
        r.run(3.0);
        r.together(0);
    }
    { // nobody is left: it ends, and says so
        Room r(2, 5.0);
        r.leave(1);
        r.run(8.0);
        r.leave(0);
        r.back(1);
        TEST_CHECK(r.s[1].connectionLost());
        r.run(16.0);
        TEST_CHECK(r.s[1].state() == net::SessionState::Ended && std::string(r.s[1].endReason()) == "Connection to the host was lost");
    }
}
