#pragma once

#include "mealkit/platform/Socket.h"

#include <memory>

namespace mealkit::net {

// Packet transport layer. The lockstep session uses only this interface.
//   UdpTransport   : IP/port directly (LAN, development, same-PC tests)
//   platform relay : online::Service::createTransport() (Steam ID + Steam relay etc., mealkit/online/Online.h)
class Transport {
public:
    virtual ~Transport() = default;
    virtual bool send(const Address& to, const void* data, u32 size) = 0;
    virtual i32 receive(Address& from, void* buffer, u32 capacity) = 0; // -1 if there's nothing to receive
    // The program was stopped for a while (a phone app in the background) and goes on: what the system or the other side may have given up is made anew
    virtual void resumed() {}
};

class UdpTransport final : public Transport {
public:
    bool open(u16 port, bool loopbackOnly) {
        m_loopbackOnly = loopbackOnly;
        return m_socket.open(port, loopbackOnly);
    }
    u16 localPort() const { return m_socket.localPort(); }
    bool send(const Address& to, const void* data, u32 size) override { return m_socket.sendTo(to, data, size); }
    i32 receive(Address& from, void* buffer, u32 capacity) override {
        return m_socket.receiveFrom(from, buffer, capacity);
    }

    void resumed() override { // iOS may take a stopped app's sockets away. The same port if it is still free
        const u16 port = m_socket.localPort();
        if (!m_socket.open(port, m_loopbackOnly)) m_socket.open(0, m_loopbackOnly);
    }

private:
    bool m_loopbackOnly = false;
    UdpSocket m_socket;
};

} // namespace mealkit::net
