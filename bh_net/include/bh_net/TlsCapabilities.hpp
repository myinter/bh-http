#pragma once
#include <string>
#include <string_view>

namespace bh_net {
enum class TlsBackend { Auto, OpenSSL, PicoTLS };

struct TlsDeviceCapabilities {
    std::string interfaceName;
    bool known = false;
    bool txSupported = false, rxSupported = false;
    bool txEnabled = false, rxEnabled = false;
    bool hardwareEnabled() const noexcept {
        return known && ((txSupported && txEnabled) || (rxSupported && rxEnabled));
    }
    // OpenSSL requests both directions with a single option.
    bool eligibleForKtls() const noexcept {
        return known && txSupported && txEnabled && rxSupported && rxEnabled;
    }
};

struct TlsCapabilities {
    static TlsDeviceCapabilities detectInterface(std::string_view name);
    // Accepted TCP socket, including both addresses and ports for policy routing.
    static TlsDeviceCapabilities detectSocket(int fd);
    // Listener policy only. May briefly cache a negative device decision.
    static bool shouldRequestKtls(int fd);
};
}
