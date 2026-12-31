#pragma once

#include <trantor/net/IoDiagnostics.h>
#ifdef BH_TRANTOR_IO_DIAGNOSTICS
#include <algorithm>
#include <bit>
#include <cerrno>
#include <cstddef>
#ifdef _WIN32
#include <winsock2.h>
#endif

namespace trantor::io_diagnostics
{
extern thread_local Counters local;

inline bool wouldBlock(int error) noexcept
{
#ifdef _WIN32
    return error == WSAEWOULDBLOCK || error == EAGAIN;
#else
    return error == EAGAIN || error == EWOULDBLOCK;
#endif
}

inline void recordRead(std::ptrdiff_t n, std::size_t offered, int error) noexcept
{
    ++local.reads;
    if (n > 0)
    {
        local.readBytes += n;
        if (static_cast<std::size_t>(n) == offered) ++local.readFull;
        else ++local.readShort;
    }
    else if (n == 0) ++local.readEof;
    else if (wouldBlock(error)) ++local.readAgain;
    else ++local.readErrors;
}

inline void recordWrite(std::ptrdiff_t n, std::size_t offered, int error) noexcept
{
    ++local.writes;
    if (n > 0) local.writeBytes += n;
    if (n >= 0 && static_cast<std::size_t>(n) < offered) ++local.writePartial;
    else if (n < 0 && wouldBlock(error)) ++local.writeAgain;
    else if (n < 0) ++local.writeErrors;
}
}  // namespace trantor::io_diagnostics

#define TRANTOR_IO_READ(n, offered, error) ::trantor::io_diagnostics::recordRead((n), (offered), (error))
#define TRANTOR_IO_WRITE(n, offered, error) ::trantor::io_diagnostics::recordWrite((n), (offered), (error))
#define TRANTOR_IO_ADD(field, amount) (::trantor::io_diagnostics::local.field += (amount))
#define TRANTOR_IO_MAX(field, amount) (::trantor::io_diagnostics::local.field = std::max<std::uint64_t>(::trantor::io_diagnostics::local.field, (amount)))
#define TRANTOR_IO_CAPACITY(bytes) do { const auto ioCapacity = static_cast<std::uint64_t>(bytes); if (ioCapacity) ++::trantor::io_diagnostics::local.capacities[std::min<unsigned>(31, std::bit_width(ioCapacity) - 1)]; } while (false)
#else
#define TRANTOR_IO_READ(n, offered, error) ((void)0)
#define TRANTOR_IO_WRITE(n, offered, error) ((void)0)
#define TRANTOR_IO_ADD(field, amount) ((void)0)
#define TRANTOR_IO_MAX(field, amount) ((void)0)
#define TRANTOR_IO_CAPACITY(bytes) ((void)0)
#endif
