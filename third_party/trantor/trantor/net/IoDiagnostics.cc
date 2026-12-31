#include <trantor/net/IoDiagnostics.h>

namespace trantor::io_diagnostics
{
#ifdef BH_TRANTOR_IO_DIAGNOSTICS
thread_local Counters local;
bool enabled() noexcept { return true; }
Counters snapshot() noexcept { return local; }
void reset() noexcept { local = {}; }
#else
bool enabled() noexcept { return false; }
Counters snapshot() noexcept { return {}; }
void reset() noexcept {}
#endif
}  // namespace trantor::io_diagnostics
