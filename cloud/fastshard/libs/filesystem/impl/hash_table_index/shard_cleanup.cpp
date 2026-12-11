#include "shard_impl.h"

#include <cloud/fastshard/libs/fiber/event.h>

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr TDuration CleanupRetryPeriod = TDuration::Seconds(1);

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void THashTableIndexShardImpl::RunCleanup()
{
    CleanupStarted = true;

    for (;;) {
        //
        // The event is reset before the checks: whatever is set after that
        // interrupts the wait below.
        //

        CleanupWakeup.reset();

        if (CleanupStopRequested) {
            CleanupExited.set();
            return;
        }

        bool idle = false;
        auto error = CleanupStep(&idle);
        if (HasError(error)) {
            WaitFor(CleanupWakeup, CleanupRetryPeriod);
        } else if (idle) {
            CleanupWakeup.wait();
        }
    }
}

void THashTableIndexShardImpl::StopCleanup()
{
    CleanupStopRequested = true;
    CleanupWakeup.set();
}

NProto::TError THashTableIndexShardImpl::CleanupStep(bool* idle)
{
    if (HasError(CheckReady())) {
        // Init and Format wake the cleanup up.
        *idle = true;
        return {};
    }

    // TODO: implement
    return MakeError(E_NOT_IMPLEMENTED, "CleanupStep not implemented");
}

}   // namespace NCloud::NFastShard
