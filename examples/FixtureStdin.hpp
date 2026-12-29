#pragma once

#include <cerrno>
#include <cstddef>
#include <poll.h>
#include <unistd.h>
#include <bbt/coroutine/coroutine.hpp>

namespace framework_example {

/**
 * 驱动器持有写端，仅单一协程读 stdin，避免阻塞调度 worker。
 */
bbt_co_async inline ssize_t CoReadFixtureStdin(char* buffer, std::size_t size) {
    pollfd input{STDIN_FILENO, POLLIN, 0};
    for (;;) {
        const auto ready = ::poll(&input, 1, 0);
        if (ready > 0) {
            const auto count = ::read(input.fd, buffer, size);
            if (count >= 0 || errno != EINTR)
                return count;
        } else if (ready < 0 && errno != EINTR) {
            return -1;
        }
        bbt_co_await bbtco_sleep(10);
    }
}

bbt_co_async inline bool CoWaitForFixtureEof() {
    char buffer[64];
    ssize_t count;
    do {
        count = bbt_co_await CoReadFixtureStdin(buffer, sizeof(buffer));
    } while (count > 0);
    return count == 0;
}

}
