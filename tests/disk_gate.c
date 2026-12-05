#define _POSIX_C_SOURCE 200809L
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <stdlib.h>
#include <stdio.h>
#include <unistd.h>
#include <time.h>

int fdatasync(int fd)
{
    typedef int (*sync_fn)(int);
    sync_fn real_sync = (sync_fn)dlsym(RTLD_NEXT, "fdatasync");
    if (!real_sync)
        return -1;
    const char *fail = getenv("MQ_TEST_FAIL_SYNC_ONCE");
    if (fail && unlink(fail) == 0)
    {
        errno = EIO;
        return -1;
    }
    const char *gate = getenv("MQ_TEST_DISK_GATE");
    if (gate && access(gate, F_OK) == 0)
    {
        char entered[4096];
        const int size = snprintf(entered, sizeof(entered), "%s.entered", gate);
        if (size > 0 && (size_t)size < sizeof(entered))
        {
            const int marker = open(entered, O_WRONLY | O_CREAT | O_CLOEXEC, 0600);
            if (marker >= 0)
                close(marker);
        }
        const struct timespec delay = {0, 10000000};
        for (int i = 0; i < 500 && access(gate, F_OK) == 0; ++i)
            nanosleep(&delay, NULL);
    }
    return real_sync(fd);
}
