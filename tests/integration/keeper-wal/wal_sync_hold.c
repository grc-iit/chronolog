/* Test preload that holds a process inside the sync of a log.
 *
 * keeper_wal_shutdown_test.sh: while CHRONOLOG_TEST_HOLD_WAL_SYNC names a file
 * that exists, fdatasync on a WAL segment waits until that file is removed. The
 * first such wait creates CHRONOLOG_TEST_WAL_SYNC_HELD, so the script can see
 * that a durable group is inside its sync. Other files, including the exit
 * summary, are not held.
 *
 * task_claim_test.sh: CHRONOLOG_TEST_CATALOG_WAL names the WAL file of the
 * visor's SQLite catalog. While CHRONOLOG_TEST_HOLD_CATALOG_SYNC names a file
 * that exists, a sync of that WAL is done first and then does not return until
 * the file is removed. By then CHRONOLOG_TEST_CATALOG_SYNC_HELD holds one line,
 * "<pid> <call> <bytes of the WAL>", so the script can kill a visor whose
 * commit is on disk and has not been answered. A sync that failed is not held.
 * SQLite uses fsync or fdatasync, depending on how it was built.
 */

#define _GNU_SOURCE

#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

typedef int (*sync_call)(int);

static sync_call real_fdatasync = NULL;
static sync_call real_fsync = NULL;

static int call_real(sync_call* real, char const* name, int fd)
{
    if(*real == NULL)
    {
        *real = (sync_call)dlsym(RTLD_NEXT, name);
        if(*real == NULL)
        {
            errno = ENOSYS;
            return -1;
        }
    }
    return (*real)(fd);
}

/* The file a setting names exists. */
static int is_set(char const* hold) { return hold != NULL && hold[0] != '\0' && access(hold, F_OK) == 0; }

/* A segment is "<20 digits>.wal". Copies and partials are not. */
static int is_wal_segment(int fd)
{
    char proc_path[64];
    char file_path[4096];
    ssize_t length;
    char const* slash;

    snprintf(proc_path, sizeof(proc_path), "/proc/self/fd/%d", fd);
    length = readlink(proc_path, file_path, sizeof(file_path) - 1);
    if(length < 0)
    {
        return 0;
    }
    file_path[length] = '\0';
    slash = strrchr(file_path, '/');
    slash = (slash == NULL) ? file_path : slash + 1;
    if(strlen(slash) != 24 || strcmp(slash + 20, ".wal") != 0)
    {
        return 0;
    }
    for(int i = 0; i < 20; ++i)
    {
        if(slash[i] < '0' || slash[i] > '9')
        {
            return 0;
        }
    }
    return 1;
}

/* By inode, so that a link in the path makes no difference. */
static int is_catalog_wal(int fd, struct stat* file)
{
    char const* path = getenv("CHRONOLOG_TEST_CATALOG_WAL");
    struct stat named;
    return path != NULL && path[0] != '\0' && fstat(fd, file) == 0 && stat(path, &named) == 0 &&
           file->st_dev == named.st_dev && file->st_ino == named.st_ino;
}

/* Renamed into place, so that a script that sees the marker sees all of it. */
static int write_catalog_marker(char const* call, struct stat const* file)
{
    char const* marker = getenv("CHRONOLOG_TEST_CATALOG_SYNC_HELD");
    char partial[4096];
    FILE* out;
    int written;

    if(marker == NULL || marker[0] == '\0' ||
       snprintf(partial, sizeof(partial), "%s.partial", marker) >= (int)sizeof(partial))
    {
        return 0;
    }
    out = fopen(partial, "w");
    if(out == NULL)
    {
        return 0;
    }
    written = fprintf(out, "%ld %s %lld\n", (long)getpid(), call, (long long)file->st_size) > 0;
    written = fclose(out) == 0 && written;
    return written && rename(partial, marker) == 0;
}

/* Called after the real sync succeeded. Without a marker the script could not
 * tell where the visor is, so there is no hold either. */
static void hold_after_catalog_sync(char const* call, int fd)
{
    char const* hold = getenv("CHRONOLOG_TEST_HOLD_CATALOG_SYNC");
    int const saved_errno = errno;
    struct stat file;

    if(is_set(hold) && is_catalog_wal(fd, &file) && write_catalog_marker(call, &file))
    {
        while(is_set(hold)) { usleep(5000); }
    }
    errno = saved_errno;
}

int fsync(int fd)
{
    int const result = call_real(&real_fsync, "fsync", fd);
    if(result == 0)
    {
        hold_after_catalog_sync("fsync", fd);
    }
    return result;
}

int fdatasync(int fd)
{
    char const* hold = getenv("CHRONOLOG_TEST_HOLD_WAL_SYNC");
    int result;
    if(is_set(hold) && is_wal_segment(fd))
    {
        char const* flag = getenv("CHRONOLOG_TEST_WAL_SYNC_HELD");
        if(flag != NULL && flag[0] != '\0')
        {
            int flag_fd = open(flag, O_CREAT | O_WRONLY, 0644);
            if(flag_fd >= 0)
            {
                close(flag_fd);
            }
        }
        while(is_set(hold)) { usleep(20000); }
    }
    result = call_real(&real_fdatasync, "fdatasync", fd);
    if(result == 0)
    {
        hold_after_catalog_sync("fdatasync", fd);
    }
    return result;
}
