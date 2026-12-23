// tests/test_sbpipe.c
#define _GNU_SOURCE

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>
#include <pthread.h>
#include <poll.h>
#include <signal.h>
#include <time.h>
#include <stdint.h>
#include <stdatomic.h>
#include <sched.h>
#include <sys/types.h>

#define DEV0 "/dev/sbpipe0"
#define DEV1 "/dev/sbpipe1"

#define PKT_SIZE       64
#define NUM_WRITERS    4
#define NUM_READERS    4
#define STRESS_SECONDS 60
#define TEST_TIMEOUT  5

static void fail(const char *msg)
{
    fprintf(stderr, "[FAIL] %s (errno=%d: %s)\n",
            msg, errno, strerror(errno));
    exit(EXIT_FAILURE);
}

static void pass(const char *msg)
{
    printf("[PASS] %s\n", msg);
    fflush(stdout);
}

static void join_with_timeout(pthread_t tid, const char *what)
{
    struct timespec deadline;

    if (clock_gettime(CLOCK_REALTIME, &deadline) != 0)
        fail("clock_gettime");

    deadline.tv_sec += TEST_TIMEOUT;

    int rc = pthread_timedjoin_np(tid, NULL, &deadline);
    if (rc == ETIMEDOUT) {
        fprintf(stderr, "[FAIL] Timeout waiting for %s\n", what);
        exit(EXIT_FAILURE);
    }
    if (rc != 0) {
        errno = rc;
        fail("pthread_timedjoin_np");
    }
}

/* Fill a nonblocking device until it reports EAGAIN.
 * Returns the number of bytes successfully written. */
static size_t fill_until_full(int fd, unsigned char value)
{
    unsigned char block[256];
    size_t total = 0;

    memset(block, value, sizeof(block));

    for (;;) {
        ssize_t n = write(fd, block, sizeof(block));

        if (n > 0) {
            total += (size_t)n;
            if (total > 1024 * 1024)
                fail("buffer did not become full");
            continue;
        }

        if (n < 0 && errno == EINTR)
            continue;

        if (n < 0 && errno == EAGAIN)
            break;

        fail("fill_until_full write");
    }

    return total;
}

/* Read exactly len bytes unless EOF/error occurs. */
static int read_exact(int fd, void *buffer, size_t len)
{
    size_t done = 0;
    unsigned char *p = buffer;

    while (done < len) {
        ssize_t n = read(fd, p + done, len - done);

        if (n > 0) {
            done += (size_t)n;
            continue;
        }

        if (n < 0 && errno == EINTR)
            continue;

        if (n == 0)
            return 0;

        return -1;
    }

    return 1;
}

/* TC01: FIFO basic I/O and independence of the two devices. */
static void test_basic_and_isolation(void)
{
    int fd0 = open(DEV0, O_RDWR);
    int fd1 = open(DEV1, O_RDWR);

    if (fd0 < 0 || fd1 < 0)
        fail("TC01 open devices");

    const char msg[] = "hello_sbpipe";
    char buf[sizeof(msg)] = {0};

    if (write(fd0, msg, sizeof(msg)) != (ssize_t)sizeof(msg))
        fail("TC01 write DEV0");

    /* DEV1 is O_RDWR so an empty read must be EAGAIN, not EOF. */
    int fd1_nb = open(DEV1, O_RDWR | O_NONBLOCK);
    if (fd1_nb < 0)
        fail("TC01 open DEV1 nonblock");

    char tmp;
    errno = 0;
    if (read(fd1_nb, &tmp, 1) != -1 || errno != EAGAIN)
        fail("TC01 DEV1 is not independent from DEV0");

    if (read(fd0, buf, sizeof(msg)) != (ssize_t)sizeof(msg))
        fail("TC01 read DEV0");

    if (memcmp(buf, msg, sizeof(msg)) != 0)
        fail("TC01 FIFO data mismatch");

    close(fd1_nb);
    close(fd0);
    close(fd1);

    pass("TC01: FIFO read/write and DEV0/DEV1 isolation");
}

/* TC02: stream device must reject seeking with ESPIPE. */
static void test_lseek(void)
{
    int fd = open(DEV0, O_RDONLY);
    if (fd < 0)
        fail("TC02 open");

    errno = 0;
    if (lseek(fd, 0, SEEK_SET) != -1 || errno != ESPIPE)
        fail("TC02 lseek did not return ESPIPE");

    close(fd);
    pass("TC02: lseek() returns ESPIPE");
}

/* TC03: empty buffer and no writers must produce EOF. */
static void test_eof(void)
{
    int fd = open(DEV0, O_RDONLY);
    if (fd < 0)
        fail("TC03 open");

    char c;
    ssize_t n = read(fd, &c, 1);

    if (n != 0)
        fail("TC03 read did not return EOF");

    close(fd);
    pass("TC03: read() returns 0 when empty and no writer remains");
}

/* TC04: O_NONBLOCK read and write must return EAGAIN when they would sleep. */
static void test_nonblock(void)
{
    int fd = open(DEV0, O_RDWR | O_NONBLOCK);
    if (fd < 0)
        fail("TC04 open");

    char c;
    errno = 0;
    if (read(fd, &c, 1) != -1 || errno != EAGAIN)
        fail("TC04 empty nonblocking read did not return EAGAIN");

    size_t filled = fill_until_full(fd, 'N');
    if (filled == 0)
        fail("TC04 could not fill buffer");

    errno = 0;
    if (write(fd, "X", 1) != -1 || errno != EAGAIN)
        fail("TC04 full nonblocking write did not return EAGAIN");

    /* Drain all data to restore an empty device. */
    unsigned char buf[256];
    for (;;) {
        ssize_t n = read(fd, buf, sizeof(buf));

        if (n > 0)
            continue;
        if (n < 0 && errno == EINTR)
            continue;
        if (n < 0 && errno == EAGAIN)
            break;
        if (n == 0)
            break;
        fail("TC04 drain");
    }

    close(fd);
    pass("TC04: O_NONBLOCK read/write return EAGAIN");
}

/* TC05: invalid user pointers must return EFAULT without consuming data. */
static void test_efault(void)
{
    int fd = open(DEV0, O_RDWR | O_NONBLOCK);
    if (fd < 0)
        fail("TC05 open");

    volatile uintptr_t bad_addr = 0x1;
    void *bad = (void *)bad_addr;

    errno = 0;
    if (write(fd, bad, 10) != -1 || errno != EFAULT)
        fail("TC05 invalid write pointer did not return EFAULT");

    const char expected[] = "0123456789";
    if (write(fd, expected, sizeof(expected) - 1) !=
        (ssize_t)(sizeof(expected) - 1))
        fail("TC05 setup write");

    errno = 0;
    if (read(fd, bad, sizeof(expected) - 1) != -1 || errno != EFAULT)
        fail("TC05 invalid read pointer did not return EFAULT");

    char check[sizeof(expected)] = {0};
    if (read(fd, check, sizeof(expected) - 1) !=
        (ssize_t)(sizeof(expected) - 1))
        fail("TC05 data was lost after EFAULT");

    if (memcmp(check, expected, sizeof(expected) - 1) != 0)
        fail("TC05 buffer changed after EFAULT");

    close(fd);
    pass("TC05: invalid user pointers return EFAULT and preserve buffer");
}

/* TC06: poll must report writable when there is space and readable with data. */
static void test_poll(void)
{
    int fd = open(DEV0, O_RDWR | O_NONBLOCK);
    if (fd < 0)
        fail("TC06 open");

    struct pollfd pfd = {
        .fd = fd,
        .events = POLLIN | POLLOUT,
        .revents = 0
    };

    int rc = poll(&pfd, 1, 500);
    if (rc <= 0 || !(pfd.revents & POLLOUT) || (pfd.revents & POLLIN))
        fail("TC06 empty-buffer poll flags incorrect");

    if (write(fd, "A", 1) != 1)
        fail("TC06 setup write");

    pfd.revents = 0;
    rc = poll(&pfd, 1, 500);
    if (rc <= 0 || !(pfd.revents & POLLIN))
        fail("TC06 data-ready poll did not report POLLIN");

    char c = 0;
    if (read(fd, &c, 1) != 1 || c != 'A')
        fail("TC06 read after poll");

    close(fd);
    pass("TC06: poll reports POLLIN/POLLOUT correctly");
}

/* TC07: 4 writers + 4 readers for at least 60 seconds.
 * Every write is one 64-byte record. Sequence and payload are verified. */
struct packet {
    uint32_t writer_id;
    uint32_t seq;
    uint8_t payload[PKT_SIZE - 8];
};

_Static_assert(sizeof(struct packet) == PKT_SIZE,
               "packet must be exactly 64 bytes");

static atomic_int stop_writers;
static atomic_uint_fast64_t total_written;
static atomic_uint_fast64_t total_read;
static atomic_uint_fast64_t writer_written[NUM_WRITERS];

static uint64_t expected_seq[NUM_WRITERS];
static pthread_mutex_t reader_mutex = PTHREAD_MUTEX_INITIALIZER;
static int stress_wfd = -1;
static int stress_rfd = -1;

static void *stress_writer(void *arg)
{
    uint32_t id = (uint32_t)(uintptr_t)arg;
    uint32_t seq = 0;

    struct packet p;
    p.writer_id = id;
    memset(p.payload, (int)(0xA0 + id), sizeof(p.payload));

    while (!atomic_load(&stop_writers)) {
        p.seq = seq;

        ssize_t n = write(stress_wfd, &p, sizeof(p));

        if (n == (ssize_t)sizeof(p)) {
            seq++;
            atomic_fetch_add(&total_written, 1);
            atomic_fetch_add(&writer_written[id], 1);
            continue;
        }

        if (n < 0 && errno == EINTR)
            continue;

        fprintf(stderr,
                "[FAIL] TC07 writer %u write returned %zd\n", id, n);
        exit(EXIT_FAILURE);
    }

    return NULL;
}

static void *stress_reader(void *arg)
{
    (void)arg;
    struct packet p;

    for (;;) {
        pthread_mutex_lock(&reader_mutex);

        int rc = read_exact(stress_rfd, &p, sizeof(p));

        if (rc == 0) {
            pthread_mutex_unlock(&reader_mutex);
            break;
        }

        if (rc < 0) {
            pthread_mutex_unlock(&reader_mutex);
            fail("TC07 read packet");
        }

        if (p.writer_id >= NUM_WRITERS) {
            pthread_mutex_unlock(&reader_mutex);
            fail("TC07 invalid writer_id");
        }

        if (p.seq != expected_seq[p.writer_id]) {
            fprintf(stderr,
                    "[FAIL] TC07 writer %u: expected seq=%lu, got=%u\n",
                    p.writer_id,
                    (unsigned long)expected_seq[p.writer_id],
                    p.seq);
            pthread_mutex_unlock(&reader_mutex);
            exit(EXIT_FAILURE);
        }

        uint8_t expected_payload = (uint8_t)(0xA0 + p.writer_id);
        for (size_t i = 0; i < sizeof(p.payload); i++) {
            if (p.payload[i] != expected_payload) {
                pthread_mutex_unlock(&reader_mutex);
                fail("TC07 mixed/corrupted packet payload");
            }
        }

        expected_seq[p.writer_id]++;
        atomic_fetch_add(&total_read, 1);

        pthread_mutex_unlock(&reader_mutex);
    }

    return NULL;
}

static void test_stress(int seconds)
{
    if (seconds < STRESS_SECONDS) {
        fprintf(stderr, "[FAIL] TC07 requires at least %d seconds\n",
                STRESS_SECONDS);
        exit(EXIT_FAILURE);
    }

    printf("[INFO] TC07 stress: %d writers, %d readers, %d seconds\n",
           NUM_WRITERS, NUM_READERS, seconds);
    fflush(stdout);

    atomic_store(&stop_writers, 0);
    atomic_store(&total_written, 0);
    atomic_store(&total_read, 0);

    for (int i = 0; i < NUM_WRITERS; i++) {
        atomic_store(&writer_written[i], 0);
        expected_seq[i] = 0;
    }

    stress_rfd = open(DEV0, O_RDONLY);
    if (stress_rfd < 0)
        fail("TC07 open reader");

    stress_wfd = open(DEV0, O_WRONLY);
    if (stress_wfd < 0)
        fail("TC07 open writer");

    pthread_t writers[NUM_WRITERS];
    pthread_t readers[NUM_READERS];

    for (int i = 0; i < NUM_READERS; i++) {
        int rc = pthread_create(&readers[i], NULL, stress_reader, NULL);
        if (rc != 0) {
            errno = rc;
            fail("TC07 create reader");
        }
    }

    for (int i = 0; i < NUM_WRITERS; i++) {
        int rc = pthread_create(&writers[i], NULL, stress_writer,
                                (void *)(uintptr_t)i);
        if (rc != 0) {
            errno = rc;
            fail("TC07 create writer");
        }
    }

    sleep((unsigned int)seconds);
    atomic_store(&stop_writers, 1);

    for (int i = 0; i < NUM_WRITERS; i++)
        join_with_timeout(writers[i], "TC07 writer");

    /* Closing the final writer allows readers to drain and receive EOF. */
    close(stress_wfd);
    stress_wfd = -1;

    for (int i = 0; i < NUM_READERS; i++)
        join_with_timeout(readers[i], "TC07 reader");

    close(stress_rfd);
    stress_rfd = -1;

    uint64_t written = atomic_load(&total_written);
    uint64_t received = atomic_load(&total_read);

    printf("[INFO] TC07 written=%llu, read=%llu packets\n",
           (unsigned long long)written,
           (unsigned long long)received);

    for (int i = 0; i < NUM_WRITERS; i++) {
        uint64_t w = atomic_load(&writer_written[i]);
        uint64_t r = expected_seq[i];

        printf("[INFO] TC07 writer %d: written=%llu, read=%llu\n",
               i, (unsigned long long)w, (unsigned long long)r);

        if (w != r)
            fail("TC07 per-writer packet count mismatch");
    }

    if (written == 0 || written != received)
        fail("TC07 total packet count mismatch");

    pass("TC07: 4W/4R stress, 64-byte atomic records, no loss/duplication/mixing");
}

/* TC08: blocking read sleeps while empty and wakes when a writer writes. */
struct blocking_read_ctx {
    int fd;
    atomic_int started;
    atomic_int done;
    ssize_t result;
    char data;
    int saved_errno;
};

static void *blocking_reader(void *arg)
{
    struct blocking_read_ctx *ctx = arg;
    ctx->result = read(ctx->fd, &ctx->data, 1);
    ctx->saved_errno = errno;
    atomic_store(&ctx->done, 1);
    return NULL;
}

static void test_blocking_read(void)
{
    int wfd = open(DEV0, O_WRONLY);
    if (wfd < 0)
        fail("TC08 open writer");

    int rfd = open(DEV0, O_RDONLY);
    if (rfd < 0)
        fail("TC08 open reader");

    struct blocking_read_ctx ctx = {
        .fd = rfd,
        .started = ATOMIC_VAR_INIT(0),
        .done = ATOMIC_VAR_INIT(0),
        .result = -1,
        .data = 0,
        .saved_errno = 0
    };

    pthread_t tid;
    int rc = pthread_create(&tid, NULL, blocking_reader, &ctx);
    if (rc != 0) {
        errno = rc;
        fail("TC08 pthread_create");
    }

    /* The delay gives the reader time to enter the driver's wait path. */
    usleep(200000);

    if (atomic_load(&ctx.done))
        fail("TC08 read returned before data was written");

    char expected = 'B';
    if (write(wfd, &expected, 1) != 1)
        fail("TC08 wake reader write");

    join_with_timeout(tid, "TC08 blocking reader");

    if (ctx.result != 1 || ctx.data != expected)
        fail("TC08 blocking read returned incorrect data");

    close(rfd);
    close(wfd);
    pass("TC08: blocking read wakes when data arrives");
}

/* TC09: blocking write sleeps while full and wakes after a reader frees space. */
struct blocking_write_ctx {
    int fd;
    atomic_int done;
    ssize_t result;
    char data;
    int saved_errno;
};

static void *blocking_writer(void *arg)
{
    struct blocking_write_ctx *ctx = arg;
    ctx->result = write(ctx->fd, &ctx->data, 1);
    ctx->saved_errno = errno;
    atomic_store(&ctx->done, 1);
    return NULL;
}


static void test_blocking_write(void)
{
    int rfd = open(DEV0, O_RDONLY);
    if (rfd < 0)
        fail("TC09 open reader");

    int fillfd = open(DEV0, O_WRONLY | O_NONBLOCK);
    if (fillfd < 0)
        fail("TC09 open nonblocking filler");

    size_t filled = fill_until_full(fillfd, 'F');
    if (filled == 0)
        fail("TC09 failed to fill buffer");

    int wfd = open(DEV0, O_WRONLY);
    if (wfd < 0)
        fail("TC09 open blocking writer");

    struct blocking_write_ctx ctx = {
        .fd = wfd,
        .done = ATOMIC_VAR_INIT(0),
        .result = -1,
        .data = 'W',
        .saved_errno = 0
    };

    pthread_t tid;
    int rc = pthread_create(&tid, NULL, blocking_writer, &ctx);
    if (rc != 0) {
        errno = rc;
        fail("TC09 pthread_create");
    }

    usleep(200000);

    if (atomic_load(&ctx.done))
        fail("TC09 write did not block while buffer was full");

    /* Free one byte to wake the blocked writer. */
    char first;
    if (read(rfd, &first, 1) != 1)
        fail("TC09 reader could not free one byte");

    if (first != 'F')
        fail("TC09 FIFO first byte incorrect");

    join_with_timeout(tid, "TC09 blocking writer");

    if (ctx.result != 1)
        fail("TC09 writer did not write after space became available");

    close(wfd);
    close(fillfd);

    /*
     * After reading one byte and writing one byte,
     * the buffer must contain exactly 'filled' bytes.
     * The final byte must be 'W'.
     * Do not perform an extra read waiting for EOF.
     */

    
    size_t remaining = filled;
    size_t consumed = 0;
    char buf[256];

    while (consumed < remaining) {
        size_t want = remaining - consumed;

        if (want > sizeof(buf))
            want = sizeof(buf);

        ssize_t n = read(rfd, buf, want);

        if (n < 0 && errno == EINTR)
            continue;

        if (n <= 0)
            fail("TC09 failed to read remaining FIFO data");

        for (ssize_t i = 0; i < n; i++) {
            size_t position = consumed + (size_t)i;

            if (position < filled - 1) {
                if (buf[i] != 'F')
                    fail("TC09 old FIFO data corrupted");
            } else {
                if (buf[i] != 'W')
                    fail("TC09 new byte is not at FIFO tail");
            }
        }

        consumed += (size_t)n;
    }

    close(rfd);

    pass("TC09: blocking write wakes when reader frees space");
}

/* TC10: signal interruption of blocking read and blocking write. */
static volatile sig_atomic_t signal_seen;

static void test_signal_handler(int signo)
{
    (void)signo;
    signal_seen = 1;
}

struct signal_io_ctx {
    int fd;
    atomic_int done;
    ssize_t result;
    int saved_errno;
};

static void *signal_read_thread(void *arg)
{
    struct signal_io_ctx *ctx = arg;
    char c;
    ctx->result = read(ctx->fd, &c, 1);
    ctx->saved_errno = errno;
    atomic_store(&ctx->done, 1);
    return NULL;
}

static void *signal_write_thread(void *arg)
{
    struct signal_io_ctx *ctx = arg;
    char c = 'S';
    ctx->result = write(ctx->fd, &c, 1);
    ctx->saved_errno = errno;
    atomic_store(&ctx->done, 1);
    return NULL;
}

static void test_signal_read(void)
{
    int wfd = open(DEV0, O_WRONLY);
    if (wfd < 0)
        fail("TC10a open writer");

    int rfd = open(DEV0, O_RDONLY);
    if (rfd < 0)
        fail("TC10a open reader");

    signal_seen = 0;

    struct signal_io_ctx ctx = {
        .fd = rfd,
        .done = ATOMIC_VAR_INIT(0),
        .result = 0,
        .saved_errno = 0
    };

    pthread_t tid;
    int rc = pthread_create(&tid, NULL, signal_read_thread, &ctx);
    if (rc != 0) {
        errno = rc;
        fail("TC10a pthread_create");
    }

    usleep(200000);
    if (atomic_load(&ctx.done))
        fail("TC10a read did not block");

    rc = pthread_kill(tid, SIGUSR1);
    if (rc != 0) {
        errno = rc;
        fail("TC10a pthread_kill");
    }

    join_with_timeout(tid, "TC10a signal-interrupted read");

    if (!signal_seen || ctx.result != -1 || ctx.saved_errno != EINTR)
        fail("TC10a blocking read did not return EINTR");

    close(rfd);
    close(wfd);
    pass("TC10a: signal interrupts blocking read");
}

static void test_signal_write(void)
{
    int rfd = open(DEV0, O_RDONLY);
    if (rfd < 0)
        fail("TC10b open reader");

    int fillfd = open(DEV0, O_WRONLY | O_NONBLOCK);
    if (fillfd < 0)
        fail("TC10b open filler");

    size_t filled = fill_until_full(fillfd, 'F');
    if (filled == 0)
        fail("TC10b failed to fill buffer");

    int wfd = open(DEV0, O_WRONLY);
    if (wfd < 0)
        fail("TC10b open blocking writer");

    signal_seen = 0;

    struct signal_io_ctx ctx = {
        .fd = wfd,
        .done = ATOMIC_VAR_INIT(0),
        .result = 0,
        .saved_errno = 0
    };

    pthread_t tid;
    int rc = pthread_create(&tid, NULL, signal_write_thread, &ctx);
    if (rc != 0) {
        errno = rc;
        fail("TC10b pthread_create");
    }

    usleep(200000);
    if (atomic_load(&ctx.done))
        fail("TC10b write did not block on full buffer");

    rc = pthread_kill(tid, SIGUSR1);
    if (rc != 0) {
        errno = rc;
        fail("TC10b pthread_kill");
    }

    join_with_timeout(tid, "TC10b signal-interrupted write");

    if (!signal_seen || ctx.result != -1 || ctx.saved_errno != EINTR)
        fail("TC10b blocking write did not return EINTR");

    close(wfd);
    close(fillfd);

    /* Drain after the writers are closed so read reaches EOF. */
    char buf[256];
    for (;;) {
        ssize_t n = read(rfd, buf, sizeof(buf));

        if (n > 0)
            continue;
        if (n < 0 && errno == EINTR)
            continue;
        if (n == 0)
            break;

        fail("TC10b drain");
    }

    close(rfd);
    pass("TC10b: signal interrupts blocking write");
}

static void test_signal_interruption(void)
{
    struct sigaction sa;
    struct sigaction old_sa;

    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = test_signal_handler;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;

    if (sigaction(SIGUSR1, &sa, &old_sa) < 0)
        fail("TC10 sigaction");

    test_signal_read();
    test_signal_write();

    if (sigaction(SIGUSR1, &old_sa, NULL) < 0)
        fail("TC10 restore signal handler");

    pass("TC10: signal interruption verified for read and write");
}

/* TC11: when only 10 bytes are free, a 128-byte write stores 10 bytes. */
static void test_partial_write(void)
{
    int fd = open(DEV0, O_RDWR | O_NONBLOCK);
    if (fd < 0)
        fail("TC11 open");

    size_t filled = fill_until_full(fd, 'F');
    if (filled <= 10)
        fail("TC11 buffer capacity too small for test");

    char old_data[10];
    if (read(fd, old_data, sizeof(old_data)) != (ssize_t)sizeof(old_data))
        fail("TC11 free exactly 10 bytes");

    char new_data[128];
    memset(new_data, 'P', sizeof(new_data));

    ssize_t n = write(fd, new_data, sizeof(new_data));
    if (n != 10)
        fail("TC11 partial write did not return exactly 10");

    /* The old bytes must remain first in FIFO order. */
    size_t old_remaining = filled - 10;
    char buf[256];

    while (old_remaining > 0) {
        size_t want = old_remaining < sizeof(buf)
                      ? old_remaining : sizeof(buf);

        ssize_t got = read(fd, buf, want);
        if (got <= 0)
            fail("TC11 reading old bytes");

        for (ssize_t i = 0; i < got; i++) {
            if (buf[i] != 'F')
                fail("TC11 old FIFO data corrupted");
        }

        old_remaining -= (size_t)got;
    }

    char verify[10];
    if (read(fd, verify, sizeof(verify)) != (ssize_t)sizeof(verify))
        fail("TC11 reading newly written bytes");

    for (size_t i = 0; i < sizeof(verify); i++) {
        if (verify[i] != 'P')
            fail("TC11 new partial-write payload corrupted");
    }

    close(fd);
    pass("TC11: partial write stores exactly the available 10 bytes");
}

int main(int argc, char **argv)
{
    int stress_seconds = STRESS_SECONDS;

    if (argc > 2) {
        fprintf(stderr, "Usage: %s [stress_seconds]\n", argv[0]);
        return EXIT_FAILURE;
    }

    if (argc == 2) {
        char *end = NULL;
        long value = strtol(argv[1], &end, 10);

        if (!end || *end != '\0' || value < STRESS_SECONDS ||
            value > 3600) {
            fprintf(stderr, "Stress duration must be 60..3600 seconds\n");
            return EXIT_FAILURE;
        }
        stress_seconds = (int)value;
    }

    setvbuf(stdout, NULL, _IOLBF, 0);

    printf("========================================\n");
    printf("        SBPIPE AUTOMATED TEST\n");
    printf("========================================\n");

    test_basic_and_isolation();  /* TC01 */
    test_lseek();                /* TC02 */
    test_eof();                  /* TC03 */
    test_nonblock();             /* TC04 */
    test_efault();               /* TC05 */
    test_poll();                 /* TC06 */
    test_stress(stress_seconds); /* TC07 */
    test_blocking_read();        /* TC08 */
    test_blocking_write();       /* TC09 */
    test_signal_interruption(); /* TC10 */
    test_partial_write();        /* TC11 */

    printf("========================================\n");
    printf("       ALL 11 TESTS PASSED\n");
    printf("========================================\n");

    return EXIT_SUCCESS;
}
