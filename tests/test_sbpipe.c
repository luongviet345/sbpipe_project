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

#define DEV0 "/dev/sbpipe0"
#define DEV1 "/dev/sbpipe1"
#define PKT_SIZE 64
#define NUM_WRITERS 4
#define NUM_READERS 4
#define STRESS_SECONDS 60

static void fail(const char *msg) {
    fprintf(stderr, "[FAIL] %s (errno=%d: %s)\n", msg, errno, strerror(errno));
    exit(1);
}

static void pass(const char *msg) {
    printf("[PASS] %s\n", msg);
}

/* TC01: Doc/ghi co ban + doc lap giua sbpipe0 va sbpipe1 */
static void test_basic_and_isolation(void) {
    int fd0 = open(DEV0, O_RDWR);
    int fd1 = open(DEV1, O_RDWR);
    if (fd0 < 0 || fd1 < 0) fail("open DEV0/DEV1");

    const char *msg = "hello_sbpipe";
    char buf[64] = {0};
    if (write(fd0, msg, strlen(msg)) != (ssize_t)strlen(msg)) fail("write fd0");

    /* DEV1 phai rong */
    int fd1_nb = open(DEV1, O_RDONLY | O_NONBLOCK);
    if (read(fd1_nb, buf, sizeof(buf)) != -1 || errno != EAGAIN)
        fail("DEV1 khong doc lap voi DEV0");
    close(fd1_nb);

    if (read(fd0, buf, strlen(msg)) != (ssize_t)strlen(msg) || strcmp(buf, msg) != 0)
        fail("read fd0 sai du lieu");

    close(fd0);
    close(fd1);
    pass("TC01: Doc/ghi FIFO va doc lap giua sbpipe0/sbpipe1");
}

/* TC02: lseek tra ve ESPIPE */
static void test_lseek(void) {
    int fd = open(DEV0, O_RDONLY);
    if (fd < 0) fail("open for lseek");
    if (lseek(fd, 0, SEEK_SET) != -1 || errno != ESPIPE)
        fail("lseek khong tra ve ESPIPE");
    close(fd);
    pass("TC02: lseek() tra ve ESPIPE");
}

/* TC03: EOF khi buffer rong va khong con writer */
static void test_eof(void) {
    int fd = open(DEV0, O_RDONLY);
    if (fd < 0) fail("open for EOF");
    char c;
    if (read(fd, &c, 1) != 0) fail("read khi khong co writer khong tra ve 0");
    close(fd);
    pass("TC03: read() tra ve 0 (EOF) khi rong va het writer");
}

/* TC04: O_NONBLOCK tra ve EAGAIN */
static void test_nonblock(void) {
    int fd = open(DEV0, O_RDWR | O_NONBLOCK);
    if (fd < 0) fail("open nonblock");
    char c = 'x';
    if (read(fd, &c, 1) != -1 || errno != EAGAIN) fail("nonblock read khong EAGAIN");

    /* Ghi day buffer */
    while (write(fd, &c, 1) == 1) {}
    if (errno != EAGAIN) fail("nonblock write khi day khong EAGAIN");

    /* Xa het buffer */
    while (read(fd, &c, 1) == 1) {}
    close(fd);
    pass("TC04: O_NONBLOCK read/write tra ve EAGAIN");
}

/* TC05: Con tro user khong hop le -> EFAULT */
static void test_efault(void) {
    int fd = open(DEV0, O_RDWR | O_NONBLOCK);
    if (fd < 0) fail("open efault");

    volatile uintptr_t addr = 0x1;
    void *bad = (void *)addr;

    /* Test write voi con tro sai (buffer dang trong -> vao thang copy_from_user) */
    if (write(fd, bad, 10) != -1 || errno != EFAULT)
        fail("write invalid ptr khong EFAULT");

    /* Ghi du lieu hop le truoc de read() khong bi EAGAIN vi buffer rong */
    const char *ok = "0123456789";
    if (write(fd, ok, 10) != 10)
        fail("write setup cho read efault");

    /* Test read voi con tro sai -> phai tra ve EFAULT va giu nguyen du lieu */
    if (read(fd, bad, 10) != -1 || errno != EFAULT)
        fail("read invalid ptr khong EFAULT");

    /* Kiem tra du lieu cu van nguyen ven */
    char check[16] = {0};
    if (read(fd, check, 10) != 10 || memcmp(check, ok, 10) != 0)
        fail("du lieu trong buffer bi thay doi sau EFAULT");

    close(fd);
    pass("TC05: Con tro khong hop le tra ve EFAULT");
}

/* TC06: poll() */
static void test_poll(void) {
    int fd = open(DEV0, O_RDWR | O_NONBLOCK);
    if (fd < 0) fail("open poll");
    struct pollfd pfd = { .fd = fd, .events = POLLIN | POLLOUT };
    if (poll(&pfd, 1, 100) <= 0 || !(pfd.revents & POLLOUT) || (pfd.revents & POLLIN))
        fail("poll luc rong sai");

    write(fd, "A", 1);
    pfd.revents = 0;
    if (poll(&pfd, 1, 100) <= 0 || !(pfd.revents & POLLIN))
        fail("poll luc co du lieu sai");

    char c;
    read(fd, &c, 1);
    close(fd);
    pass("TC06: poll() bao POLLIN/POLLOUT chinh xac");
}

/* Stress test 4 writer + 4 reader trong 60s */
struct packet {
    uint32_t writer_id;
    uint32_t seq;
    uint8_t payload[PKT_SIZE - 8];
};

static atomic_int stop_writers = 0;
static atomic_uint_fast64_t total_written = 0;
static atomic_uint_fast64_t total_read = 0;
static int w_fd, r_fd;

static void *writer_fn(void *arg) {
    uint32_t id = (uintptr_t)arg;
    uint32_t seq = 0;
    struct packet p;
    p.writer_id = id;
    memset(p.payload, 0xA0 + id, sizeof(p.payload));

    while (!atomic_load(&stop_writers)) {
        p.seq = seq++;
        ssize_t n = write(w_fd, &p, PKT_SIZE);
        if (n == PKT_SIZE) {
            atomic_fetch_add(&total_written, 1);
        } else if (n < 0 && errno == EINTR) {
            continue;
        } else {
            fprintf(stderr, "[FAIL] writer %u write tra ve %zd\n", id, n);
            exit(1);
        }
    }
    return NULL;
}

static void *reader_fn(void *arg) {
    (void)arg;
    struct packet p;
    for (;;) {
        ssize_t n = read(r_fd, &p, PKT_SIZE);
        if (n == 0) break;
        if (n < 0 && errno == EINTR) continue;
        if (n != PKT_SIZE) {
            fprintf(stderr, "[FAIL] reader nhan %zd byte (bi xen ke/cut!)\n", n);
            exit(1);
        }
        uint8_t expected = 0xA0 + p.writer_id;
        for (size_t i = 0; i < sizeof(p.payload); i++) {
            if (p.payload[i] != expected) {
                fprintf(stderr, "[FAIL] du lieu bi tron lan o writer %u!\n", p.writer_id);
                exit(1);
            }
        }
        atomic_fetch_add(&total_read, 1);
    }
    return NULL;
}

static void test_stress(int seconds) {
    printf("[INFO] Bat dau stress test (%dW/%dR trong %ds)...\n",
           NUM_WRITERS, NUM_READERS, seconds);
    r_fd = open(DEV0, O_RDONLY);
    w_fd = open(DEV0, O_WRONLY);
    if (r_fd < 0 || w_fd < 0) fail("open stress");

    pthread_t wt[NUM_WRITERS], rt[NUM_READERS];
    for (int i = 0; i < NUM_READERS; i++)
        pthread_create(&rt[i], NULL, reader_fn, NULL);
    for (int i = 0; i < NUM_WRITERS; i++)
        pthread_create(&wt[i], NULL, writer_fn, (void *)(uintptr_t)i);

    sleep(seconds);
    atomic_store(&stop_writers, 1);
    for (int i = 0; i < NUM_WRITERS; i++) pthread_join(wt[i], NULL);
    close(w_fd); /* Gui EOF cho reader */
    for (int i = 0; i < NUM_READERS; i++) pthread_join(rt[i], NULL);
    close(r_fd);

    uint64_t w = atomic_load(&total_written);
    uint64_t r = atomic_load(&total_read);
    printf("[INFO] Written=%lu, Read=%lu packets\n", w, r);
    if (w != r || w == 0) fail("So goi ghi va doc khong khop!");
    pass("TC07: Stress test da luong 60s (khong mat, khong tron lan)");
}

int main(int argc, char **argv) {
    int stress_sec = (argc > 1) ? atoi(argv[1]) : STRESS_SECONDS;
    test_basic_and_isolation();
    test_lseek();
    test_eof();
    test_nonblock();
    test_efault();
    test_poll();
    test_stress(stress_sec);
    printf("=== TAT CA TEST DEU DAT ===\n");
    return 0;
}