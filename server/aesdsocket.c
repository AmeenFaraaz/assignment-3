#define _GNU_SOURCE
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/queue.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/timerfd.h>
#include <syslog.h>
#include <time.h>
#include <unistd.h>

#define PORT 9000
#define DATA_FILE "/var/tmp/aesdsocketdata"
#define CHUNK 1024
#define TIMESTAMP_PERIOD_S 10

struct client {
    pthread_t thread;
    int fd;
    char ip[INET_ADDRSTRLEN];
    atomic_bool done;
    SLIST_ENTRY(client) entries;
};
SLIST_HEAD(client_list, client);

static pthread_mutex_t file_lock = PTHREAD_MUTEX_INITIALIZER;
static int signal_pipe[2];

static void on_signal(int signo)
{
    int saved = errno;
    char c = (char)signo;
    if (write(signal_pipe[1], &c, 1) < 0) {
        /* pipe full: a wakeup is already pending */
    }
    errno = saved;
}

static int write_all(int fd, const char *buf, size_t len)
{
    while (len > 0) {
        ssize_t n = write(fd, buf, len);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        buf += n;
        len -= (size_t)n;
    }
    return 0;
}

/* Append one complete record. If size is not NULL, return the file length
 * as it stood right after this append. */
static int append_locked(const char *buf, size_t len, off_t *size)
{
    int rc = -1;

    pthread_mutex_lock(&file_lock);
    int fd = open(DATA_FILE, O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (fd >= 0) {
        rc = write_all(fd, buf, len);
        if (rc == 0 && size) {
            *size = lseek(fd, 0, SEEK_END);
            if (*size < 0)
                rc = -1;
        }
        close(fd);
    }
    pthread_mutex_unlock(&file_lock);

    if (rc != 0)
        syslog(LOG_ERR, "append to %s failed: %s", DATA_FILE, strerror(errno));
    return rc;
}

/* The file is append only, so the first `size` bytes can be read without
 * the lock. A slow client therefore never blocks the other writers. */
static int send_file(int sock, off_t size)
{
    char buf[CHUNK];
    int rc = 0;
    int fd = open(DATA_FILE, O_RDONLY);

    if (fd < 0)
        return -1;
    while (size > 0 && rc == 0) {
        size_t want = size < CHUNK ? (size_t)size : CHUNK;
        ssize_t n = read(fd, buf, want);
        if (n < 0 && errno == EINTR)
            continue;
        if (n <= 0) {
            rc = -1;
            break;
        }
        size -= n;
        for (ssize_t off = 0; off < n;) {
            ssize_t s = send(sock, buf + off, (size_t)(n - off), MSG_NOSIGNAL);
            if (s < 0) {
                if (errno == EINTR)
                    continue;
                rc = -1;
                break;
            }
            off += s;
        }
    }
    close(fd);
    return rc;
}

static void *client_thread(void *arg)
{
    struct client *c = arg;
    char *packet = NULL;
    size_t len = 0, cap = 0;

    for (;;) {
        if (cap - len < CHUNK) {
            size_t new_cap = cap ? cap * 2 : CHUNK * 2;
            char *p = realloc(packet, new_cap);
            if (!p) {
                syslog(LOG_ERR, "out of memory, dropping %s", c->ip);
                break;
            }
            packet = p;
            cap = new_cap;
        }
        ssize_t n = recv(c->fd, packet + len, cap - len, 0);
        if (n < 0 && errno == EINTR)
            continue;
        if (n <= 0)
            break;
        len += (size_t)n;

        char *nl;
        bool failed = false;
        while (!failed && (nl = memchr(packet, '\n', len)) != NULL) {
            size_t line = (size_t)(nl - packet) + 1;
            off_t size = 0;
            failed = append_locked(packet, line, &size) != 0 ||
                     send_file(c->fd, size) != 0;
            len -= line;
            memmove(packet, packet + line, len);
        }
        if (failed)
            break;
    }

    free(packet);
    shutdown(c->fd, SHUT_RDWR);
    syslog(LOG_INFO, "Closed connection from %s", c->ip);
    atomic_store(&c->done, true);
    return NULL;
}

/* Join finished threads, or every thread when `all` is set. The socket is
 * closed only after the join, so its number cannot be reused too early. */
static void reap(struct client_list *list, bool all)
{
    struct client *c = SLIST_FIRST(list);

    while (c) {
        struct client *next = SLIST_NEXT(c, entries);
        if (all || atomic_load(&c->done)) {
            if (all)
                shutdown(c->fd, SHUT_RDWR); /* unblock recv/send */
            pthread_join(c->thread, NULL);
            close(c->fd);
            SLIST_REMOVE(list, c, client, entries);
            free(c);
        }
        c = next;
    }
}

static void accept_client(int server, struct client_list *list)
{
    struct sockaddr_in addr;
    socklen_t addr_len = sizeof(addr);
    int fd = accept(server, (struct sockaddr *)&addr, &addr_len);

    if (fd < 0) {
        syslog(LOG_ERR, "accept: %s", strerror(errno));
        return;
    }
    struct client *c = calloc(1, sizeof(*c));
    if (!c) {
        close(fd);
        return;
    }
    c->fd = fd;
    inet_ntop(AF_INET, &addr.sin_addr, c->ip, sizeof(c->ip));
    syslog(LOG_INFO, "Accepted connection from %s", c->ip);

    int err = pthread_create(&c->thread, NULL, client_thread, c);
    if (err) {
        syslog(LOG_ERR, "pthread_create: %s", strerror(err));
        close(fd);
        free(c);
        return;
    }
    SLIST_INSERT_HEAD(list, c, entries);
}

static void append_timestamp(void)
{
    char line[128];
    struct tm tm;
    time_t now = time(NULL);

    if (!localtime_r(&now, &tm))
        return;
    size_t n = strftime(line, sizeof(line),
                        "timestamp:%a, %d %b %Y %H:%M:%S %z\n", &tm);
    if (n > 0)
        append_locked(line, n, NULL);
}

static int open_server(void)
{
    struct sockaddr_in addr = {
        .sin_family = AF_INET,
        .sin_port = htons(PORT),
        .sin_addr.s_addr = htonl(INADDR_ANY),
    };
    int yes = 1;
    int fd = socket(AF_INET, SOCK_STREAM, 0);

    if (fd < 0)
        return -1;
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes)) < 0 ||
        bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0 ||
        listen(fd, 16) < 0) {
        close(fd);
        return -1;
    }
    return fd;
}

int main(int argc, char *argv[])
{
    bool daemon_mode = argc == 2 && strcmp(argv[1], "-d") == 0;
    struct client_list clients = SLIST_HEAD_INITIALIZER(clients);
    struct sigaction sa = { .sa_handler = on_signal };

    if (argc > 1 && !daemon_mode) {
        fprintf(stderr, "usage: %s [-d]\n", argv[0]);
        return -1;
    }
    openlog("aesdsocket", LOG_PID, LOG_USER);

    if (pipe2(signal_pipe, O_NONBLOCK | O_CLOEXEC) < 0 ||
        sigaction(SIGINT, &sa, NULL) < 0 || sigaction(SIGTERM, &sa, NULL) < 0) {
        syslog(LOG_ERR, "signal setup: %s", strerror(errno));
        return -1;
    }

    int server = open_server();
    if (server < 0) {
        syslog(LOG_ERR, "cannot listen on port %d: %s", PORT, strerror(errno));
        return -1;
    }

    /* Fork only after the bind succeeded, and before any thread exists */
    if (daemon_mode && daemon(0, 0) < 0) {
        syslog(LOG_ERR, "daemon: %s", strerror(errno));
        return -1;
    }

    unlink(DATA_FILE);

    /* Timers are not inherited across fork, so create it here */
    int timer = timerfd_create(CLOCK_MONOTONIC, TFD_CLOEXEC);
    struct itimerspec period = {
        .it_interval.tv_sec = TIMESTAMP_PERIOD_S,
        .it_value.tv_sec = TIMESTAMP_PERIOD_S,
    };
    if (timer < 0 || timerfd_settime(timer, 0, &period, NULL) < 0) {
        syslog(LOG_ERR, "timer: %s", strerror(errno));
        return -1;
    }

    struct pollfd fds[] = {
        { .fd = signal_pipe[0], .events = POLLIN },
        { .fd = server, .events = POLLIN },
        { .fd = timer, .events = POLLIN },
    };
    int status = 0;

    for (;;) {
        if (poll(fds, 3, -1) < 0) {
            if (errno == EINTR)
                continue;
            syslog(LOG_ERR, "poll: %s", strerror(errno));
            status = -1;
            break;
        }
        if (fds[0].revents) {
            syslog(LOG_INFO, "Caught signal, exiting");
            break;
        }
        if (fds[2].revents) {
            uint64_t expirations;
            if (read(timer, &expirations, sizeof(expirations)) > 0)
                append_timestamp();
        }
        if (fds[1].revents)
            accept_client(server, &clients);
        reap(&clients, false);
    }

    close(server);
    reap(&clients, true);
    close(timer);
    close(signal_pipe[0]);
    close(signal_pipe[1]);
    unlink(DATA_FILE);
    pthread_mutex_destroy(&file_lock);
    closelog();
    return status;
}
