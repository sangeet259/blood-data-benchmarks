#include <stdio.h>
#include <stdlib.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>
int main(int argc, char **argv) {
    if (argc < 2) return 2;
    struct timespec t0, t1;
    clock_gettime(CLOCK_MONOTONIC, &t0);
    pid_t pid = vfork();
    if (pid == 0) { execvp(argv[1], &argv[1]); _exit(127); }
    int st = 0; struct rusage ru;
    wait4(pid, &st, 0, &ru);
    clock_gettime(CLOCK_MONOTONIC, &t1);
    double ms = (t1.tv_sec - t0.tv_sec) * 1000.0 + (t1.tv_nsec - t0.tv_nsec) / 1e6;
    printf("elapsed_ms=%.3f peak_rss_kib=%ld peak_rss_mib=%.2f exit=%d\n", ms, ru.ru_maxrss, ru.ru_maxrss / 1024.0, WEXITSTATUS(st));
    return WIFEXITED(st) ? WEXITSTATUS(st) : 1;
}
