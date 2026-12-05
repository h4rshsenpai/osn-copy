/* Tries to fork N children (default 200) that each sleep 3s.
 * With the RLIMIT_NPROC guard, fork() starts failing well before N. */
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <unistd.h>

int main(int argc, char **argv)
{
    int n = argc > 1 ? atoi(argv[1]) : 200;
    int made = 0;
    for (; made < n; made++) {
        pid_t pid = fork();
        if (pid < 0) {
            printf("fork #%d failed: %s\n", made + 1, strerror(errno));
            break;
        }
        if (pid == 0) {
            sleep(3);
            _exit(0);
        }
    }
    printf("created %d of %d children\n", made, n);
    fflush(stdout);
    while (wait(NULL) > 0)
        ;
    return made == n ? 0 : 1;
}
