/* Allocates and touches 10MB every 300ms, up to N MB (default 2000).
 * Watch `status` RAM climb (5D); expect a memory-limit kill (5A). */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

int main(int argc, char **argv)
{
    int max_mb = argc > 1 ? atoi(argv[1]) : 2000;
    for (int mb = 10; mb <= max_mb; mb += 10) {
        char *p = malloc(10 * 1024 * 1024);
        if (p == NULL) {
            printf("malloc failed at %d MB\n", mb);
            return 1;
        }
        memset(p, 1, 10 * 1024 * 1024);
        printf("allocated %d MB\n", mb);
        fflush(stdout);
        usleep(300 * 1000);
    }
    return 0;
}
