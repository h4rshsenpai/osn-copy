/* Prints a tick every second for N seconds (default 30), using almost no CPU.
 * Good for live output (5B), cancel (5C) and the wall-clock deadline (5A). */
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>

int main(int argc, char **argv)
{
    int n = argc > 1 ? atoi(argv[1]) : 30;
    for (int i = 1; i <= n; i++) {
        printf("tick %d/%d\n", i, n);
        fflush(stdout);
        sleep(1);
    }
    printf("done\n");
    return 0;
}
