/* Expect: Terminated by signal 11 (SIGSEGV - Segmentation Fault). */
#include <stdio.h>

int main(void)
{
    printf("about to dereference NULL\n");
    fflush(stdout);
    volatile int *p = NULL;
    *p = 42;
    return 0;
}
