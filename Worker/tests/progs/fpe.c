/* Expect: Terminated by signal 8 (SIGFPE - Floating Point Exception).
 * Integer division by zero traps on x86. ARM (Apple Silicon) does not trap,
 * so fall back to raising the signal the hardware would have sent. */
#include <signal.h>
#include <stdio.h>

int main(void)
{
    volatile int zero = 0;
    volatile int x = 1 / zero;
    printf("division did not trap (result %d), raising SIGFPE\n", x);
    fflush(stdout);
    raise(SIGFPE);
    return 0;
}
