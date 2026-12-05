/* Prints to stdout and stderr, exits 0. Output must not reach the worker's terminal. */
#include <stdio.h>
#include <unistd.h>

int main(void)
{
    printf("Hello from job (uid %d, cwd below)\n", (int)getuid());
    fflush(stdout);
    char cwd[512];
    if (getcwd(cwd, sizeof cwd))
        printf("cwd: %s\n", cwd);
    fprintf(stderr, "this line went to stderr\n");
    return 0;
}
