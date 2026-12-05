/* Tries to write outside its job directory. Run the worker with sudo: every
 * write except the one into the job directory must fail with Permission denied.
 *   escape [path ...]   (default: $HOME, $SUDO_USER's home, /etc, /usr/local) */
#include <errno.h>
#include <pwd.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static void try_write(const char *dir)
{
    char path[1024];
    snprintf(path, sizeof path, "%s/osn_escape_test.txt", dir);
    FILE *f = fopen(path, "w");
    if (f == NULL) {
        printf("BLOCKED  %s (%s)\n", path, strerror(errno));
        return;
    }
    fprintf(f, "escaped!\n");
    fclose(f);
    printf("WROTE    %s\n", path);
    if (strcmp(dir, ".") != 0)
        unlink(path); /* tidy up when not sandboxed */
}

int main(int argc, char **argv)
{
    printf("running as uid=%d gid=%d\n", (int)getuid(), (int)getgid());
    try_write(".");
    if (argc > 1) {
        for (int i = 1; i < argc; i++)
            try_write(argv[i]);
        return 0;
    }
    if (getenv("HOME"))
        try_write(getenv("HOME"));
    const char *sudo_user = getenv("SUDO_USER");
    struct passwd *pw = sudo_user ? getpwnam(sudo_user) : NULL;
    if (pw) {
        char desk[1024];
        try_write(pw->pw_dir);
        snprintf(desk, sizeof desk, "%s/Desktop", pw->pw_dir);
        try_write(desk);
    }
    try_write("/etc");
    try_write("/usr/local");
    return 0;
}
